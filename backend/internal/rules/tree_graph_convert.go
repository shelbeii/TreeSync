package rules

import (
	"fmt"
	"sort"
	"strings"

	"github.com/treesync/treesync/internal/topology"
)

// ConvertTreeConfigToGraph upgrades a legacy N-level Tree Topology and global SyncRules
// into an equivalent GraphTopology, reusable RuleTemplates, and per-edge bindings while computing
// clean Tidy-Tree initial canvas coordinates.
// Callers needing strict validation errors & warnings should call ConvertTreeConfigToGraphChecked.
func ConvertTreeConfigToGraph(
	topo *topology.Topology,
	legacyRules []*SyncRule,
) (*topology.GraphTopology, []*RuleTemplate, map[string]*EdgeRuleBinding) {
	g, tpls, bnd, _, err := ConvertTreeConfigToGraphChecked(topo, legacyRules)
	if err != nil || g == nil {
		return &topology.GraphTopology{
			Version: 1,
			Nodes:   map[string]*topology.GraphNode{},
			Edges:   map[string]*topology.SyncEdge{},
			Groups:  map[string]*topology.SubgraphGroup{},
		}, tpls, bnd
	}
	return g, tpls, bnd
}

// ConvertTreeConfigToGraphChecked strictly upgrades a legacy Tree Topology and SyncRules to Graph mode:
//   - Splits rules by Direction (BIDIRECTIONAL / DOWN_ONLY / UP_ONLY) into directionally accurate edges so
//     UP_ONLY / DOWN_ONLY constraints are never violated on bidirectional edges.
//   - Compiles SUBTREE_ROUTED + OwnerModeColumn rules into per-edge downward RowFilters (preventing
//     cross-branch data leakage), and rejects non-lossless AUTO_ORIGIN / LOOKUP subtree-routed rules
//     with a clear actionable error rather than silently leaking tenant data.
//   - Synthesizes tier NetworkZones and ZonePolicies matching legacy asymmetric firewall constraints.
//   - Sanitizes & deduplicates generated edge IDs and surfaces any topology error cleanly.
func ConvertTreeConfigToGraphChecked(
	topo *topology.Topology,
	legacyRules []*SyncRule,
) (*topology.GraphTopology, []*RuleTemplate, map[string]*EdgeRuleBinding, []string, error) {
	if topo == nil {
		return &topology.GraphTopology{
			Version: 1,
			Nodes:   map[string]*topology.GraphNode{},
			Edges:   map[string]*topology.SyncEdge{},
			Groups:  map[string]*topology.SubgraphGroup{},
		}, nil, map[string]*EdgeRuleBinding{}, nil, nil
	}

	const groupID = "sg-migrated-tree"
	group := &topology.SubgraphGroup{
		ID:          groupID,
		Name:        "树形同步域",
		Color:       "#38bdf8",
		Description: "由既有 N 级树形拓扑升级生成",
	}

	// Compute Tidy-Tree leaf slot X positions via DFS post-order
	slotCenter := make(map[string]float64, len(topo.Nodes))
	cursor := 0.0
	var placeSubtree func(id string) float64
	placeSubtree = func(id string) float64 {
		kids := topo.ChildrenOf(id)
		if len(kids) == 0 {
			c := cursor + 0.5
			cursor += 1.0
			slotCenter[id] = c
			return c
		}
		var first, last float64
		for i, k := range kids {
			pos := placeSubtree(k.ID)
			if i == 0 {
				first = pos
			}
			last = pos
		}
		center := (first + last) / 2.0
		slotCenter[id] = center
		return center
	}
	if root := topo.Root(); root != nil {
		placeSubtree(root.ID)
	}
	for _, n := range topo.AllSorted() {
		if _, ok := slotCenter[n.ID]; !ok {
			placeSubtree(n.ID)
		}
	}

	// Partition legacy rules by routing/direction semantics so Graph edges preserve exact isolation & directionality.
	var bidiRules []*EdgeTableRule
	var downOnlyRules []*EdgeTableRule
	var upOnlyRules []*EdgeTableRule
	var subtreeColRules []*SyncRule
	var warnings []string

	toEdgeRule := func(cp *SyncRule) *EdgeTableRule {
		var ownerLookupCopy *OwnerLookupConfig
		if cp.OwnerLookup != nil {
			lcp := *cp.OwnerLookup
			ownerLookupCopy = &lcp
		}
		var ownerMappingCopy map[string]string
		if len(cp.OwnerMapping) > 0 {
			ownerMappingCopy = make(map[string]string, len(cp.OwnerMapping))
			for k, v := range cp.OwnerMapping {
				ownerMappingCopy[k] = v
			}
		}
		var filtersCopy []FilterCondition
		if len(cp.RowFilters) > 0 {
			filtersCopy = make([]FilterCondition, len(cp.RowFilters))
			for i, f := range cp.RowFilters {
				f.Value = cloneAnyValue(f.Value)
				filtersCopy[i] = f
			}
		}
		er := &EdgeTableRule{
			ID:                   cp.ID,
			Name:                 cp.Name,
			Enabled:              cp.Enabled,
			SourceTable:          cp.TableName,
			ExcludeTables:        append([]string(nil), cp.ExcludeTables...),
			PrimaryKey:           cp.PrimaryKey,
			IncludeColumns:       append([]string(nil), cp.IncludeColumns...),
			ExcludeColumns:       append([]string(nil), cp.ExcludeColumns...),
			RowFilters:           filtersCopy,
			ConflictStrategy:     cp.ConflictStrategy,
			SchemaMismatchPolicy: cp.SchemaMismatchPolicy,
			SyncDDL:              cp.SyncDDL,
			AutoDiscover:         cp.AutoDiscover,
			Description:          cp.Description,
			ScopeType:            cp.ScopeType,
			OwnerMode:            cp.OwnerMode,
			OwnerColumn:          cp.OwnerColumn,
			OwnerLookup:          ownerLookupCopy,
			OwnerMapping:         ownerMappingCopy,
			CascadeToDescendants: cp.CascadeToDescendants,
			LegacyDirection:      cp.Direction,
		}
		er.Normalize()
		return er
	}

	var isolatedConcreteTables []string
	var disabledSubtreeTables []string
	var subtreeDownTables []string
	var subtreeUpTables []string
	var downConcreteTables []string
	var upConcreteTables []string
	var bidiConcreteTables []string

	for _, r := range legacyRules {
		if r == nil {
			continue
		}
		cp := r.DeepCopy()
		cp.Normalize()

		if cp.ScopeType == ScopeSubtreeRouted {
			om := cp.EffectiveOwnerMode()
			switch om {
			case OwnerModeAutoOrigin, OwnerModeLookup:
				if cp.Enabled {
					return nil, nil, nil, nil, fmt.Errorf(
						"rule %q (table %q) uses SUBTREE_ROUTED with owner_mode=%s, which relies on dynamic tree ownership and cannot be losslessly converted to static GraphSync edge rules without risking cross-branch data leakage; switch it to owner_mode=COLUMN (explicit owner_column) or BROADCAST before upgrading",
						cp.ID, cp.TableName, om,
					)
				}
				// Even when disabled, record its table pattern so broader "*" rules cannot accidentally
				// start broadcasting a previously disabled sensitive SUBTREE_ROUTED table after conversion!
				if cp.TableName != "" && cp.TableName != "*" {
					isolatedConcreteTables = append(isolatedConcreteTables, cp.TableName)
					disabledSubtreeTables = append(disabledSubtreeTables, cp.TableName)
				}
				warnings = append(warnings, fmt.Sprintf("已跳过已停用的动态归属规则 %q（表 %q，owner_mode=%s）以避免误启用后跨分院串流。", cp.ID, cp.TableName, om))
				continue
			case OwnerModeColumn:
				if strings.TrimSpace(cp.OwnerColumn) == "" {
					if cp.Enabled {
						return nil, nil, nil, nil, fmt.Errorf(
							"rule %q (table %q) uses SUBTREE_ROUTED without owner_column; cannot preserve tenant isolation in GraphSync",
							cp.ID, cp.TableName,
						)
					}
					if cp.TableName != "" && cp.TableName != "*" {
						isolatedConcreteTables = append(isolatedConcreteTables, cp.TableName)
						disabledSubtreeTables = append(disabledSubtreeTables, cp.TableName)
					}
					continue
				}
				subtreeColRules = append(subtreeColRules, cp)
				if cp.TableName != "" && cp.TableName != "*" {
					isolatedConcreteTables = append(isolatedConcreteTables, cp.TableName)
					switch cp.Direction {
					case DirectionDownOnly:
						subtreeDownTables = append(subtreeDownTables, cp.TableName)
					case DirectionUpOnly:
						subtreeUpTables = append(subtreeUpTables, cp.TableName)
					}
				}
				continue
			}
		}

		er := toEdgeRule(cp)
		switch cp.Direction {
		case DirectionDownOnly:
			downOnlyRules = append(downOnlyRules, er)
			if cp.TableName != "" && cp.TableName != "*" {
				downConcreteTables = append(downConcreteTables, cp.TableName)
			}
		case DirectionUpOnly:
			upOnlyRules = append(upOnlyRules, er)
			if cp.TableName != "" && cp.TableName != "*" {
				upConcreteTables = append(upConcreteTables, cp.TableName)
			}
		default:
			bidiRules = append(bidiRules, er)
			if cp.TableName != "" && cp.TableName != "*" {
				bidiConcreteTables = append(bidiConcreteTables, cp.TableName)
			}
		}
	}

	// Prevent wildcard rules in one edge bucket from overshadowing concrete OR narrower-wildcard
	// SUBTREE_ROUTED / UP_ONLY / DOWN_ONLY rules split into separate directional/filtered edges.
	appendUniqueExcludes := func(list []*EdgeTableRule, tables ...[]string) {
		var extra []string
		for _, grp := range tables {
			extra = append(extra, grp...)
		}
		if len(extra) == 0 {
			return
		}
		sort.Strings(extra)
		for _, er := range list {
			if er == nil || !er.IsWildcard() {
				continue
			}
			erSpec := WildcardSpecificity(er.SourceTable)
			existing := make(map[string]bool, len(er.ExcludeTables))
			for _, ex := range er.ExcludeTables {
				existing[ex] = true
			}
			for _, tbl := range extra {
				if tbl == "" || tbl == er.SourceTable || existing[tbl] {
					continue
				}
				// Exclude a wildcard pattern whenever it is strictly narrower OR overlaps on equal/other specificity
				// (e.g. biz_* BROADCAST vs *_pii SUBTREE_ROUTED both match biz_pii and must not leak via BROADCAST!).
				if strings.ContainsAny(tbl, "*?[") && WildcardSpecificity(tbl) <= erSpec {
					if wildcardIntersectionWitness(er.SourceTable, tbl) == "" {
						continue
					}
				}
				er.ExcludeTables = append(er.ExcludeTables, tbl)
				existing[tbl] = true
			}
		}
	}
	appendUniqueExcludes(bidiRules, isolatedConcreteTables, downConcreteTables, upConcreteTables)
	appendUniqueExcludes(downOnlyRules, isolatedConcreteTables, bidiConcreteTables, upConcreteTables)
	appendUniqueExcludes(upOnlyRules, isolatedConcreteTables, bidiConcreteTables, downConcreteTables)

	var templates []*RuleTemplate
	const tplBidiID = "tpl-migrated-tree"
	const tplDownID = "tpl-migrated-tree-down"
	const tplUpID = "tpl-migrated-tree-up"

	hasBidi := len(bidiRules) > 0 || (len(downOnlyRules) == 0 && len(upOnlyRules) == 0 && len(subtreeColRules) == 0)
	if hasBidi {
		templates = append(templates, &RuleTemplate{
			ID:          tplBidiID,
			Name:        "树形同步规则模板（自动迁移）",
			Description: "包含原全局双向树形同步规则，可复用于多条同步连线并支持边级覆写",
			TableRules:  bidiRules,
		})
	}
	if len(downOnlyRules) > 0 {
		templates = append(templates, &RuleTemplate{
			ID:          tplDownID,
			Name:        "树形下行单向规则模板（DOWN_ONLY）",
			Description: "由原 TreeSync DOWN_ONLY 规则拆分的单向父->子同步模板",
			TableRules:  downOnlyRules,
		})
	}
	if len(upOnlyRules) > 0 {
		templates = append(templates, &RuleTemplate{
			ID:          tplUpID,
			Name:        "树形上行单向规则模板（UP_ONLY）",
			Description: "由原 TreeSync UP_ONLY 规则拆分的单向子->父同步模板",
			TableRules:  upOnlyRules,
		})
	}

	// Build GraphNodes, ZonePolicies, and SyncEdges
	var gNodes []*topology.GraphNode
	var gEdges []*topology.SyncEdge
	bindings := make(map[string]*EdgeRuleBinding)
	usedEdgeIDs := make(map[string]int)
	controlPlaneID := ""
	if root := topo.Root(); root != nil {
		controlPlaneID = root.ID
	}

	sanitizeEdgeToken := func(s string) string {
		r := strings.NewReplacer(":", "-", "/", "-", "|", "-", "\\", "-", "?", "-", "#", "-", "&", "-", "%", "-", " ", "-")
		return r.Replace(strings.TrimSpace(s))
	}
	allocEdgeID := func(base string) string {
		clean := sanitizeEdgeToken(base)
		if clean == "" {
			clean = "edge-migrated"
		}
		if usedEdgeIDs[clean] == 0 {
			usedEdgeIDs[clean] = 1
			return clean
		}
		for n := usedEdgeIDs[clean] + 1; ; n++ {
			cand := fmt.Sprintf("%s-%d", clean, n)
			if usedEdgeIDs[cand] == 0 {
				usedEdgeIDs[clean] = n
				usedEdgeIDs[cand] = 1
				return cand
			}
		}
	}

	// Compute accepted OwnerColumn scalar values for downward delivery into childNode's subtree,
	// strictly respecting OwnerMapping > Node.BizCodes > raw node ID precedence so remapped codes never leak!
	subtreeOwnerValues := func(childID string, sr *SyncRule) []any {
		allowedNodes := topo.SubtreeSet(childID)
		if sr.CascadeToDescendants {
			for _, anc := range topo.AncestorsOf(childID) {
				allowedNodes[anc.ID] = true
			}
		}
		valSet := make(map[string]bool)
		addIfResolvesInside := func(code string) {
			if code == "" {
				return
			}
			if resolved := sr.ResolveOwnerCode(code, topo); allowedNodes[resolved] {
				valSet[code] = true
			}
		}
		for nid := range allowedNodes {
			addIfResolvesInside(nid)
			if nd, ok := topo.Get(nid); ok && nd != nil {
				for _, bc := range nd.BizCodes {
					addIfResolvesInside(bc)
				}
			}
		}
		for rawKey, mappedNode := range sr.OwnerMapping {
			if allowedNodes[mappedNode] {
				valSet[rawKey] = true
			}
		}
		sortedVals := make([]string, 0, len(valSet))
		for v := range valSet {
			sortedVals = append(sortedVals, v)
		}
		sort.Strings(sortedVals)
		out := make([]any, len(sortedVals))
		for i, v := range sortedVals {
			out[i] = v
		}
		return out
	}

	maxLevel := 0
	tier1HasDirectPushPull := false
	for _, n := range topo.AllSorted() {
		if n.Level > maxLevel {
			maxLevel = n.Level
		}
		if n.Level == 1 && n.TransportMode == topology.TransportDirectPushPull {
			tier1HasDirectPushPull = true
		}
		priority := 100 - n.Level*10
		if priority < 10 {
			priority = 10
		}
		gn := &topology.GraphNode{
			ID:             n.ID,
			Name:           n.Name,
			Kind:           "rdbms",
			Role:           n.Role,
			Priority:       priority,
			NetworkZone:    fmt.Sprintf("tier-%d", n.Level),
			Endpoint:       n.Endpoint,
			DB:             n.DB,
			Online:         n.Online,
			GroupID:        groupID,
			Position:       topology.NodePosition{X: 80 + slotCenter[n.ID]*320, Y: 70 + float64(n.Level)*220},
			Tags:           append([]string(nil), n.Tags...),
			BizCodes:       topology.NormalizeBizCodes(n.BizCodes),
			LegacyParentID: n.ParentID,
			LegacyLevel:    n.Level,
		}
		gNodes = append(gNodes, gn)

		if n.ParentID == "" {
			continue
		}

		tm := n.TransportMode
		if tm == "" {
			tm = topology.TransportParentPullPush
		}
		// Compute dial direction and sync mode for parent->child edge orientation.
		parentToChildDial := topology.DialSourceToTarget
		syncMode := topology.EdgeSyncIntervalPoll
		switch tm {
		case topology.TransportReverseWSTunnel:
			parentToChildDial = topology.DialSourceToTarget
			syncMode = topology.EdgeSyncRealtimeWS
		case topology.TransportParentPullPush:
			parentToChildDial = topology.DialSourceToTarget
			syncMode = topology.EdgeSyncIntervalPoll
		case topology.TransportDirectPushPull:
			parentToChildDial = topology.DialMutual
			syncMode = topology.EdgeSyncIntervalPoll
		case topology.TransportSSHBastion:
			parentToChildDial = topology.DialTargetToSource
			syncMode = topology.EdgeSyncIntervalPoll
		}
		// For child->parent edge orientation, flip DialDirection so the SAME physical node dials!
		childToParentDial := parentToChildDial
		switch parentToChildDial {
		case topology.DialSourceToTarget:
			childToParentDial = topology.DialTargetToSource
		case topology.DialTargetToSource:
			childToParentDial = topology.DialSourceToTarget
		}

		if hasBidi {
			edgeID := allocEdgeID(fmt.Sprintf("edge-%s-to-%s", n.ParentID, n.ID))
			gEdges = append(gEdges, &topology.SyncEdge{
				ID:            edgeID,
				Name:          fmt.Sprintf("%s ⇄ %s", n.ParentID, n.ID),
				SourceNodeID:  n.ParentID,
				TargetNodeID:  n.ID,
				Bidirectional: true,
				Enabled:       true,
				DialDirection: parentToChildDial,
				TransportMode: tm,
				Bastion:       n.Bastion,
				SyncMode:      syncMode,
				IntervalMS:    1500,
				RelayPolicy:   topology.RelayAll,
				TemplateID:    tplBidiID,
				InitMode:      topology.EdgeInitFromNow,
			})
			bindings[edgeID] = &EdgeRuleBinding{
				EdgeID:     edgeID,
				TemplateID: tplBidiID,
			}
		}

		// Downward edge (parent -> child) for DOWN_ONLY rules and/or SUBTREE_ROUTED downward filters
		var childDownOverrides []*EdgeTableRule
		for _, sr := range subtreeColRules {
			if sr.Direction == DirectionUpOnly {
				continue
			}
			er := toEdgeRule(sr)
			er.RowFilters = append(er.RowFilters, FilterCondition{
				Column: sr.OwnerColumn,
				Op:     "in",
				Value:  subtreeOwnerValues(n.ID, sr),
			})
			childDownOverrides = append(childDownOverrides, er)
		}
		// Prevent wildcard SUBTREE_ROUTED downward rules from leaking disabled, broadcast, UP_ONLY, or opposite-direction tables.
		appendUniqueExcludes(childDownOverrides, disabledSubtreeTables, bidiConcreteTables, downConcreteTables, upConcreteTables, subtreeUpTables)
		if len(downOnlyRules) > 0 || len(childDownOverrides) > 0 {
			edgeID := allocEdgeID(fmt.Sprintf("edge-%s-down-%s", n.ParentID, n.ID))
			tplRef := ""
			if len(downOnlyRules) > 0 {
				tplRef = tplDownID
			}
			gEdges = append(gEdges, &topology.SyncEdge{
				ID:            edgeID,
				Name:          fmt.Sprintf("%s → %s (下行)", n.ParentID, n.ID),
				SourceNodeID:  n.ParentID,
				TargetNodeID:  n.ID,
				Bidirectional: false,
				Enabled:       true,
				DialDirection: parentToChildDial,
				TransportMode: tm,
				Bastion:       n.Bastion,
				SyncMode:      syncMode,
				IntervalMS:    1500,
				RelayPolicy:   topology.RelayAll,
				TemplateID:    tplRef,
				InitMode:      topology.EdgeInitFromNow,
			})
			bindings[edgeID] = &EdgeRuleBinding{
				EdgeID:     edgeID,
				TemplateID: tplRef,
				TableRules: childDownOverrides,
			}
		}

		// Upward edge (child -> parent) for UP_ONLY rules and/or SUBTREE_ROUTED upward aggregation
		var childUpOverrides []*EdgeTableRule
		for _, sr := range subtreeColRules {
			if sr.Direction == DirectionDownOnly {
				continue
			}
			childUpOverrides = append(childUpOverrides, toEdgeRule(sr))
		}
		// Prevent wildcard SUBTREE_ROUTED upward rules from leaking disabled, broadcast, DOWN_ONLY, or opposite-direction tables.
		appendUniqueExcludes(childUpOverrides, disabledSubtreeTables, bidiConcreteTables, downConcreteTables, upConcreteTables, subtreeDownTables)
		if len(upOnlyRules) > 0 || len(childUpOverrides) > 0 {
			edgeID := allocEdgeID(fmt.Sprintf("edge-%s-up-%s", n.ID, n.ParentID))
			tplRef := ""
			if len(upOnlyRules) > 0 {
				tplRef = tplUpID
			}
			gEdges = append(gEdges, &topology.SyncEdge{
				ID:            edgeID,
				Name:          fmt.Sprintf("%s → %s (上行)", n.ID, n.ParentID),
				SourceNodeID:  n.ID,
				TargetNodeID:  n.ParentID,
				Bidirectional: false,
				Enabled:       true,
				DialDirection: childToParentDial,
				TransportMode: tm,
				Bastion:       n.Bastion,
				SyncMode:      syncMode,
				IntervalMS:    1500,
				RelayPolicy:   topology.RelayAll,
				TemplateID:    tplRef,
				InitMode:      topology.EdgeInitFromNow,
			})
			bindings[edgeID] = &EdgeRuleBinding{
				EdgeID:     edgeID,
				TemplateID: tplRef,
				TableRules: childUpOverrides,
			}
		}
	}

	if len(subtreeColRules) > 0 {
		warnings = append(warnings, fmt.Sprintf("已将 %d 条 SUBTREE_ROUTED (COLUMN) 规则编译为下行边静态 RowFilters 与上行汇聚边，确保分院/站点数据零串流。", len(subtreeColRules)))
	}

	// Synthesize ZonePolicies mirroring CheckAsymmetricNetworkPolicy:
	//   - tier-1 -> tier-0 requires SSH Bastion (unless tier-1 explicitly uses direct_push_pull)
	//   - tier-2+ -> tier-0 strictly blocked
	var zonePolicies []topology.ZonePolicy
	if maxLevel >= 1 && !tier1HasDirectPushPull {
		zonePolicies = append(zonePolicies, topology.ZonePolicy{
			FromZone:       "tier-1",
			ToZone:         "tier-0",
			Allowed:        true,
			RequireBastion: true,
			Reason:         "branch-to-group requires SSH bastion tunnel",
		})
	}
	for lvl := 2; lvl <= maxLevel; lvl++ {
		zonePolicies = append(zonePolicies, topology.ZonePolicy{
			FromZone: fmt.Sprintf("tier-%d", lvl),
			ToZone:   "tier-0",
			Allowed:  false,
			Reason:   "station/lower-tier cannot directly access group (firewall blocked)",
		})
	}

	graph, err := topology.NewGraphTopology(topo.Version, gNodes, gEdges, []*topology.SubgraphGroup{group}, zonePolicies)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("convert tree to graph failed: %w", err)
	}
	graph.ControlPlaneNodeID = controlPlaneID
	return graph, templates, bindings, warnings, nil
}
