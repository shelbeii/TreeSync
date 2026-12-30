package rules

import (
	"fmt"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strings"

	"github.com/treesync/treesync/internal/topology"
)

var graphSafeIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func isValidFilterOp(op string) bool {
	switch strings.ToLower(strings.TrimSpace(op)) {
	case "=", "==", "!=", "<>", ">", ">=", "<", "<=", "in", "not_in", "contains", "is_null", "is_not_null":
		return true
	default:
		return false
	}
}

func isValidConflictStrategy(s ConflictStrategy) bool {
	switch s {
	case "", ConflictHLCLWW, ConflictHigherLevelWins, ConflictLowerLevelWins,
		ConflictFieldMerge, ConflictManualReview, ConflictNodePriorityWins,
		ConflictSourceWins, ConflictTargetWins:
		return true
	default:
		return false
	}
}

func isValidDialDirection(d topology.DialDirection) bool {
	switch d {
	case "", topology.DialSourceToTarget, topology.DialTargetToSource, topology.DialMutual:
		return true
	default:
		return false
	}
}

func isValidTransportMode(m topology.TransportMode) bool {
	switch m {
	case "", topology.TransportParentPullPush, topology.TransportReverseWSTunnel,
		topology.TransportDirectPushPull, topology.TransportSSHBastion:
		return true
	default:
		return false
	}
}

func isValidEdgeSyncMode(m topology.EdgeSyncMode) bool {
	switch m {
	case "", topology.EdgeSyncRealtimeWS, topology.EdgeSyncIntervalPoll,
		topology.EdgeSyncCronBatch, topology.EdgeSyncManualOnce:
		return true
	default:
		return false
	}
}

func isValidRelayPolicy(p topology.RelayPolicy) bool {
	switch p {
	case "", topology.RelayLocalOnly, topology.RelayAll, topology.RelayFromEdges:
		return true
	default:
		return false
	}
}

func isValidEdgeInitMode(m topology.EdgeInitMode) bool {
	switch m {
	case "", topology.EdgeInitFromNow, topology.EdgeInitSnapshotAndCDC:
		return true
	default:
		return false
	}
}

func isValidSchemaMismatchPolicy(p SchemaMismatchPolicy) bool {
	switch p {
	case "", SchemaIgnoreExtraCols, SchemaSendToDLQ:
		return true
	default:
		return false
	}
}

func isValidGraphEndpointURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	if u.Path != "" && u.Path != "/" {
		return false
	}
	return true
}

func validateRuleTableFields(r *EdgeTableRule, scopeLabel string, edgeIDs []string, addErr, addWarn func(GraphDiagnostic)) {
	if r == nil || !r.Enabled {
		return
	}
	if r.SourceTable == "" {
		addErr(GraphDiagnostic{Code: "RULE_SOURCE_TABLE_EMPTY", Message: fmt.Sprintf("%s存在未指定源表名的规则", scopeLabel), EdgeIDs: edgeIDs})
		return
	}
	if r.IsWildcard() {
		if _, err := path.Match(r.SourceTable, ""); err != nil {
			addErr(GraphDiagnostic{
				Code:    "INVALID_SOURCE_TABLE_GLOB",
				Message: fmt.Sprintf("%s的源表通配符 %q 语法无效：%v", scopeLabel, r.SourceTable, err),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
	} else if !graphSafeIdentRe.MatchString(r.SourceTable) {
		addErr(GraphDiagnostic{
			Code:    "INVALID_SOURCE_TABLE_IDENT",
			Message: fmt.Sprintf("%s的源表名 %q 包含非法 SQL 标识符字符", scopeLabel, r.SourceTable),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
		})
	} else if isReservedSystemTable(r.SourceTable) {
		addErr(GraphDiagnostic{
			Code:    "RESERVED_SOURCE_TABLE",
			Message: fmt.Sprintf("%s的源表名 %q 为系统保留内部表（_sync_*/sqlite_*），禁止配置同步规则", scopeLabel, r.SourceTable),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
		})
	}
	for _, ex := range r.ExcludeTables {
		ex = strings.TrimSpace(ex)
		if ex == "" {
			continue
		}
		if _, err := path.Match(ex, ""); err != nil {
			addErr(GraphDiagnostic{
				Code:    "INVALID_EXCLUDE_TABLE_GLOB",
				Message: fmt.Sprintf("%s表 %q 的排除通配符 %q 语法无效：%v", scopeLabel, r.SourceTable, ex, err),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
	}
	if !isValidConflictStrategy(r.ConflictStrategy) {
		addErr(GraphDiagnostic{
			Code:    "INVALID_CONFLICT_STRATEGY",
			Message: fmt.Sprintf("%s表 %q 的冲突策略 %q 非法", scopeLabel, r.SourceTable, r.ConflictStrategy),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
		})
	}
	if !isValidSchemaMismatchPolicy(r.SchemaMismatchPolicy) {
		addErr(GraphDiagnostic{
			Code:    "INVALID_SCHEMA_MISMATCH_POLICY",
			Message: fmt.Sprintf("%s表 %q 的结构不一致策略 %q 非法", scopeLabel, r.SourceTable, r.SchemaMismatchPolicy),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
		})
	}
	if r.PrimaryKey != "" {
		for _, pkPart := range strings.Split(r.PrimaryKey, ",") {
			c := strings.TrimSpace(pkPart)
			if c == "" || !graphSafeIdentRe.MatchString(c) {
				addErr(GraphDiagnostic{
					Code:    "INVALID_PRIMARY_KEY_IDENT",
					Message: fmt.Sprintf("%s表 %q 的主键字段 %q 包含非法 SQL 标识符", scopeLabel, r.SourceTable, r.PrimaryKey),
					EdgeIDs: edgeIDs,
					Table:   r.SourceTable,
				})
				break
			}
		}
	}
	if r.IsWildcard() && r.TargetTable != "" {
		addErr(GraphDiagnostic{
			Code:    "WILDCARD_TARGET_TABLE_FORBIDDEN",
			Message: fmt.Sprintf("%s的通配符规则 %q 不允许设置固定目标表名 %q", scopeLabel, r.SourceTable, r.TargetTable),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
			FixHint: "表名映射仅支持单表精准规则，请清空目标表名或拆分为单表规则。",
		})
	}
	if r.TargetTable != "" && !graphSafeIdentRe.MatchString(r.TargetTable) {
		addErr(GraphDiagnostic{
			Code:    "INVALID_TARGET_TABLE_IDENT",
			Message: fmt.Sprintf("%s的目标表名 %q 包含非法 SQL 标识符字符", scopeLabel, r.TargetTable),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
		})
	} else if r.TargetTable != "" && isReservedSystemTable(r.TargetTable) {
		addErr(GraphDiagnostic{
			Code:    "RESERVED_TARGET_TABLE",
			Message: fmt.Sprintf("%s的目标表名 %q 为系统保留内部表（_sync_*/sqlite_*），禁止写入系统元数据表", scopeLabel, r.TargetTable),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
		})
	}
	if r.TargetPrimaryKey != "" {
		for _, pkPart := range strings.Split(r.TargetPrimaryKey, ",") {
			c := strings.TrimSpace(pkPart)
			if c == "" || !graphSafeIdentRe.MatchString(c) {
				addErr(GraphDiagnostic{
					Code:    "INVALID_TARGET_PK_IDENT",
					Message: fmt.Sprintf("%s表 %q 的目标主键字段 %q 包含非法 SQL 标识符", scopeLabel, r.SourceTable, r.TargetPrimaryKey),
					EdgeIDs: edgeIDs,
					Table:   r.SourceTable,
				})
				break
			}
		}
	}
	for _, col := range r.IncludeColumns {
		if !graphSafeIdentRe.MatchString(strings.TrimSpace(col)) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_INCLUDE_COLUMN_IDENT",
				Message: fmt.Sprintf("%s表 %q 的白名单列名 %q 非法", scopeLabel, r.SourceTable, col),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
	}
	for _, col := range r.ExcludeColumns {
		if !graphSafeIdentRe.MatchString(strings.TrimSpace(col)) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_EXCLUDE_COLUMN_IDENT",
				Message: fmt.Sprintf("%s表 %q 的黑名单列名 %q 非法", scopeLabel, r.SourceTable, col),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
	}
	if len(r.IncludeColumns) > 0 && len(r.ExcludeColumns) > 0 {
		addWarn(GraphDiagnostic{
			Code:    "RULE_INCLUDE_AND_EXCLUDE_BOTH_SET",
			Message: fmt.Sprintf("%s表 %q 同时配置了列白名单与列黑名单，白名单优先生效、黑名单将被忽略", scopeLabel, r.SourceTable),
			EdgeIDs: edgeIDs,
			Table:   r.SourceTable,
			FixHint: "建议仅保留列白名单或列黑名单其中一项。",
		})
	}
	mappedTargets := make(map[string]string, len(r.ColumnMapping))
	srcMapKeys := make([]string, 0, len(r.ColumnMapping))
	for srcCol := range r.ColumnMapping {
		srcMapKeys = append(srcMapKeys, srcCol)
	}
	sort.Strings(srcMapKeys)
	for _, srcCol := range srcMapKeys {
		dstCol := r.ColumnMapping[srcCol]
		if !graphSafeIdentRe.MatchString(srcCol) || !graphSafeIdentRe.MatchString(dstCol) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_COLUMN_MAPPING_IDENT",
				Message: fmt.Sprintf("%s表 %q 的列映射 %q -> %q 包含非法 SQL 标识符", scopeLabel, r.SourceTable, srcCol, dstCol),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
			continue
		}
		if prevSrc, dup := mappedTargets[dstCol]; dup {
			addErr(GraphDiagnostic{
				Code:    "DUPLICATE_COLUMN_MAPPING_TARGET",
				Message: fmt.Sprintf("%s表 %q 的列映射存在目标列冲突：%q 与 %q 同时映射到 %q", scopeLabel, r.SourceTable, prevSrc, srcCol, dstCol),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		} else {
			mappedTargets[dstCol] = srcCol
		}
	}
	for _, tr := range r.ColumnTransforms {
		if !graphSafeIdentRe.MatchString(tr.Column) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_TRANSFORM_COLUMN",
				Message: fmt.Sprintf("%s表 %q 的列转换字段名 %q 非法", scopeLabel, r.SourceTable, tr.Column),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
		if !IsValidColumnTransformType(tr.Type) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_TRANSFORM_TYPE",
				Message: fmt.Sprintf("%s表 %q 的列转换类型 %q 不受支持（防止静默漏脱敏）", scopeLabel, r.SourceTable, tr.Type),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
				FixHint: "合法类型：MASK_PHONE、MASK_IDCARD、MASK_EMAIL、SHA256、CONST_VALUE、SOURCE_NODE_TAG。",
			})
		}
	}
	for _, f := range r.RowFilters {
		if strings.TrimSpace(f.Column) == "" || !graphSafeIdentRe.MatchString(strings.TrimSpace(f.Column)) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_ROW_FILTER_COLUMN",
				Message: fmt.Sprintf("%s表 %q 的行过滤列名 %q 非法", scopeLabel, r.SourceTable, f.Column),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
		if !isValidFilterOp(f.Op) {
			addErr(GraphDiagnostic{
				Code:    "INVALID_ROW_FILTER_OP",
				Message: fmt.Sprintf("%s表 %q 的行过滤运算符 %q 非法", scopeLabel, r.SourceTable, f.Op),
				EdgeIDs: edgeIDs,
				Table:   r.SourceTable,
			})
		}
	}
}

// GraphDiagnostic describes an error, warning, or informational finding produced by ValidateGraph.
type GraphDiagnostic struct {
	Severity string   `json:"severity"` // "error" | "warning" | "info"
	Code     string   `json:"code"`
	Message  string   `json:"message"`
	NodeIDs  []string `json:"node_ids,omitempty"`
	EdgeIDs  []string `json:"edge_ids,omitempty"`
	Table    string   `json:"table,omitempty"`
	FixHint  string   `json:"fix_hint,omitempty"`
}

// SubgraphSummary summarizes one weakly connected component (WCC) on the canvas.
type SubgraphSummary struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	NodeIDs       []string `json:"node_ids"`
	EdgeIDs       []string `json:"edge_ids"`
	HasCycle      bool     `json:"has_cycle"`
	HasDiamond    bool     `json:"has_diamond"`
	HasFanIn      bool     `json:"has_fan_in"`
	TopologyShape string   `json:"topology_shape"` // "isolated" | "tree" | "dag" | "bidirectional_pair" | "mesh_cycle"
}

// CycleSummary reports a strongly connected component (SCC) of nodes for a table.
type CycleSummary struct {
	Table   string   `json:"table"`
	NodeIDs []string `json:"node_ids"`
	EdgeIDs []string `json:"edge_ids"`
	Safe    bool     `json:"safe"`
}

// DiamondSummary reports a diamond-merge pattern where a table flows from SourceNodeID to TargetNodeID along >= 2 paths.
type DiamondSummary struct {
	Table               string   `json:"table"`
	SourceNodeID        string   `json:"source_node_id"`
	TargetNodeID        string   `json:"target_node_id"`
	EdgeIDs             []string `json:"edge_ids"`
	DivergentProjection bool     `json:"divergent_projection"`
}

// FanInSummary reports a multi-source fan-in where >= 2 edges write to the same target table on TargetNodeID.
type FanInSummary struct {
	TargetNodeID        string   `json:"target_node_id"`
	TargetTable         string   `json:"target_table"`
	SourceNodeIDs       []string `json:"source_node_ids"`
	EdgeIDs             []string `json:"edge_ids"`
	HasSourceTagProtect bool     `json:"has_source_tag_protect"`
	HasAutoIncRisk      bool     `json:"has_auto_inc_risk"`
}

// GraphValidationReport is the complete static analysis output for a GraphTopology draft or live config.
type GraphValidationReport struct {
	Valid     bool              `json:"valid"`
	Errors    []GraphDiagnostic `json:"errors,omitempty"`
	Warnings  []GraphDiagnostic `json:"warnings,omitempty"`
	Subgraphs []SubgraphSummary `json:"subgraphs"`
	Cycles    []CycleSummary    `json:"cycles,omitempty"`
	Diamonds  []DiamondSummary  `json:"diamonds,omitempty"`
	FanIns    []FanInSummary    `json:"fan_ins,omitempty"`
}

// GraphValidationOptions supplies optional live schema telemetry for deeper static checks.
type GraphValidationOptions struct {
	// AutoIncTablesByNode maps nodeID -> set of table names whose primary key uses AUTO_INCREMENT / SERIAL.
	AutoIncTablesByNode map[string]map[string]bool
	// KnownTablesByNode maps nodeID -> list of discovered business table names (for wildcard expansion preview).
	KnownTablesByNode map[string][]string
}

type graphPropEdge struct {
	from     string
	to       string
	edge     *topology.SyncEdge
	rule     *EdgeTableRule
	srcTable string
	tgtTable string
	projSig  string
}

// ValidateGraph runs full structural, cycle (Tarjan SCC), conflict-convergence, lossy-transform,
// diamond-merge, multi-source fan-in, and network-zone static validation on a graph topology.
func ValidateGraph(
	graph *topology.GraphTopology,
	templates []*RuleTemplate,
	bindings map[string]*EdgeRuleBinding,
	opts GraphValidationOptions,
) *GraphValidationReport {
	rep := &GraphValidationReport{Valid: true}
	addErr := func(d GraphDiagnostic) {
		d.Severity = "error"
		rep.Errors = append(rep.Errors, d)
		rep.Valid = false
	}
	addWarn := func(d GraphDiagnostic) {
		d.Severity = "warning"
		rep.Warnings = append(rep.Warnings, d)
	}

	if graph == nil {
		addErr(GraphDiagnostic{Code: "GRAPH_NIL", Message: "图拓扑定义为空"})
		return rep
	}

	// Build template lookup and validate ALL rule templates directly (including unbound templates & duplicate SourceTables)
	tplByID := make(map[string]*RuleTemplate, len(templates))
	for _, t := range templates {
		if t == nil {
			continue
		}
		if strings.TrimSpace(t.ID) == "" {
			addErr(GraphDiagnostic{Code: "TEMPLATE_ID_EMPTY", Message: "存在未填写 ID 的规则模板"})
			continue
		}
		if _, dup := tplByID[t.ID]; dup {
			addErr(GraphDiagnostic{Code: "TEMPLATE_ID_DUPLICATE", Message: fmt.Sprintf("规则模板 ID %q 重复", t.ID)})
			continue
		}
		tplByID[t.ID] = t
		seenSrc := make(map[string]bool, len(t.TableRules))
		scopeLabel := fmt.Sprintf("规则模板 %q ", t.ID)
		for _, r := range t.TableRules {
			if r == nil {
				continue
			}
			rc := r.DeepCopy()
			rc.Normalize()
			if rc.SourceTable != "" {
				if seenSrc[rc.SourceTable] {
					addErr(GraphDiagnostic{
						Code:    "TEMPLATE_DUPLICATE_SOURCE_TABLE",
						Message: fmt.Sprintf("规则模板 %q 中存在重复的源表规则 %q", t.ID, rc.SourceTable),
						Table:   rc.SourceTable,
					})
				}
				seenSrc[rc.SourceTable] = true
			}
			validateRuleTableFields(rc, scopeLabel, nil, addErr, addWarn)
		}
	}

	// Flag orphan EdgeRuleBindings and duplicate SourceTables inside per-edge rule overrides
	if len(bindings) > 0 {
		bKeys := make([]string, 0, len(bindings))
		for eid := range bindings {
			bKeys = append(bKeys, eid)
		}
		sort.Strings(bKeys)
		for _, eid := range bKeys {
			b := bindings[eid]
			if b == nil {
				continue
			}
			if _, ok := graph.Edges[eid]; !ok {
				if b.TemplateID != "" || len(b.TableRules) > 0 {
					addWarn(GraphDiagnostic{
						Code:    "ORPHAN_EDGE_BINDING",
						Message: fmt.Sprintf("存在指向已删除连线 %q 的孤立规则绑定，发布时将被忽略", eid),
						EdgeIDs: []string{eid},
					})
				}
				continue
			}
			seenSrc := make(map[string]bool, len(b.TableRules))
			for _, r := range b.TableRules {
				if r == nil {
					continue
				}
				rc := r.DeepCopy()
				rc.Normalize()
				if rc.SourceTable != "" {
					if seenSrc[rc.SourceTable] {
						addErr(GraphDiagnostic{
							Code:    "EDGE_DUPLICATE_SOURCE_TABLE",
							Message: fmt.Sprintf("连线 %q 的自定义规则中存在重复的源表 %q", eid, rc.SourceTable),
							EdgeIDs: []string{eid},
							Table:   rc.SourceTable,
						})
					}
					seenSrc[rc.SourceTable] = true
				}
			}
		}
	}

	// 1. Structural node & edge checks (deterministic sorted order)
	if cpID := strings.TrimSpace(graph.ControlPlaneNodeID); cpID != "" && len(graph.Nodes) > 0 {
		if _, ok := graph.Nodes[cpID]; !ok {
			addErr(GraphDiagnostic{
				Code:    "CONTROL_PLANE_NODE_MISSING",
				Message: fmt.Sprintf("控制面节点 control_plane_node_id=%q 不存在于图拓扑节点列表中", cpID),
				NodeIDs: []string{cpID},
			})
		}
	}
	nodeIDs := make([]string, 0, len(graph.Nodes))
	for id := range graph.Nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	bizCodeOwner := make(map[string]string)
	for _, id := range nodeIDs {
		n := graph.Nodes[id]
		if n == nil {
			addErr(GraphDiagnostic{Code: "NODE_NIL", Message: fmt.Sprintf("节点 %q 为空", id), NodeIDs: []string{id}})
			continue
		}
		if err := topology.ValidateNodeID(n.ID); err != nil {
			addErr(GraphDiagnostic{Code: "NODE_ID_INVALID", Message: err.Error(), NodeIDs: []string{n.ID}})
		}
		if n.ID != id {
			addErr(GraphDiagnostic{Code: "NODE_ID_MISMATCH", Message: fmt.Sprintf("节点映射键 %q 与 node.id %q 不一致", id, n.ID), NodeIDs: []string{id}})
		}
		if ep := strings.TrimSpace(n.Endpoint); ep != "" {
			if !isValidGraphEndpointURL(ep) {
				addErr(GraphDiagnostic{
					Code:    "NODE_ENDPOINT_INVALID",
					Message: fmt.Sprintf("节点 %q 的访问地址 %q 不是合法的 http(s) URL（禁止包含路径/参数/片段/凭证）", n.ID, n.Endpoint),
					NodeIDs: []string{n.ID},
					FixHint: "请填写纯粹的 http://host:port 或 https://host:port 地址。",
				})
			}
		}
		for _, bc := range topology.NormalizeBizCodes(n.BizCodes) {
			if prev, dup := bizCodeOwner[bc]; dup && prev != n.ID {
				addWarn(GraphDiagnostic{
					Code:    "DUPLICATE_BIZ_CODE",
					Message: fmt.Sprintf("业务编码 %q 同时配置在节点 %q 与 %q 上，路由解析将仅命中按字典序靠前的节点", bc, prev, n.ID),
					NodeIDs: []string{prev, n.ID},
				})
			} else {
				bizCodeOwner[bc] = n.ID
			}
		}
	}

	edgeIDsAll := make([]string, 0, len(graph.Edges))
	for id := range graph.Edges {
		edgeIDsAll = append(edgeIDsAll, id)
	}
	sort.Strings(edgeIDsAll)

	effectiveRulesByEdge := make(map[string][]*EdgeTableRule, len(graph.Edges))
	for _, id := range edgeIDsAll {
		e := graph.Edges[id]
		if e == nil {
			addErr(GraphDiagnostic{Code: "EDGE_NIL", Message: fmt.Sprintf("边 %q 为空", id), EdgeIDs: []string{id}})
			continue
		}
		if err := topology.ValidateEdgeID(e.ID); err != nil {
			addErr(GraphDiagnostic{Code: "EDGE_ID_INVALID", Message: err.Error(), EdgeIDs: []string{e.ID}})
		}
		if e.ID != id {
			addErr(GraphDiagnostic{Code: "EDGE_ID_MISMATCH", Message: fmt.Sprintf("边映射键 %q 与 edge.id %q 不一致", id, e.ID), EdgeIDs: []string{id}})
		}
		if e.SourceNodeID == e.TargetNodeID {
			addErr(GraphDiagnostic{
				Code:    "EDGE_SELF_LOOP",
				Message: fmt.Sprintf("连线 %q 不能将节点 %q 连接到自身", e.ID, e.SourceNodeID),
				NodeIDs: []string{e.SourceNodeID},
				EdgeIDs: []string{e.ID},
				FixHint: "请删除该自环连线，选择两个不同节点建立同步关系。",
			})
		}
		if _, ok := graph.Nodes[e.SourceNodeID]; !ok {
			addErr(GraphDiagnostic{Code: "EDGE_MISSING_SOURCE", Message: fmt.Sprintf("连线 %q 的源节点 %q 不存在", e.ID, e.SourceNodeID), EdgeIDs: []string{e.ID}})
		}
		if _, ok := graph.Nodes[e.TargetNodeID]; !ok {
			addErr(GraphDiagnostic{Code: "EDGE_MISSING_TARGET", Message: fmt.Sprintf("连线 %q 的目标节点 %q 不存在", e.ID, e.TargetNodeID), EdgeIDs: []string{e.ID}})
		}
		if !isValidDialDirection(e.DialDirection) {
			addErr(GraphDiagnostic{Code: "EDGE_INVALID_DIAL_DIRECTION", Message: fmt.Sprintf("连线 %q 的拨号方向 %q 非法", e.ID, e.DialDirection), EdgeIDs: []string{e.ID}})
		}
		if !isValidTransportMode(e.TransportMode) {
			addErr(GraphDiagnostic{Code: "EDGE_INVALID_TRANSPORT_MODE", Message: fmt.Sprintf("连线 %q 的传输模式 %q 非法", e.ID, e.TransportMode), EdgeIDs: []string{e.ID}})
		}
		if !isValidEdgeSyncMode(e.SyncMode) {
			addErr(GraphDiagnostic{Code: "EDGE_INVALID_SYNC_MODE", Message: fmt.Sprintf("连线 %q 的调度模式 %q 非法", e.ID, e.SyncMode), EdgeIDs: []string{e.ID}})
		}
		if !isValidRelayPolicy(e.RelayPolicy) {
			addErr(GraphDiagnostic{Code: "EDGE_INVALID_RELAY_POLICY", Message: fmt.Sprintf("连线 %q 的中继策略 %q 非法", e.ID, e.RelayPolicy), EdgeIDs: []string{e.ID}})
		}
		if !isValidEdgeInitMode(e.InitMode) {
			addErr(GraphDiagnostic{Code: "EDGE_INVALID_INIT_MODE", Message: fmt.Sprintf("连线 %q 的初始化模式 %q 非法", e.ID, e.InitMode), EdgeIDs: []string{e.ID}})
		}
		if e.SyncMode == topology.EdgeSyncCronBatch {
			if err := topology.ValidateCronExpr(e.CronExpr); err != nil {
				addErr(GraphDiagnostic{
					Code:    "EDGE_INVALID_CRON",
					Message: fmt.Sprintf("定时连线 %q 的 Cron 表达式 %q 无效：%v", e.ID, e.CronExpr, err),
					EdgeIDs: []string{e.ID},
					FixHint: "请使用标准 5 段 Cron 表达式（如 0 2 * * * 或 */15 * * * *）。",
				})
			}
		}
		if e.RelayPolicy == topology.RelayFromEdges {
			if len(e.RelayFromEdgeIDs) == 0 {
				addErr(GraphDiagnostic{
					Code:    "EDGE_RELAY_FROM_EMPTY",
					Message: fmt.Sprintf("连线 %q 选择了定向中继（relay_from_edges），但未指定允许透传的上游边列表", e.ID),
					EdgeIDs: []string{e.ID},
					FixHint: "请至少选择一条入边，或将中继策略切换为 local_only / relay_all。",
				})
			}
			for _, refID := range e.RelayFromEdgeIDs {
				if refID == e.ID {
					addErr(GraphDiagnostic{
						Code:    "EDGE_RELAY_SELF_REF",
						Message: fmt.Sprintf("连线 %q 的中继白名单不能引用自身", e.ID),
						EdgeIDs: []string{e.ID},
					})
					continue
				}
				refEdge, ok := graph.Edges[refID]
				if !ok || refEdge == nil {
					addErr(GraphDiagnostic{
						Code:    "EDGE_INVALID_RELAY_REF",
						Message: fmt.Sprintf("连线 %q 的中继白名单引用了不存在的边 %q", e.ID, refID),
						EdgeIDs: []string{e.ID},
					})
					continue
				}
				// Verify refEdge can deliver events into e.SourceNodeID (or e.TargetNodeID if e is bidirectional)
				deliversTo := func(nodeID string) bool {
					return refEdge.TargetNodeID == nodeID || (refEdge.Bidirectional && refEdge.SourceNodeID == nodeID)
				}
				if !deliversTo(e.SourceNodeID) && !(e.Bidirectional && deliversTo(e.TargetNodeID)) {
					addWarn(GraphDiagnostic{
						Code:    "EDGE_RELAY_REF_NOT_INCIDENT",
						Message: fmt.Sprintf("连线 %q 的中继白名单边 %q 未指向本边起点，规则不会生效", e.ID, refID),
						EdgeIDs: []string{e.ID, refID},
					})
				}
			}
		}
		for _, foID := range e.FailoverEdgeIDs {
			if foID == e.ID {
				addErr(GraphDiagnostic{Code: "EDGE_FAILOVER_SELF_REF", Message: fmt.Sprintf("连线 %q 的备援边不能引用自身", e.ID), EdgeIDs: []string{e.ID}})
			} else if _, ok := graph.Edges[foID]; !ok {
				addErr(GraphDiagnostic{Code: "EDGE_INVALID_FAILOVER_REF", Message: fmt.Sprintf("连线 %q 的备援边引用了不存在的边 %q", e.ID, foID), EdgeIDs: []string{e.ID}})
			}
		}
		if e.TemplateID != "" {
			if _, ok := tplByID[e.TemplateID]; !ok {
				addErr(GraphDiagnostic{
					Code:    "EDGE_MISSING_TEMPLATE",
					Message: fmt.Sprintf("连线 %q 引用了不存在的规则模板 %q", e.ID, e.TemplateID),
					EdgeIDs: []string{e.ID},
				})
			}
		}
		if bindings != nil {
			if b := bindings[e.ID]; b != nil && strings.TrimSpace(b.TemplateID) != "" && b.TemplateID != e.TemplateID {
				if _, ok := tplByID[strings.TrimSpace(b.TemplateID)]; !ok {
					addErr(GraphDiagnostic{
						Code:    "EDGE_MISSING_TEMPLATE",
						Message: fmt.Sprintf("连线 %q 的规则绑定引用了不存在的规则模板 %q", e.ID, b.TemplateID),
						EdgeIDs: []string{e.ID},
					})
				}
			}
		}
		if e.IntervalMS < 0 {
			addErr(GraphDiagnostic{
				Code:    "EDGE_INVALID_INTERVAL",
				Message: fmt.Sprintf("连线 %q 的轮询间隔 interval_ms=%d 不能为负数", e.ID, e.IntervalMS),
				EdgeIDs: []string{e.ID},
			})
		} else if e.SyncMode == topology.EdgeSyncIntervalPoll && e.IntervalMS > 0 && e.IntervalMS < 100 {
			addWarn(GraphDiagnostic{
				Code:    "EDGE_INTERVAL_TOO_LOW",
				Message: fmt.Sprintf("连线 %q 的轮询间隔 %dms 过低，可能导致高频空轮询压垮数据库/网络", e.ID, e.IntervalMS),
				EdgeIDs: []string{e.ID},
				FixHint: "建议将轮询间隔设为 >= 500ms，或切换为实时 WebSocket 隧道模式。",
			})
		}
		if e.MaxLagRetentionHours < 0 {
			addErr(GraphDiagnostic{
				Code:    "EDGE_INVALID_MAX_LAG_RETENTION",
				Message: fmt.Sprintf("连线 %q 的最大滞后保留时长 max_lag_retention_hours=%d 不能为负数", e.ID, e.MaxLagRetentionHours),
				EdgeIDs: []string{e.ID},
			})
		}
		if e.Enabled && e.TransportMode == topology.TransportSSHBastion {
			if !e.Bastion.Enabled || strings.TrimSpace(e.Bastion.Host) == "" {
				addErr(GraphDiagnostic{
					Code:    "EDGE_BASTION_INCOMPLETE",
					Message: fmt.Sprintf("连线 %q 选择了 SSH 跳板机模式，但未完整配置跳板机地址", e.ID),
					EdgeIDs: []string{e.ID},
					FixHint: "请填写跳板机 Host/Port/Username 与认证方式，或切换为其他传输模式。",
				})
			} else if e.Bastion.Port < 0 || e.Bastion.Port > 65535 {
				addErr(GraphDiagnostic{
					Code:    "EDGE_BASTION_INVALID_PORT",
					Message: fmt.Sprintf("连线 %q 的跳板机端口 %d 超出合法范围 [1, 65535]", e.ID, e.Bastion.Port),
					EdgeIDs: []string{e.ID},
				})
			}
		}

		// Zone policy reachability check
		if e.Enabled && len(graph.ZonePolicies) > 0 {
			checkDial := func(dialer, peer string) {
				dec := graph.CheckZonePolicy(dialer, peer)
				if !dec.Allowed {
					addErr(GraphDiagnostic{
						Code:    "EDGE_ZONE_BLOCKED",
						Message: fmt.Sprintf("连线 %q 当前拨号方向 (%s -> %s) 被网络区域策略阻断：%s", e.ID, dialer, peer, dec.Reason),
						NodeIDs: []string{dialer, peer},
						EdgeIDs: []string{e.ID},
						FixHint: "请将连线的“网络拨号方向”翻转为允许建连的一侧（数据流向保持不变）。",
					})
				} else if dec.RequireBastion && e.TransportMode != topology.TransportSSHBastion {
					addErr(GraphDiagnostic{
						Code:    "EDGE_ZONE_REQUIRE_BASTION",
						Message: fmt.Sprintf("连线 %q 拨号方向 (%s -> %s) 按区域策略强制要求经由 SSH 跳板机：%s", e.ID, dialer, peer, dec.Reason),
						NodeIDs: []string{dialer, peer},
						EdgeIDs: []string{e.ID},
						FixHint: "请切换该边传输模式为 SSH 跳板机，或反转拨号方向由可达一侧主动拉推。",
					})
				}
			}
			if e.DialDirection == topology.DialMutual {
				checkDial(e.SourceNodeID, e.TargetNodeID)
				checkDial(e.TargetNodeID, e.SourceNodeID)
			} else {
				dialer := graph.DialerNodeID(e)
				if peer, ok := topology.EdgePeerFor(e, dialer); ok {
					checkDial(dialer, peer)
				}
			}
		}

		effRules := ResolveEffectiveEdgeRules(e, templates, bindings)
		effectiveRulesByEdge[e.ID] = effRules
		if e.Enabled && len(effRules) == 0 {
			addWarn(GraphDiagnostic{
				Code:    "EDGE_NO_TABLE_RULES",
				Message: fmt.Sprintf("连线 %q (%s -> %s) 尚未配置任何同步表规则或模板，将不会同步任何数据", e.ID, e.SourceNodeID, e.TargetNodeID),
				NodeIDs: []string{e.SourceNodeID, e.TargetNodeID},
				EdgeIDs: []string{e.ID},
				FixHint: "请为该连线绑定规则模板或添加至少一条表规则。",
			})
		}
		edgeScopeLabel := fmt.Sprintf("连线 %q ", e.ID)
		for _, r := range effRules {
			if !r.Enabled {
				continue
			}
			validateRuleTableFields(r, edgeScopeLabel, []string{e.ID}, addErr, addWarn)

			// Direct bidirectional edge invariants (2-node cycle)
			if e.Enabled && e.Bidirectional {
				if r.IsMutatingOrLossy() {
					addErr(GraphDiagnostic{
						Code:    "BIDIRECTIONAL_LOSSY_TRANSFORM",
						Message: fmt.Sprintf("双向连线 %q (%s ⇄ %s) 表 %q 配置了脱敏/转换/表名或列名改写，会导致回流数据污染或死循环", e.ID, e.SourceNodeID, e.TargetNodeID, r.SourceTable),
						NodeIDs: []string{e.SourceNodeID, e.TargetNodeID},
						EdgeIDs: []string{e.ID},
						Table:   r.SourceTable,
						FixHint: "请将该连线改为“单向同步”，或移除脱敏、改表名、改列名等有损/变形转换。",
					})
				}
				if !IsConvergentCycleStrategy(r.ConflictStrategy) {
					addErr(GraphDiagnostic{
						Code:    "BIDIRECTIONAL_NON_CONVERGENT_CONFLICT",
						Message: fmt.Sprintf("双向连线 %q (%s ⇄ %s) 表 %q 使用了非全序冲突策略 %q，双端并发修改将无法收敛", e.ID, e.SourceNodeID, e.TargetNodeID, r.SourceTable, r.ConflictStrategy),
						NodeIDs: []string{e.SourceNodeID, e.TargetNodeID},
						EdgeIDs: []string{e.ID},
						Table:   r.SourceTable,
						FixHint: "双向连线必须使用 HLC_LWW、NODE_PRIORITY_WINS、FIELD_MERGE 或 MANUAL_REVIEW。",
					})
				}
			}
		}
	}

	// Build a safe clone to index WCC & adjacency even if partial errors occurred above.
	validEdges := make([]*topology.SyncEdge, 0, len(graph.Edges))
	for _, e := range graph.Edges {
		if e == nil || !e.Enabled || e.SourceNodeID == e.TargetNodeID {
			continue
		}
		if _, ok := graph.Nodes[e.SourceNodeID]; !ok {
			continue
		}
		if _, ok := graph.Nodes[e.TargetNodeID]; !ok {
			continue
		}
		validEdges = append(validEdges, e)
	}
	sort.Slice(validEdges, func(i, j int) bool { return validEdges[i].ID < validEdges[j].ID })

	// 2. Build per-table directed propagation graphs and run Tarjan SCC, Diamond, and Fan-In analysis.
	// Collect all table keys referenced across active edge rules (concrete names + wildcard tokens + discovered tables).
	tableKeysSet := make(map[string]bool)
	for _, e := range validEdges {
		for _, r := range effectiveRulesByEdge[e.ID] {
			if !r.Enabled || r.SourceTable == "" {
				continue
			}
			tableKeysSet[r.SourceTable] = true
			if r.TargetTable != "" && !r.IsWildcard() {
				tableKeysSet[r.TargetTable] = true
			}
		}
		if opts.KnownTablesByNode != nil {
			checkKnown := func(nodeID string) {
				for _, kt := range opts.KnownTablesByNode[nodeID] {
					if r, matched := MatchEdgeTableRule(effectiveRulesByEdge[e.ID], kt); matched && r != nil {
						tableKeysSet[kt] = true
					}
				}
			}
			checkKnown(e.SourceNodeID)
			if e.Bidirectional {
				checkKnown(e.TargetNodeID)
			}
		}
	}
	// Synthesize concrete witness table names for overlapping active wildcard pairs (e.g. "biz_*" ∩ "*_orders" -> "biz__orders")
	// so cross-wildcard cycles cannot slip past Tarjan SCC / non-convergent / lossy-transform validation!
	var activeWildcards []string
	for tk := range tableKeysSet {
		if tk != "*" && strings.ContainsAny(tk, "*?[") {
			activeWildcards = append(activeWildcards, tk)
		}
	}
	sort.Strings(activeWildcards)
	for i := 0; i < len(activeWildcards); i++ {
		for j := i + 1; j < len(activeWildcards); j++ {
			if w := wildcardIntersectionWitness(activeWildcards[i], activeWildcards[j]); w != "" {
				tableKeysSet[w] = true
			}
		}
	}
	tableKeys := make([]string, 0, len(tableKeysSet))
	for tk := range tableKeysSet {
		tableKeys = append(tableKeys, tk)
	}
	sort.Strings(tableKeys)

	// Track per-node-target Fan-In across all active edges (grouped by (targetNode, targetTable))
	type fanInKey struct {
		targetNode  string
		targetTable string
	}
	fanInMap := make(map[fanInKey][]graphPropEdge)

	cycleNodesSet := make(map[string]bool)
	diamondNodesSet := make(map[string]bool)
	fanInNodesSet := make(map[string]bool)

	// Record Fan-In edges once per logical directed edge & enabled rule (expanding wildcards via KnownTablesByNode when available)
	for _, e := range validEdges {
		effRules := effectiveRulesByEdge[e.ID]
		dirs := []struct {
			from, to string
		}{{e.SourceNodeID, e.TargetNodeID}}
		if e.Bidirectional {
			dirs = append(dirs, struct {
				from, to string
			}{e.TargetNodeID, e.SourceNodeID})
		}
		for _, d := range dirs {
			seenTargetsForDir := make(map[string]bool)
			recordFanIn := func(r *EdgeTableRule, concreteSrc string) {
				tgtTbl := r.EffectiveTargetTable(concreteSrc)
				if seenTargetsForDir[tgtTbl] {
					return
				}
				seenTargetsForDir[tgtTbl] = true
				pe := graphPropEdge{
					from:     d.from,
					to:       d.to,
					edge:     e,
					rule:     r,
					srcTable: concreteSrc,
					tgtTable: tgtTbl,
					projSig:  ProjectionSignature(r),
				}
				fk := fanInKey{targetNode: d.to, targetTable: tgtTbl}
				fanInMap[fk] = append(fanInMap[fk], pe)
			}
			if opts.KnownTablesByNode != nil && len(opts.KnownTablesByNode[d.from]) > 0 {
				for _, kt := range opts.KnownTablesByNode[d.from] {
					if mr, ok := MatchEdgeTableRule(effRules, kt); ok && mr != nil {
						recordFanIn(mr, kt)
					}
				}
			} else {
				// Draft/unexpanded mode: project wildcard rules onto all concrete tableKeys (including synthesized
				// wildcard-intersection witnesses) so wildcard-vs-concrete Fan-In collisions are caught pre-publish!
				for _, tk := range tableKeys {
					if strings.ContainsAny(tk, "*?[") {
						continue
					}
					if mr, ok := MatchEdgeTableRule(effRules, tk); ok && mr != nil {
						recordFanIn(mr, tk)
					}
				}
			}
			for _, r := range effRules {
				if !r.Enabled || r.SourceTable == "" {
					continue
				}
				if r.IsWildcard() && opts.KnownTablesByNode != nil && len(opts.KnownTablesByNode[d.from]) > 0 {
					continue
				}
				recordFanIn(r, r.SourceTable)
			}
		}
	}

	// Evaluate Fan-In multi-source collisions
	fanInKeys := make([]fanInKey, 0, len(fanInMap))
	for k := range fanInMap {
		fanInKeys = append(fanInKeys, k)
	}
	sort.Slice(fanInKeys, func(i, j int) bool {
		if fanInKeys[i].targetNode != fanInKeys[j].targetNode {
			return fanInKeys[i].targetNode < fanInKeys[j].targetNode
		}
		return fanInKeys[i].targetTable < fanInKeys[j].targetTable
	})
	for _, fk := range fanInKeys {
		pes := fanInMap[fk]
		// Count distinct source nodes writing to (targetNode, targetTable)
		srcSet := make(map[string]bool)
		edgeSet := make(map[string]bool)
		allTagged := true
		hasUnidirectional := false
		for _, pe := range pes {
			srcSet[pe.from] = true
			edgeSet[pe.edge.ID] = true
			if !pe.rule.HasSourceNodeTagPKProtection() {
				allTagged = false
			}
			if !pe.edge.Bidirectional {
				hasUnidirectional = true
			}
		}
		if len(srcSet) < 2 || !hasUnidirectional {
			continue
		}
		srcIDs := mapKeysSorted(srcSet)
		edgeIDs := mapKeysSorted(edgeSet)
		hasAutoInc := false
		if opts.AutoIncTablesByNode != nil {
			if m := opts.AutoIncTablesByNode[fk.targetNode]; m != nil && m[fk.targetTable] {
				hasAutoInc = true
			}
			for _, pe := range pes {
				if m := opts.AutoIncTablesByNode[pe.from]; m != nil {
					if m[pe.srcTable] || m[fk.targetTable] {
						hasAutoInc = true
					}
				}
			}
		}
		fanInNodesSet[fk.targetNode] = true
		rep.FanIns = append(rep.FanIns, FanInSummary{
			TargetNodeID:        fk.targetNode,
			TargetTable:         fk.targetTable,
			SourceNodeIDs:       srcIDs,
			EdgeIDs:             edgeIDs,
			HasSourceTagProtect: allTagged,
			HasAutoIncRisk:      hasAutoInc && !allTagged,
		})
		if !allTagged {
			msg := fmt.Sprintf("多源汇聚预警：节点 %v 同时向节点 %q 的表 %q 写入，若源端使用自增主键将导致覆盖冲突", srcIDs, fk.targetNode, fk.targetTable)
			if hasAutoInc {
				msg = fmt.Sprintf("高危主键冲突：检测到自增主键表 %q 由多个源节点 %v 同时汇聚至 %q，且未配置来源标识隔离", fk.targetTable, srcIDs, fk.targetNode)
			}
			addWarn(GraphDiagnostic{
				Code:    "FAN_IN_PK_COLLISION_RISK",
				Message: msg,
				NodeIDs: append([]string{fk.targetNode}, srcIDs...),
				EdgeIDs: edgeIDs,
				Table:   fk.targetTable,
				FixHint: "请确保使用全局唯一主键（UUID/雪花ID），或在汇聚边添加 SOURCE_NODE_TAG 列转换并设为联合主键。",
			})
		}
	}

	// Evaluate Tarjan SCC cycles & Diamond merges per table propagation graph
	// To catch cross-table rename cycles (e.g. A.t1 -> B.t2 -> A.t1), we also run a unified (node, table) state graph SCC check!
	type ntState struct {
		node  string
		table string
	}
	ntAdj := make(map[ntState][]struct {
		to   ntState
		edge *topology.SyncEdge
		rule *EdgeTableRule
	})
	ntNodes := make(map[ntState]bool)

	for _, tk := range tableKeys {
		// Per-table node graph for cycle & diamond analysis
		adj := make(map[string][]graphPropEdge)
		nodesInTable := make(map[string]bool)

		for _, e := range validEdges {
			r, ok := MatchEdgeTableRule(effectiveRulesByEdge[e.ID], tk)
			if !ok {
				// Also match wildcard token itself when tk is "*" or "biz_*"
				for _, cand := range effectiveRulesByEdge[e.ID] {
					if cand.Enabled && cand.SourceTable == tk {
						r, ok = cand, true
						break
					}
				}
			}
			if !ok {
				continue
			}
			tgtTbl := r.EffectiveTargetTable(tk)
			stFrom := ntState{node: e.SourceNodeID, table: tk}
			stTo := ntState{node: e.TargetNodeID, table: tgtTbl}
			ntNodes[stFrom] = true
			ntNodes[stTo] = true
			ntAdj[stFrom] = append(ntAdj[stFrom], struct {
				to   ntState
				edge *topology.SyncEdge
				rule *EdgeTableRule
			}{to: stTo, edge: e, rule: r})

			// Only include same-table edges in per-table `adj`; renamed-table edges (`tgtTbl != tk`)
			// are checked accurately in `ntAdj` / `detectCrossTableCycles` without false cycles or diamonds.
			if tgtTbl == tk {
				peFwd := graphPropEdge{from: e.SourceNodeID, to: e.TargetNodeID, edge: e, rule: r, tgtTable: tgtTbl, projSig: ProjectionSignature(r)}
				adj[e.SourceNodeID] = append(adj[e.SourceNodeID], peFwd)
				nodesInTable[e.SourceNodeID] = true
				nodesInTable[e.TargetNodeID] = true

				if e.Bidirectional {
					peRev := graphPropEdge{from: e.TargetNodeID, to: e.SourceNodeID, edge: e, rule: r, tgtTable: tgtTbl, projSig: ProjectionSignature(r)}
					adj[e.TargetNodeID] = append(adj[e.TargetNodeID], peRev)
				}
			}

			if e.Bidirectional {
				ntAdj[stTo] = append(ntAdj[stTo], struct {
					to   ntState
					edge *topology.SyncEdge
					rule *EdgeTableRule
				}{to: stFrom, edge: e, rule: r})
			}
		}

		// Tarjan SCC on ALL enabled directed edges for this table (including LOCAL_ONLY edges!),
		// because even LOCAL_ONLY opposite/cyclic write paths (A->B + B->A, or A->B(LOCAL_ONLY)->C->A)
		// still require convergent conflict strategies and lossless transforms to avoid divergence/corruption!
		allWriteSCCs := tarjanSCCStrings(mapKeysSorted(nodesInTable), func(u string) []string {
			var nexts []string
			for _, pe := range adj[u] {
				nexts = append(nexts, pe.to)
			}
			return nexts
		})

		// Also compute which edges can form a live multi-hop relay loop (respecting RelayLocalOnly and RelayFromEdges)
		edgeAllowsRelayFrom := func(nextEdge *topology.SyncEdge, prevEdgeID string) bool {
			if nextEdge == nil || prevEdgeID == "" || nextEdge.ID == prevEdgeID {
				return false
			}
			switch nextEdge.RelayPolicy {
			case topology.RelayLocalOnly:
				return false
			case topology.RelayFromEdges:
				for _, allowed := range nextEdge.RelayFromEdgeIDs {
					if allowed == prevEdgeID {
						return true
					}
				}
				return false
			default:
				return true
			}
		}

		emitWriteCycleChecks := func(cycleNodes []string, cycleEdges []graphPropEdge, isTrueMultiHop bool) {
			edgeIDSet := make(map[string]bool, len(cycleEdges))
			for _, pe := range cycleEdges {
				edgeIDSet[pe.edge.ID] = true
			}
			edgeIDs := mapKeysSorted(edgeIDSet)
			isSingleBidiEdge := len(cycleNodes) == 2 && len(edgeIDs) == 1 && len(cycleEdges) > 0 && cycleEdges[0].edge.Bidirectional

			if isTrueMultiHop || (len(cycleNodes) == 2 && !isSingleBidiEdge) {
				for _, nid := range cycleNodes {
					cycleNodesSet[nid] = true
				}
			}

			hasLossy := false
			hasNonConvergent := false
			strategies := make(map[ConflictStrategy]bool)
			for _, pe := range cycleEdges {
				if pe.rule.IsMutatingOrLossy() {
					hasLossy = true
				}
				if !IsConvergentCycleStrategy(pe.rule.ConflictStrategy) {
					hasNonConvergent = true
				}
				strategies[pe.rule.ConflictStrategy] = true
			}

			safe := !hasLossy && !hasNonConvergent && len(strategies) <= 1
			rep.Cycles = append(rep.Cycles, CycleSummary{
				Table:   tk,
				NodeIDs: cycleNodes,
				EdgeIDs: edgeIDs,
				Safe:    safe,
			})

			// Single bidirectional edge already emitted BIDIRECTIONAL_* errors above; check all other live write cycles.
			if isSingleBidiEdge {
				return
			}
			if hasLossy {
				addErr(GraphDiagnostic{
					Code:    "CYCLE_LOSSY_TRANSFORM",
					Message: fmt.Sprintf("检测到表 %q 存在有向环路 %v，且环内连线 %v 包含脱敏/转换/表名或列名改写，将导致无限回声污染", tk, cycleNodes, edgeIDs),
					NodeIDs: cycleNodes,
					EdgeIDs: edgeIDs,
					Table:   tk,
					FixHint: "请移除环内有损转换，或断开反向同步路径。",
				})
			}
			if hasNonConvergent {
				addErr(GraphDiagnostic{
					Code:    "CYCLE_NON_CONVERGENT_CONFLICT",
					Message: fmt.Sprintf("表 %q 的环路 %v 包含不可收敛冲突策略（SOURCE_WINS/TARGET_WINS），并发写入将永远震荡", tk, cycleNodes),
					NodeIDs: cycleNodes,
					EdgeIDs: edgeIDs,
					Table:   tk,
					FixHint: "环路内所有连线必须统一使用 HLC_LWW、NODE_PRIORITY_WINS、FIELD_MERGE 或 MANUAL_REVIEW。",
				})
			} else if len(strategies) > 1 {
				stratList := make([]string, 0, len(strategies))
				for s := range strategies {
					stratList = append(stratList, string(s))
				}
				sort.Strings(stratList)
				addErr(GraphDiagnostic{
					Code:    "CYCLE_INCONSISTENT_CONFLICT_STRATEGY",
					Message: fmt.Sprintf("表 %q 的环路 %v 内混用了不同冲突仲裁策略 %v，无法保证全环最终一致", tk, cycleNodes, stratList),
					NodeIDs: cycleNodes,
					EdgeIDs: edgeIDs,
					Table:   tk,
					FixHint: "请将环路内涉及该表的冲突策略统一为同一收敛策略（推荐 FIELD_MERGE 或 HLC_LWW）。",
				})
			} else if !hasLossy && isTrueMultiHop {
				addWarn(GraphDiagnostic{
					Code:    "MULTI_HOP_CYCLE_DETECTED",
					Message: fmt.Sprintf("检测到表 %q 的多跳透传环路 %v（已校验策略统一且无有损转换，运行时由 EventID 守恒 + Hops 防环）", tk, cycleNodes),
					NodeIDs: cycleNodes,
					EdgeIDs: edgeIDs,
					Table:   tk,
					FixHint: "若不需要环状网状同步，建议将其中一条边的中继策略设为 LOCAL_ONLY 以降低冗余流量。",
				})
			}
		}

		for _, comp := range allWriteSCCs {
			if len(comp) < 2 {
				continue
			}
			compSet := make(map[string]bool, len(comp))
			for _, nid := range comp {
				compSet[nid] = true
			}
			var internalEdges []graphPropEdge
			for _, u := range comp {
				for _, pe := range adj[u] {
					if compSet[pe.to] {
						internalEdges = append(internalEdges, pe)
					}
				}
			}

			// Case 1: 2-node SCC (single bidirectional edge or opposite unidirectional edges, even LOCAL_ONLY)
			if len(comp) == 2 {
				emitWriteCycleChecks(comp, internalEdges, false)
				continue
			}

			// Case 2: >=3-node SCC. Only edges that actually participate in a >=3-hop relay-capable cycle
			// (respecting RelayLocalOnly and RelayFromEdges) form a multi-hop propagation cycle!
			relayCycleEdgeSet := make(map[string]bool)
			relayCycleNodeSet := make(map[string]bool)
			type bfsStep struct {
				node      string
				edge      graphPropEdge
				hops      int
				parentIdx int
			}
			for _, startEdge := range internalEdges {
				visited := make(map[string]bool)
				steps := []bfsStep{{node: startEdge.to, edge: startEdge, hops: 1, parentIdx: -1}}
				visited[startEdge.to+"\x00"+startEdge.edge.ID] = true
				for head := 0; head < len(steps); head++ {
					cur := steps[head]
					if cur.hops >= len(comp) {
						continue
					}
					for _, nxt := range adj[cur.node] {
						if !compSet[nxt.to] || !edgeAllowsRelayFrom(nxt.edge, cur.edge.edge.ID) {
							continue
						}
						if nxt.to == startEdge.from {
							if cur.hops+1 >= 3 {
								relayCycleEdgeSet[nxt.edge.ID] = true
								relayCycleNodeSet[nxt.from] = true
								relayCycleNodeSet[nxt.to] = true
								for p := head; p >= 0; p = steps[p].parentIdx {
									relayCycleEdgeSet[steps[p].edge.edge.ID] = true
									relayCycleNodeSet[steps[p].edge.from] = true
									relayCycleNodeSet[steps[p].edge.to] = true
								}
							}
							continue
						}
						// Enforce simple-node-path traversal (matching runtime Hops防环): never revisit an intermediate
						// node already on this walk (fixes acyclic converted trees falsely triggering mesh_cycle!).
						revisitsNode := false
						for p := head; p >= 0; p = steps[p].parentIdx {
							if steps[p].node == nxt.to {
								revisitsNode = true
								break
							}
						}
						if revisitsNode {
							continue
						}
						k := nxt.to + "\x00" + nxt.edge.ID
						if !visited[k] {
							visited[k] = true
							steps = append(steps, bfsStep{node: nxt.to, edge: nxt, hops: cur.hops + 1, parentIdx: head})
						}
					}
				}
			}

			if len(relayCycleEdgeSet) > 0 {
				var relayEdges []graphPropEdge
				for _, pe := range internalEdges {
					if relayCycleEdgeSet[pe.edge.ID] {
						relayEdges = append(relayEdges, pe)
					}
				}
				emitWriteCycleChecks(mapKeysSorted(relayCycleNodeSet), relayEdges, true)
			}

			// Independently validate any embedded 2-node mutual-write pairs {u, v} (e.g., A->B + B->A LOCAL_ONLY)
			// whose edges were not already validated as part of a multi-hop relay cycle above.
			for i := 0; i < len(comp); i++ {
				for j := i + 1; j < len(comp); j++ {
					u, v := comp[i], comp[j]
					var hasUV, hasVU bool
					var pairEdges []graphPropEdge
					allInRelayCycle := true
					for _, pe := range internalEdges {
						if (pe.from == u && pe.to == v) || (pe.from == v && pe.to == u) {
							if pe.from == u && pe.to == v {
								hasUV = true
							}
							if pe.from == v && pe.to == u {
								hasVU = true
							}
							pairEdges = append(pairEdges, pe)
							if !relayCycleEdgeSet[pe.edge.ID] {
								allInRelayCycle = false
							}
						}
					}
					if hasUV && hasVU && !allInRelayCycle {
						emitWriteCycleChecks([]string{u, v}, pairEdges, false)
					}
				}
			}
		}

		// Diamond merge detection (on unidirectional DAG edges): find pairs (src, dst) connected by >= 2 distinct simple paths
		detectDiamondsForTable(tk, adj, func(d DiamondSummary) {
			rep.Diamonds = append(rep.Diamonds, d)
			diamondNodesSet[d.TargetNodeID] = true
			if d.DivergentProjection {
				addWarn(GraphDiagnostic{
					Code:    "DIAMOND_DIVERGENT_PROJECTION",
					Message: fmt.Sprintf("菱形汇聚预警：表 %q 从 %q 经多条路径汇聚至 %q，但各路径列裁剪/过滤/脱敏规则不一致，可能导致先到者覆盖或丢列", tk, d.SourceNodeID, d.TargetNodeID),
					NodeIDs: []string{d.SourceNodeID, d.TargetNodeID},
					EdgeIDs: d.EdgeIDs,
					Table:   tk,
					FixHint: "请统一菱形两条路径的列投影和过滤规则，或确保目标表采用 FIELD_MERGE。",
				})
			}
		})
	}

	// Cross-table rename cycle check on (node, table) graph (e.g., A.t1 -> B.t2 -> A.t1)
	detectCrossTableCycles(ntNodes, ntAdj, addErr)

	// 3. Build Subgraph Summaries (WCC)
	rep.Subgraphs = make([]SubgraphSummary, 0)
	usedSubgraphIDs := make(map[string]int)
	comps := computeWCC(graph.Nodes, validEdges)
	for i, compNodes := range comps {
		compSet := make(map[string]bool, len(compNodes))
		for _, nid := range compNodes {
			compSet[nid] = true
		}
		compEdges := make([]string, 0)
		hasBidi := false
		hasCycle := false
		hasDiamond := false
		hasFanIn := false
		for _, nid := range compNodes {
			if cycleNodesSet[nid] {
				hasCycle = true
			}
			if diamondNodesSet[nid] {
				hasDiamond = true
			}
			if fanInNodesSet[nid] {
				hasFanIn = true
			}
		}
		for _, e := range validEdges {
			if compSet[e.SourceNodeID] && compSet[e.TargetNodeID] {
				compEdges = append(compEdges, e.ID)
				if e.Bidirectional {
					hasBidi = true
				}
			}
		}
		// Derive group display name if nodes share a SubgraphGroup
		grpID := fmt.Sprintf("subgraph-%d", i+1)
		grpName := fmt.Sprintf("子拓扑 #%d", i+1)
		groupCounts := make(map[string]int)
		for _, nid := range compNodes {
			if n := graph.Nodes[nid]; n != nil && n.GroupID != "" {
				groupCounts[n.GroupID]++
			}
		}
		bestCount := 0
		gKeys := make([]string, 0, len(groupCounts))
		for gid := range groupCounts {
			gKeys = append(gKeys, gid)
		}
		sort.Strings(gKeys)
		for _, gid := range gKeys {
			cnt := groupCounts[gid]
			if cnt > bestCount {
				bestCount = cnt
				grpID = gid
				if gobj := graph.Groups[gid]; gobj != nil && gobj.Name != "" {
					grpName = gobj.Name
				} else {
					grpName = gid
				}
			}
		}
		usedSubgraphIDs[grpID]++
		if usedSubgraphIDs[grpID] > 1 {
			grpID = fmt.Sprintf("%s-%d", grpID, usedSubgraphIDs[grpID])
		}
		shape := "dag"
		if len(compNodes) == 1 {
			shape = "isolated"
		} else if len(compNodes) == 2 && len(compEdges) == 1 && hasBidi {
			shape = "bidirectional_pair"
		} else if hasCycle && len(compNodes) >= 3 {
			shape = "mesh_cycle"
		} else if !hasDiamond && !hasFanIn && len(compEdges) == len(compNodes)-1 {
			shape = "tree"
		}
		rep.Subgraphs = append(rep.Subgraphs, SubgraphSummary{
			ID:            grpID,
			Name:          grpName,
			NodeIDs:       compNodes,
			EdgeIDs:       compEdges,
			HasCycle:      hasCycle,
			HasDiamond:    hasDiamond,
			HasFanIn:      hasFanIn,
			TopologyShape: shape,
		})
	}

	return rep
}

func detectDiamondsForTable(
	table string,
	adj map[string][]graphPropEdge,
	emit func(DiamondSummary),
) {
	// Only inspect non-bidirectional directed relay paths to find diamond merges (src -> ... -> dst via >= 2 distinct first hops).
	nodes := make([]string, 0, len(adj))
	for u := range adj {
		nodes = append(nodes, u)
	}
	sort.Strings(nodes)
	seenPairs := make(map[string]bool)

	for _, src := range nodes {
		out := adj[src]
		if len(out) < 2 {
			continue
		}
		// Collect reachable targets per outgoing branch from src
		type branchReach struct {
			firstEdgeID string
			edgeIDs     []string
			projSig     string
			hasUnidir   bool
		}
		// map[dst] -> list of branch signatures reaching dst via different first edges
		reachedByDst := make(map[string][]branchReach)
		for _, first := range out {
			// BFS along directed edges, keying visited by (node, incomingEdgeID) so an edge rejected by
			// RelayFromEdges on one intermediate path does not block an allowed RelayFromEdges path through the same node.
			type visitKey struct {
				node   string
				inEdge string
			}
			visited := map[visitKey]bool{{node: first.to, inEdge: first.edge.ID}: true}
			type qItem struct {
				node      string
				nodes     []string
				edgeIDs   []string
				sigs      []string
				hasUnidir bool
			}
			initSigs := []string(nil)
			if first.projSig != "" {
				initSigs = []string{first.projSig}
			}
			queue := []qItem{{node: first.to, nodes: []string{src, first.to}, edgeIDs: []string{first.edge.ID}, sigs: initSigs, hasUnidir: !first.edge.Bidirectional}}
			for len(queue) > 0 {
				cur := queue[0]
				queue = queue[1:]
				reachedByDst[cur.node] = append(reachedByDst[cur.node], branchReach{
					firstEdgeID: first.edge.ID,
					edgeIDs:     cur.edgeIDs,
					projSig:     strings.Join(cur.sigs, ">>"),
					hasUnidir:   cur.hasUnidir,
				})
				if len(cur.edgeIDs) >= 6 { // Bound depth for performance
					continue
				}
				lastEdgeID := cur.edgeIDs[len(cur.edgeIDs)-1]
				for _, nxt := range adj[cur.node] {
					if nxt.edge.RelayPolicy == topology.RelayLocalOnly {
						continue
					}
					if nxt.edge.RelayPolicy == topology.RelayFromEdges {
						allowed := false
						for _, rid := range nxt.edge.RelayFromEdgeIDs {
							if rid == lastEdgeID {
								allowed = true
								break
							}
						}
						if !allowed {
							continue
						}
					}
					vk := visitKey{node: nxt.to, inEdge: nxt.edge.ID}
					if visited[vk] {
						continue
					}
					usedNode := false
					for _, nid := range cur.nodes {
						if nid == nxt.to {
							usedNode = true
							break
						}
					}
					if usedNode {
						continue
					}
					usedEdge := false
					for _, eid := range cur.edgeIDs {
						if eid == nxt.edge.ID {
							usedEdge = true
							break
						}
					}
					if usedEdge {
						continue
					}
					visited[vk] = true
					nodes := append(append([]string(nil), cur.nodes...), nxt.to)
					eids := append(append([]string(nil), cur.edgeIDs...), nxt.edge.ID)
					sigs := append([]string(nil), cur.sigs...)
					// Collapse consecutive identical idempotent projection signatures (e.g. same rule template
					// on A->B and B->D in an asymmetric-hop diamond A->D vs A->B->D).
					if nxt.projSig != "" && (len(sigs) == 0 || sigs[len(sigs)-1] != nxt.projSig || nxt.rule.IsMutatingOrLossy()) {
						sigs = append(sigs, nxt.projSig)
					}
					queue = append(queue, qItem{node: nxt.to, nodes: nodes, edgeIDs: eids, sigs: sigs, hasUnidir: cur.hasUnidir || !nxt.edge.Bidirectional})
				}
			}
		}
		dsts := make([]string, 0, len(reachedByDst))
		for d := range reachedByDst {
			dsts = append(dsts, d)
		}
		sort.Strings(dsts)
		for _, dst := range dsts {
			branches := reachedByDst[dst]
			if len(branches) < 2 {
				continue
			}
			firstEdges := make(map[string]bool, len(branches))
			for _, br := range branches {
				firstEdges[br.firstEdgeID] = true
			}
			if len(firstEdges) < 2 {
				continue
			}
			pairKey := src + "->" + dst
			if seenPairs[pairKey] {
				continue
			}
			seenPairs[pairKey] = true
			edgeSet := make(map[string]bool)
			sigSet := make(map[string]bool)
			anyUnidir := false
			for _, br := range branches {
				sigSet[br.projSig] = true
				if br.hasUnidir {
					anyUnidir = true
				}
				for _, eid := range br.edgeIDs {
					edgeSet[eid] = true
				}
			}
			// Ignore pure lossless all-bidirectional cycles (already handled by SCC cycle checks);
			// report diamonds whenever at least one path traverses a directed edge OR paths diverge in projection.
			if !anyUnidir && len(sigSet) <= 1 {
				continue
			}
			emit(DiamondSummary{
				Table:               table,
				SourceNodeID:        src,
				TargetNodeID:        dst,
				EdgeIDs:             mapKeysSorted(edgeSet),
				DivergentProjection: len(sigSet) > 1,
			})
		}
	}
}

// wildcardIntersectionWitness returns a concrete witness table name matching both glob patterns p1 and p2
// (such as "biz_*" and "*_orders" -> "biz__orders") if they can overlap on a safe SQL table identifier.
func wildcardIntersectionWitness(p1, p2 string) string {
	candidates := []string{
		strings.ReplaceAll(strings.ReplaceAll(p1, "*", "x"), "?", "x"),
		strings.ReplaceAll(strings.ReplaceAll(p2, "*", "x"), "?", "x"),
	}
	pre1 := p1
	suf1 := ""
	if idx := strings.IndexByte(p1, '*'); idx >= 0 {
		pre1 = p1[:idx]
		suf1 = p1[idx+1:]
	}
	pre2 := p2
	suf2 := ""
	if idx := strings.IndexByte(p2, '*'); idx >= 0 {
		pre2 = p2[:idx]
		suf2 = p2[idx+1:]
	}
	if !strings.ContainsAny(pre1+suf1+pre2+suf2, "*?[") {
		if strings.HasPrefix(pre1, pre2) {
			candidates = append(candidates, pre1+suf2, pre1+"_"+suf2)
		} else if strings.HasPrefix(pre2, pre1) {
			candidates = append(candidates, pre2+suf1, pre2+"_"+suf1)
		}
		if strings.HasSuffix(suf1, suf2) {
			candidates = append(candidates, pre2+suf1, pre1+suf1)
		} else if strings.HasSuffix(suf2, suf1) {
			candidates = append(candidates, pre1+suf2, pre2+suf2)
		}
		candidates = append(candidates, pre1+pre2+suf1+suf2, pre1+"_"+suf2, pre2+"_"+suf1)
	}
	for _, cand := range candidates {
		if cand == "" || isReservedSystemTable(cand) || !graphSafeIdentRe.MatchString(cand) {
			continue
		}
		m1, err1 := path.Match(p1, cand)
		m2, err2 := path.Match(p2, cand)
		if err1 == nil && err2 == nil && m1 && m2 {
			return cand
		}
	}
	// Fallback: bounded product-automaton BFS for multi-'*', '?', and '[...]' glob intersections.
	return globProductWitness(p1, p2)
}

type globTokKind uint8

const (
	globStar globTokKind = iota
	globQMark
	globChar
	globClass
)

type globTok struct {
	kind  globTokKind
	ch    byte
	class string
}

func compileGlobTokens(pat string) ([]globTok, bool) {
	var toks []globTok
	for i := 0; i < len(pat); i++ {
		switch pat[i] {
		case '*':
			if len(toks) == 0 || toks[len(toks)-1].kind != globStar {
				toks = append(toks, globTok{kind: globStar})
			}
		case '?':
			toks = append(toks, globTok{kind: globQMark})
		case '[':
			end := i + 1
			if end < len(pat) && pat[end] == '^' {
				end++
			}
			if end < len(pat) && pat[end] == ']' {
				end++
			}
			for end < len(pat) && pat[end] != ']' {
				if pat[end] == '\\' && end+1 < len(pat) {
					end += 2
					continue
				}
				end++
			}
			if end >= len(pat) {
				return nil, false
			}
			toks = append(toks, globTok{kind: globClass, class: pat[i : end+1]})
			i = end
		case '\\':
			if i+1 >= len(pat) {
				return nil, false
			}
			i++
			toks = append(toks, globTok{kind: globChar, ch: pat[i]})
		default:
			toks = append(toks, globTok{kind: globChar, ch: pat[i]})
		}
	}
	return toks, true
}

func globTokMatchesByte(tok globTok, c byte) bool {
	switch tok.kind {
	case globStar, globQMark:
		return true
	case globChar:
		return tok.ch == c
	case globClass:
		ok, err := path.Match(tok.class, string(c))
		return err == nil && ok
	default:
		return false
	}
}

func globProductWitness(p1, p2 string) string {
	t1, ok1 := compileGlobTokens(p1)
	t2, ok2 := compileGlobTokens(p2)
	if !ok1 || !ok2 {
		return ""
	}
	// Build compact safe SQL-identifier alphabet containing a/0/_ plus all literal/range bytes from p1 & p2.
	alphaSeen := [128]bool{}
	alphabet := make([]byte, 0, 32)
	addAlpha := func(c byte) {
		if c < 128 && !alphaSeen[c] && ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			alphaSeen[c] = true
			alphabet = append(alphabet, c)
		}
	}
	for _, c := range []byte{'a', '0', '_', 'x', 'Z', '9'} {
		addAlpha(c)
	}
	for _, pat := range []string{p1, p2} {
		for i := 0; i < len(pat); i++ {
			addAlpha(pat[i])
		}
	}

	type st struct {
		i, j uint16
	}
	type node struct {
		s   st
		out string
	}
	// Advance across zero-width '*' tokens lazily in transitions.
	visited := make(map[st]bool, 128)
	queue := []node{{s: st{0, 0}, out: ""}}
	visited[st{0, 0}] = true
	const maxStates = 2048
	const maxLen = 48

	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		i, j := int(cur.s.i), int(cur.s.j)
		// Check acceptance (consuming trailing '*' tokens)
		ai, aj := i, j
		for ai < len(t1) && t1[ai].kind == globStar {
			ai++
		}
		for aj < len(t2) && t2[aj].kind == globStar {
			aj++
		}
		if ai == len(t1) && aj == len(t2) && cur.out != "" && !isReservedSystemTable(cur.out) && graphSafeIdentRe.MatchString(cur.out) {
			if m1, e1 := path.Match(p1, cur.out); e1 == nil && m1 {
				if m2, e2 := path.Match(p2, cur.out); e2 == nil && m2 {
					return cur.out
				}
			}
		}
		// Zero-length skip of '*' tokens
		if i < len(t1) && t1[i].kind == globStar {
			ns := st{uint16(i + 1), uint16(j)}
			if !visited[ns] && len(visited) < maxStates {
				visited[ns] = true
				queue = append(queue, node{s: ns, out: cur.out})
			}
		}
		if j < len(t2) && t2[j].kind == globStar {
			ns := st{uint16(i), uint16(j + 1)}
			if !visited[ns] && len(visited) < maxStates {
				visited[ns] = true
				queue = append(queue, node{s: ns, out: cur.out})
			}
		}
		if i >= len(t1) || j >= len(t2) || len(cur.out) >= maxLen {
			continue
		}
		for _, c := range alphabet {
			if len(cur.out) == 0 && c >= '0' && c <= '9' {
				continue // SQL ident must start with letter or '_'
			}
			if !globTokMatchesByte(t1[i], c) || !globTokMatchesByte(t2[j], c) {
				continue
			}
			ni := i + 1
			if t1[i].kind == globStar {
				ni = i
			}
			nj := j + 1
			if t2[j].kind == globStar {
				nj = j
			}
			ns := st{uint16(ni), uint16(nj)}
			if !visited[ns] && len(visited) < maxStates {
				visited[ns] = true
				queue = append(queue, node{s: ns, out: cur.out + string(c)})
			}
		}
	}
	return ""
}

func detectCrossTableCycles[S comparable](
	nodes map[S]bool,
	adj map[S][]struct {
		to   S
		edge *topology.SyncEdge
		rule *EdgeTableRule
	},
	addErr func(GraphDiagnostic),
) {
	// Only flag cross-table cycles where at least one edge inside an SCC has TargetTable != SourceTable.
	index := 0
	indices := make(map[S]int)
	lowlink := make(map[S]int)
	onStack := make(map[S]bool)
	var stack []S

	var strongConnect func(v S)
	strongConnect = func(v S) {
		indices[v] = index
		lowlink[v] = index
		index++
		stack = append(stack, v)
		onStack[v] = true
		for _, e := range adj[v] {
			w := e.to
			if _, seen := indices[w]; !seen {
				strongConnect(w)
				if lowlink[w] < lowlink[v] {
					lowlink[v] = lowlink[w]
				}
			} else if onStack[w] {
				if indices[w] < lowlink[v] {
					lowlink[v] = indices[w]
				}
			}
		}
		if lowlink[v] == indices[v] {
			var comp []S
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			if len(comp) >= 2 {
				compSet := make(map[S]bool, len(comp))
				for _, s := range comp {
					compSet[s] = true
				}
				hasRename := false
				edgeSet := make(map[string]bool)
				for _, s := range comp {
					for _, e := range adj[s] {
						if compSet[e.to] {
							edgeSet[e.edge.ID] = true
							if e.rule.TargetTable != "" && e.rule.TargetTable != e.rule.SourceTable {
								hasRename = true
							}
						}
					}
				}
				if hasRename {
					eids := mapKeysSorted(edgeSet)
					addErr(GraphDiagnostic{
						Code:    "CROSS_TABLE_RENAME_CYCLE",
						Message: fmt.Sprintf("检测到跨表重命名成环（涉及连线 %v），表名循环映射会导致数据无限重放风暴", eids),
						EdgeIDs: eids,
						FixHint: "请断开环路中的表重命名边，或消除循环表名映射。",
					})
				}
			}
		}
	}
	orderedNodes := make([]S, 0, len(nodes))
	for n := range nodes {
		orderedNodes = append(orderedNodes, n)
	}
	sort.Slice(orderedNodes, func(i, j int) bool {
		return fmt.Sprint(orderedNodes[i]) < fmt.Sprint(orderedNodes[j])
	})
	for _, n := range orderedNodes {
		if _, seen := indices[n]; !seen {
			strongConnect(n)
		}
	}
}

func tarjanSCCStrings(nodes []string, neighbors func(string) []string) [][]string {
	index := 0
	indices := make(map[string]int, len(nodes))
	lowlink := make(map[string]int, len(nodes))
	onStack := make(map[string]bool, len(nodes))
	var stack []string
	var sccs [][]string

	var strongConnect func(v string)
	strongConnect = func(v string) {
		indices[v] = index
		lowlink[v] = index
		index++
		stack = append(stack, v)
		onStack[v] = true
		for _, w := range neighbors(v) {
			if _, seen := indices[w]; !seen {
				strongConnect(w)
				if lowlink[w] < lowlink[v] {
					lowlink[v] = lowlink[w]
				}
			} else if onStack[w] {
				if indices[w] < lowlink[v] {
					lowlink[v] = indices[w]
				}
			}
		}
		if lowlink[v] == indices[v] {
			var comp []string
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			sort.Strings(comp)
			sccs = append(sccs, comp)
		}
	}
	for _, n := range nodes {
		if _, seen := indices[n]; !seen {
			strongConnect(n)
		}
	}
	sort.Slice(sccs, func(i, j int) bool {
		if len(sccs[i]) != len(sccs[j]) {
			return len(sccs[i]) > len(sccs[j])
		}
		return sccs[i][0] < sccs[j][0]
	})
	return sccs
}

func computeWCC(nodes map[string]*topology.GraphNode, edges []*topology.SyncEdge) [][]string {
	nodeIDs := make([]string, 0, len(nodes))
	for id := range nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	adj := make(map[string][]string, len(nodeIDs))
	for _, e := range edges {
		adj[e.SourceNodeID] = append(adj[e.SourceNodeID], e.TargetNodeID)
		adj[e.TargetNodeID] = append(adj[e.TargetNodeID], e.SourceNodeID)
	}
	visited := make(map[string]bool, len(nodeIDs))
	var comps [][]string
	for _, start := range nodeIDs {
		if visited[start] {
			continue
		}
		var comp []string
		q := []string{start}
		visited[start] = true
		for len(q) > 0 {
			cur := q[0]
			q = q[1:]
			comp = append(comp, cur)
			for _, nxt := range adj[cur] {
				if !visited[nxt] {
					visited[nxt] = true
					q = append(q, nxt)
				}
			}
		}
		sort.Strings(comp)
		comps = append(comps, comp)
	}
	sort.Slice(comps, func(i, j int) bool {
		if len(comps[i]) != len(comps[j]) {
			return len(comps[i]) > len(comps[j])
		}
		return comps[i][0] < comps[j][0]
	})
	return comps
}

func mapKeysSorted(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
