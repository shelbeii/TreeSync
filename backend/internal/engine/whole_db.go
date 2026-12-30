package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const (
	ddlActionCreateTable   = "CREATE_TABLE"
	ddlActionAddColumns    = "ADD_COLUMNS"
	ddlActionModifyColumns = "MODIFY_COLUMNS"
)

// ActiveRules returns all currently expanded concrete enabled SyncRules sorted in FK topological order (parents first).
func (e *NodeEngine) ActiveRules(ctx context.Context) []*rules.SyncRule {
	e.cfgMu.RLock()
	list := make([]*rules.SyncRule, 0, len(e.ruleByTable))
	names := make([]string, 0, len(e.ruleByTable))
	byName := make(map[string]*rules.SyncRule, len(e.ruleByTable))
	for tbl, r := range e.ruleByTable {
		if r != nil && r.Enabled {
			byName[tbl] = r.DeepCopy()
			names = append(names, tbl)
		}
	}
	e.cfgMu.RUnlock()

	deps := e.GetFKDepsCached(ctx)
	ordered, _ := storage.SortTablesByFKDeps(names, deps)
	for _, tbl := range ordered {
		if r, ok := byName[tbl]; ok {
			list = append(list, r)
		}
	}
	return list
}

// ActiveSyncedTables returns all active concrete synced table names sorted in FK topological order (parents first).
func (e *NodeEngine) ActiveSyncedTables(ctx context.Context) []string {
	active := e.ActiveRules(ctx)
	out := make([]string, 0, len(active))
	for _, r := range active {
		out = append(out, r.TableName)
	}
	return out
}

// SkippedNoPKTables returns tables matched by wildcard rules that were safely skipped because they lack a PRIMARY KEY.
func (e *NodeEngine) SkippedNoPKTables() []string {
	e.schemaMu.RLock()
	defer e.schemaMu.RUnlock()
	cp := make([]string, len(e.skippedNoPK))
	copy(cp, e.skippedNoPK)
	return cp
}

// AutoIncWarningTables returns bidirectional synced tables whose PRIMARY KEY uses AUTO_INCREMENT/SERIAL.
func (e *NodeEngine) AutoIncWarningTables() []string {
	e.schemaMu.RLock()
	defer e.schemaMu.RUnlock()
	cp := make([]string, len(e.autoIncWarnTables))
	copy(cp, e.autoIncWarnTables)
	return cp
}

// HasPendingCaptureTables reports (lock-free, O(1)) whether any enabled rule table was absent
// from the local DB at last Configure() time and is waiting for automatic trigger installation.
func (e *NodeEngine) HasPendingCaptureTables() bool {
	healer, ok := e.capture.(cdc.PendingTriggerHealer)
	return ok && healer.HasPendingTables()
}

// HealPendingCaptureTables immediately checks whether any deferred rule tables have since been
// created in the local DB and auto-installs their CDC triggers.
func (e *NodeEngine) HealPendingCaptureTables(ctx context.Context) ([]string, error) {
	return e.HealPendingCaptureTablesIfDue(ctx, 0)
}

// HealPendingCaptureTablesIfDue is a throttled variant of HealPendingCaptureTables suitable for
// periodic sync cycles: zero DB calls when all tables already have triggers, and at most one
// ListTables() probe per minInterval while any rule table is still absent.
func (e *NodeEngine) HealPendingCaptureTablesIfDue(ctx context.Context, minInterval time.Duration) ([]string, error) {
	healer, ok := e.capture.(cdc.PendingTriggerHealer)
	if !ok || !healer.HasPendingTables() {
		return nil, nil
	}
	nowNano := time.Now().UnixNano()
	if minInterval > 0 {
		prev := e.lastPendingHealNano.Load()
		if prev > 0 && time.Duration(nowNano-prev) < minInterval {
			return nil, nil
		}
	}

	e.schemaDiscoverMu.Lock()
	defer e.schemaDiscoverMu.Unlock()

	if !healer.HasPendingTables() {
		return nil, nil
	}
	if minInterval > 0 {
		nowNano = time.Now().UnixNano()
		prev := e.lastPendingHealNano.Load()
		if prev > 0 && time.Duration(nowNano-prev) < minInterval {
			return nil, nil
		}
	}
	e.lastPendingHealNano.Store(nowNano)

	e.captureMu.Lock()
	healed, err := healer.EnsurePendingTables(ctx, e.db)
	e.captureMu.Unlock()
	if len(healed) > 0 {
		e.InvalidateSchemaCache()
		log.Printf("[TreeSync CDC] node=%s auto-installed capture triggers for newly appeared table(s): %s",
			e.nodeID, strings.Join(healed, ", "))
	}
	return healed, err
}

// HasSchemaWatchRules reports whether any configured rule requests runtime AutoDiscover or SyncDDL.
func (e *NodeEngine) HasSchemaWatchRules() bool {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	for _, r := range e.wildcardRules {
		if r.Enabled && (r.AutoDiscover || r.SyncDDL) {
			return true
		}
	}
	for _, r := range e.ruleByTable {
		if r.Enabled && (r.AutoDiscover || r.SyncDDL) {
			return true
		}
	}
	return false
}

// NeedsLocalSchemaWatch reports whether the periodic schema-watch loop should run on this node.
// In addition to AutoDiscover/SyncDDL rules, trigger_outbox nodes with any enabled sync rule run
// periodic local trigger/schema healing so manual DDL (ADD/DROP/MODIFY/RENAME COLUMN or DROP+CREATE TABLE)
// automatically rebuilds triggers even when SyncDDL is disabled.
func (e *NodeEngine) NeedsLocalSchemaWatch() bool {
	if e.HasSchemaWatchRules() {
		return true
	}
	if e.capture == nil || e.capture.Mode() != topology.CaptureTriggerOutbox {
		return false
	}
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	for _, r := range e.ruleByTable {
		if r != nil && r.Enabled {
			return true
		}
	}
	for _, wr := range e.wildcardRules {
		if wr != nil && wr.Enabled {
			return true
		}
	}
	return false
}

// MatchRuleTemplate finds the concrete rule for tableName or, if not yet expanded locally (e.g., incoming CREATE_TABLE DDL),
// returns a matching enabled wildcard template rule.
func (e *NodeEngine) MatchRuleTemplate(tableName string) (*rules.SyncRule, bool) {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	if r, ok := e.ruleByTable[tableName]; ok && r.Enabled {
		return r.DeepCopy(), true
	}
	for _, wr := range e.wildcardRules {
		if wr.MatchesTable(tableName) {
			return wr.DeepCopy(), true
		}
	}
	return nil, false
}

// GetFKDepsCached returns the local database foreign-key dependency graph (childTable -> []parentTables),
// cached for schemaCacheTTL and protected by singleflight against 30s-expiry stampedes across apply shards.
func (e *NodeEngine) GetFKDepsCached(ctx context.Context) map[string][]string {
	e.fkCacheMu.RLock()
	if e.fkDepsCache != nil && time.Since(e.fkDepsFetched) < schemaCacheTTL {
		deps := e.fkDepsCache
		e.fkCacheMu.RUnlock()
		return deps
	}
	e.fkCacheMu.RUnlock()

	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return nil
	}
	v, err, _ := e.fkCacheSF.Do("fk_deps", func() (any, error) {
		qCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		deps, dErr := intro.GetForeignKeyDeps(qCtx)
		if dErr != nil {
			return nil, dErr
		}
		e.fkCacheMu.Lock()
		e.fkDepsCache = deps
		e.fkDepsFetched = time.Now()
		e.fkCacheMu.Unlock()
		return deps, nil
	})
	if err != nil || v == nil {
		return nil
	}
	return v.(map[string][]string)
}

// expandRulesForLocalDB resolves explicit + wildcard rules against local business tables,
// auto-detecting single/composite PKs and skipping tables with no PK.
func (e *NodeEngine) expandRulesForLocalDB(ctx context.Context, declaredRules []*rules.SyncRule) (concreteMap map[string]*rules.SyncRule, concreteList []*rules.SyncRule, wildcards []*rules.SyncRule, skippedNoPK []string, autoIncWarn []string) {
	concreteMap, wildcards, skippedNoPK = e.resolveLocalRuleMap(ctx, declaredRules, nil)
	intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter)

	// 3. Sort expanded rules in FK topological order & collect auto-increment warnings.
	names := make([]string, 0, len(concreteMap))
	for tbl := range concreteMap {
		names = append(names, tbl)
	}
	var deps map[string][]string
	if hasIntro {
		deps, _ = intro.GetForeignKeyDeps(ctx)
	}
	ordered, _ := storage.SortTablesByFKDeps(names, deps)
	concreteList = make([]*rules.SyncRule, 0, len(ordered))
	for _, tbl := range ordered {
		r := concreteMap[tbl]
		concreteList = append(concreteList, r)
		if hasIntro && r.Enabled && r.Direction == rules.DirectionBidirectional {
			if sch, err := intro.GetTableSchema(ctx, tbl); err == nil && sch != nil && sch.HasAutoIncPK {
				autoIncWarn = append(autoIncWarn, tbl)
			}
		}
	}
	return concreteMap, concreteList, wildcards, skippedNoPK, autoIncWarn
}

// resolveLocalRuleMap applies explicit-rule precedence and expands enabled wildcards.
// When supplied, catalog is the table list already read by a caller comparing two configurations.
func (e *NodeEngine) resolveLocalRuleMap(ctx context.Context, declaredRules []*rules.SyncRule, catalog []string) (map[string]*rules.SyncRule, []*rules.SyncRule, []string) {
	concrete := make(map[string]*rules.SyncRule)
	var wildcards []*rules.SyncRule
	var skippedNoPK []string
	intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter)
	for _, raw := range declaredRules {
		if raw == nil {
			continue
		}
		cp := raw.DeepCopy()
		cp.Normalize()
		if cp.IsWildcard() {
			wildcards = append(wildcards, cp)
			continue
		}
		if raw.PrimaryKey == "" && hasIntro {
			if pks, err := intro.GetTablePrimaryKeys(ctx, cp.TableName); err == nil && len(pks) > 0 {
				cp.PrimaryKey = strings.Join(pks, ",")
			}
		}
		concrete[cp.TableName] = cp
	}
	if len(wildcards) == 0 {
		return concrete, wildcards, nil
	}
	if catalog == nil {
		var err error
		catalog, err = e.db.ListTables(ctx)
		if err != nil {
			return concrete, wildcards, nil
		}
		sort.Strings(catalog)
	}
	// Sort wildcards by descending specificity ("biz_*" before "*") so broad wildcards never shadow specific ones!
	sort.SliceStable(wildcards, func(i, j int) bool {
		si, sj := rules.WildcardSpecificity(wildcards[i].TableName), rules.WildcardSpecificity(wildcards[j].TableName)
		if si != sj {
			return si > sj
		}
		return wildcards[i].TableName < wildcards[j].TableName
	})
	for _, table := range catalog {
		if _, exists := concrete[table]; exists {
			continue
		}
		var expanded *rules.SyncRule
		for _, wildcard := range wildcards {
			if !wildcard.MatchesTable(table) {
				continue
			}
			if expanded == nil {
				primaryKey := strings.TrimSpace(wildcard.PrimaryKey)
				if primaryKey == "" && hasIntro {
					pks, err := intro.GetTablePrimaryKeys(ctx, table)
					if err == nil {
						primaryKey = strings.Join(pks, ",")
					}
				}
				if primaryKey == "" {
					skippedNoPK = append(skippedNoPK, table)
					break
				}
				expanded = wildcard.DeepCopy()
				expanded.ID = fmt.Sprintf("%s:%s", wildcard.ID, table)
				expanded.DeclaredRuleID = wildcard.ID
				expanded.TableName = table
				expanded.PrimaryKey = primaryKey
				expanded.ExcludeTables = nil
				expanded.Normalize()
			} else if strings.HasPrefix(wildcard.ID, "union:") {
				// In Graph mode, merge broadest capture capabilities across overlapping union wildcards!
				if wildcard.ConflictStrategy == rules.ConflictFieldMerge {
					expanded.ConflictStrategy = rules.ConflictFieldMerge
				}
				if wildcard.SyncDDL {
					expanded.SyncDDL = true
				}
				if wildcard.AutoDiscover {
					expanded.AutoDiscover = true
				}
				if wildcard.Direction == rules.DirectionBidirectional {
					expanded.Direction = rules.DirectionBidirectional
				}
			} else {
				break
			}
		}
		if expanded != nil {
			concrete[table] = expanded
		}
	}
	return concrete, wildcards, skippedNoPK
}

// mergeUnionWildcardCapabilities widens an expanded concrete rule with all matching Graph-mode
// `union:` wildcards so overlapping wildcards (e.g. `union:biz_*` + `union:*`) never drop FIELD_MERGE,
// SyncDDL, AutoDiscover, or Bidirectional capabilities at runtime discovery or post-DDL expansion.
func mergeUnionWildcardCapabilities(expanded, wildcard *rules.SyncRule) {
	if expanded == nil || wildcard == nil || !strings.HasPrefix(wildcard.ID, "union:") {
		return
	}
	if wildcard.ConflictStrategy == rules.ConflictFieldMerge {
		expanded.ConflictStrategy = rules.ConflictFieldMerge
	}
	if wildcard.SyncDDL {
		expanded.SyncDDL = true
	}
	if wildcard.AutoDiscover {
		expanded.AutoDiscover = true
	}
	if wildcard.Direction == rules.DirectionBidirectional {
		expanded.Direction = rules.DirectionBidirectional
	}
}
func (e *NodeEngine) seedKnownSchemas(ctx context.Context, concreteRules []*rules.SyncRule) {
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return
	}
	e.schemaMu.Lock()
	defer e.schemaMu.Unlock()
	if e.knownSchemas == nil {
		e.knownSchemas = make(map[string]*storage.TableSchema)
	}
	for _, r := range concreteRules {
		if r == nil || !r.Enabled {
			continue
		}
		if _, already := e.knownSchemas[r.TableName]; already {
			continue
		}
		if sch, err := intro.GetTableSchema(ctx, r.TableName); err == nil && sch != nil {
			e.knownSchemas[r.TableName] = sch
		}
	}
}

// BootstrapVersionMismatchError indicates that the caller's selected rule/config version no longer matches
// the active ClusterConfig version on the source node.
type BootstrapVersionMismatchError struct {
	ExpectedVersion int64
	ActiveVersion   int64
}

func (e *BootstrapVersionMismatchError) Error() string {
	return fmt.Sprintf("config version changed since preview/selection (expected v%d, active v%d); please refresh and confirm scope again", e.ExpectedVersion, e.ActiveVersion)
}

// BootstrapScope holds the resolved, FK-ordered set of tables and schemas for a whole-DB or rule-scoped initialization.
type BootstrapScope struct {
	ConfigVersion int64
	RuleID        string
	RuleName      string
	TablePattern  string
	Tables        []string
	Schemas       map[string]*storage.TableSchema
	FKHasCycle    bool
	SkippedNoPK   []string
}

// ResolveBootstrapScope resolves the exact FK-ordered tables to initialize, optionally restricted to
// a single ruleID (exact or wildcard rule), verified against expectedConfigVersion, and/or narrowed to explicitTables.
func (e *NodeEngine) ResolveBootstrapScope(ctx context.Context, ruleID string, expectedConfigVersion int64, explicitTables []string) (*BootstrapScope, error) {
	cfg := e.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		return nil, fmt.Errorf("missing cluster config")
	}
	if expectedConfigVersion > 0 && cfg.Version != expectedConfigVersion {
		return nil, &BootstrapVersionMismatchError{
			ExpectedVersion: expectedConfigVersion,
			ActiveVersion:   cfg.Version,
		}
	}

	schemas, fkDeps, err := e.ListLocalSchemas(ctx)
	if err != nil {
		return nil, err
	}
	schemaByName := make(map[string]*storage.TableSchema, len(schemas))
	for _, s := range schemas {
		schemaByName[s.TableName] = s
	}

	scope := &BootstrapScope{
		ConfigVersion: cfg.Version,
		RuleID:        strings.TrimSpace(ruleID),
		Schemas:       make(map[string]*storage.TableSchema),
		SkippedNoPK:   e.SkippedNoPKTables(),
	}

	activeRules := e.ActiveRules(ctx)
	allowedSet := make(map[string]bool, len(activeRules))

	if scope.RuleID != "" {
		if cfg.IsGraphMode() {
			var matchedEdgeRule *rules.EdgeTableRule
			for _, tpl := range cfg.RuleTemplates {
				if tpl == nil {
					continue
				}
				for _, er := range tpl.TableRules {
					if er != nil && er.ID == scope.RuleID {
						matchedEdgeRule = er
						break
					}
				}
				if matchedEdgeRule != nil {
					break
				}
			}
			if matchedEdgeRule == nil {
				bKeys := make([]string, 0, len(cfg.EdgeBindings))
				for eid := range cfg.EdgeBindings {
					bKeys = append(bKeys, eid)
				}
				sort.Strings(bKeys)
				for _, eid := range bKeys {
					b := cfg.EdgeBindings[eid]
					if b == nil {
						continue
					}
					for _, er := range b.TableRules {
						if er != nil && er.ID == scope.RuleID {
							matchedEdgeRule = er
							break
						}
					}
					if matchedEdgeRule != nil {
						break
					}
				}
			}
			if matchedEdgeRule == nil {
				return nil, fmt.Errorf("rule %q not found in active graph config v%d", scope.RuleID, cfg.Version)
			}
			if !matchedEdgeRule.Enabled {
				return nil, fmt.Errorf("rule %q (%s) is disabled", scope.RuleID, matchedEdgeRule.SourceTable)
			}
			scope.RuleName = matchedEdgeRule.Name
			scope.TablePattern = matchedEdgeRule.SourceTable
			for tbl := range schemaByName {
				if matchedEdgeRule.MatchesSourceTable(tbl) {
					allowedSet[tbl] = true
				}
			}
		} else {
			var rawRule *rules.SyncRule
			for _, r := range cfg.Rules {
				if r != nil && r.ID == scope.RuleID {
					rawRule = r
					break
				}
			}
			if rawRule == nil {
				return nil, fmt.Errorf("rule %q not found in active config v%d", scope.RuleID, cfg.Version)
			}
			if !rawRule.Enabled {
				return nil, fmt.Errorf("rule %q (%s) is disabled", scope.RuleID, rawRule.TableName)
			}
			scope.RuleName = rawRule.Name
			scope.TablePattern = rawRule.TableName

			for _, r := range activeRules {
				if r == nil || !r.Enabled {
					continue
				}
				originID := r.ID
				if r.DeclaredRuleID != "" {
					originID = r.DeclaredRuleID
				}
				if originID == scope.RuleID {
					if _, ok := schemaByName[r.TableName]; ok {
						allowedSet[r.TableName] = true
					}
				}
			}
		}
	} else {
		for _, r := range activeRules {
			if r == nil || !r.Enabled {
				continue
			}
			if _, ok := schemaByName[r.TableName]; ok {
				allowedSet[r.TableName] = true
			}
		}
	}

	var candidates []string
	if len(explicitTables) > 0 {
		seen := make(map[string]bool, len(explicitTables))
		for _, rawTbl := range explicitTables {
			tbl := strings.TrimSpace(rawTbl)
			if tbl == "" || seen[tbl] {
				continue
			}
			if !allowedSet[tbl] {
				if scope.RuleID != "" {
					return nil, fmt.Errorf("table %q is not within selected rule %q scope", tbl, scope.RuleID)
				}
				return nil, fmt.Errorf("table %q is not an active synced table on %s", tbl, e.nodeID)
			}
			seen[tbl] = true
			candidates = append(candidates, tbl)
		}
	} else {
		candidates = make([]string, 0, len(allowedSet))
		for tbl := range allowedSet {
			candidates = append(candidates, tbl)
		}
	}

	ordered, hasCycle := storage.SortTablesByFKDeps(candidates, fkDeps)
	scope.Tables = ordered
	scope.FKHasCycle = hasCycle
	for _, tbl := range ordered {
		if sch := schemaByName[tbl]; sch != nil {
			scope.Schemas[tbl] = sch
		}
	}
	return scope, nil
}

// ListLocalSchemas returns neutral TableSchemas for all active synced tables in FK topological order plus the FK dep map.
func (e *NodeEngine) ListLocalSchemas(ctx context.Context) ([]*storage.TableSchema, map[string][]string, error) {
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return nil, nil, fmt.Errorf("storage driver %q does not support schema introspection", e.db.DriverName())
	}
	// Run discovery first so newly created local tables are included immediately.
	_, _ = e.DiscoverAndSyncLocalSchema(ctx)

	active := e.ActiveRules(ctx)
	deps, _ := intro.GetForeignKeyDeps(ctx)
	schemas := make([]*storage.TableSchema, 0, len(active))
	for _, r := range active {
		sch, err := intro.GetTableSchema(ctx, r.TableName)
		if err != nil {
			return nil, deps, fmt.Errorf("introspect %s: %w", r.TableName, err)
		}
		if sch != nil {
			schemas = append(schemas, sch)
		}
	}
	return schemas, deps, nil
}

// ListAllBusinessSchemas introspects EVERY business table present in the local database (excluding _sync_* sidecar tables),
// used by GraphSync Studio's remote table catalog so operators can bind rules to any existing or newly added remote node.
func (e *NodeEngine) ListAllBusinessSchemas(ctx context.Context) ([]*storage.TableSchema, map[string][]string, error) {
	tables, err := e.db.ListTables(ctx)
	if err != nil {
		return nil, nil, err
	}
	sort.Strings(tables)
	intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter)
	var deps map[string][]string
	if hasIntro {
		deps, _ = intro.GetForeignKeyDeps(ctx)
	}
	schemas := make([]*storage.TableSchema, 0, len(tables))
	for _, tbl := range tables {
		if hasIntro {
			if sch, sErr := intro.GetTableSchema(ctx, tbl); sErr == nil && sch != nil {
				schemas = append(schemas, sch)
				continue
			}
		}
		cols, _ := e.db.GetTableColumns(ctx, tbl)
		colDefs := make([]storage.ColumnSchema, 0, len(cols))
		for _, c := range cols {
			colDefs = append(colDefs, storage.ColumnSchema{Name: c})
		}
		schemas = append(schemas, &storage.TableSchema{
			TableName: tbl,
			Columns:   colDefs,
		})
	}
	return schemas, deps, nil
}

// DiscoverAndSyncLocalSchema scans the local DB for newly created tables matching wildcard/AutoDiscover rules,
// safe additive/widening column changes, destructive local DDL (DROP/MODIFY/RENAME COLUMN), and dropped/recreated
// tables whose CDC triggers disappeared. It rebuilds/heals local triggers immediately and, when SyncDDL=true,
// emits database-neutral OpDDL SyncEvents into _sync_outbox so downstream/upstream peers evolve automatically!
func (e *NodeEngine) DiscoverAndSyncLocalSchema(ctx context.Context) (model.SchemaDiscoveryReport, error) {
	rep := model.SchemaDiscoveryReport{
		NodeID:          e.nodeID,
		AddedColumns:    make(map[string][]string),
		ModifiedColumns: make(map[string][]string),
	}
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		rep.ActiveSyncedTables = e.ActiveSyncedTables(ctx)
		return rep, nil
	}
	cfg := e.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		return rep, nil
	}

	e.schemaDiscoverMu.Lock()
	locked := true
	unlock := func() {
		if locked {
			locked = false
			e.schemaDiscoverMu.Unlock()
		}
	}
	defer unlock()

	tables, err := e.db.ListTables(ctx)
	if err != nil {
		return rep, err
	}
	liveTableSet := make(map[string]bool, len(tables))
	for _, t := range tables {
		liveTableSet[t] = true
	}
	deps, _ := intro.GetForeignKeyDeps(ctx)
	orderedTables, _ := storage.SortTablesByFKDeps(tables, deps)

	e.cfgMu.RLock()
	origCfg := e.cfg
	wildcards := make([]*rules.SyncRule, len(e.wildcardRules))
	copy(wildcards, e.wildcardRules)
	existingRules := make(map[string]*rules.SyncRule, len(e.ruleByTable))
	for k, v := range e.ruleByTable {
		existingRules[k] = v.DeepCopy()
	}
	e.cfgMu.RUnlock()

	var (
		newlyDiscoveredRules  []*rules.SyncRule
		tablesNeedingTrigger  []string
		triggerSet            = make(map[string]bool)
		skippedNoPK           []string
		autoIncWarns          []string
		emittedEvents         []model.SyncEvent
		droppedTablesDetected bool
	)
	markNeedsTrigger := func(tbl string) {
		if !triggerSet[tbl] {
			triggerSet[tbl] = true
			tablesNeedingTrigger = append(tablesNeedingTrigger, tbl)
		}
	}

	// 0. Clean up knownSchemas and wildcard-expanded rules for tables dropped from local DB so a later
	// CREATE TABLE with the same name is cleanly re-discovered and triggers are reinstalled.
	var staleWildcardTables []string
	e.schemaMu.Lock()
	for tbl := range e.knownSchemas {
		if !liveTableSet[tbl] {
			delete(e.knownSchemas, tbl)
			droppedTablesDetected = true
		}
	}
	e.schemaMu.Unlock()
	for tbl, r := range existingRules {
		if liveTableSet[tbl] {
			continue
		}
		droppedTablesDetected = true
		if r != nil && r.DeclaredRuleID != "" {
			staleWildcardTables = append(staleWildcardTables, tbl)
			delete(existingRules, tbl)
		}
	}
	if len(staleWildcardTables) > 0 {
		e.cfgMu.Lock()
		if e.cfg == origCfg {
			for _, tbl := range staleWildcardTables {
				if cur, exists := e.ruleByTable[tbl]; exists && cur != nil && cur.DeclaredRuleID != "" {
					delete(e.ruleByTable, tbl)
				}
			}
		}
		e.cfgMu.Unlock()
		e.InvalidateSchemaCache()
	} else if droppedTablesDetected {
		e.InvalidateSchemaCache()
	}

	// 1. Detect newly created tables matching wildcard rules (guarded by AutoDiscover/SyncDDL),
	// merging all matching Graph `union:` wildcards so broadest capabilities (FIELD_MERGE / SyncDDL) are preserved!
	for _, tbl := range orderedTables {
		if _, known := existingRules[tbl]; known {
			continue
		}
		var expanded *rules.SyncRule
		for _, wr := range wildcards {
			if !wr.AutoDiscover && !wr.SyncDDL {
				continue
			}
			if !wr.MatchesTable(tbl) {
				continue
			}
			if expanded == nil {
				pks, pkErr := intro.GetTablePrimaryKeys(ctx, tbl)
				if pkErr != nil || len(pks) == 0 {
					skippedNoPK = append(skippedNoPK, tbl)
					break
				}
				expanded = wr.DeepCopy()
				expanded.ID = fmt.Sprintf("%s:%s", wr.ID, tbl)
				expanded.DeclaredRuleID = wr.ID
				expanded.TableName = tbl
				expanded.PrimaryKey = strings.Join(pks, ",")
				expanded.ExcludeTables = nil
				expanded.Normalize()
			} else if strings.HasPrefix(wr.ID, "union:") {
				mergeUnionWildcardCapabilities(expanded, wr)
			} else {
				break
			}
		}
		if expanded != nil {
			existingRules[tbl] = expanded
			newlyDiscoveredRules = append(newlyDiscoveredRules, expanded)
			rep.DiscoveredTables = append(rep.DiscoveredTables, tbl)
			markNeedsTrigger(tbl)
		}
	}

	// Register newly discovered rules before emitting DDL or configuring capture (guarded against concurrent HotReloadConfig!)
	cfgChanged := false
	e.cfgMu.Lock()
	if e.cfg != origCfg {
		cfgChanged = true
		newlyDiscoveredRules = nil
	} else if len(newlyDiscoveredRules) > 0 {
		for _, r := range newlyDiscoveredRules {
			e.ruleByTable[r.TableName] = r
		}
	}
	e.cfgMu.Unlock()
	if cfgChanged {
		return rep, nil
	}
	if len(newlyDiscoveredRules) > 0 {
		e.InvalidateSchemaCache()
	}

	// 2. Compare live schemas against knownSchemas to emit safe CREATE_TABLE / ADD_COLUMNS / MODIFY_COLUMNS
	// OpDDL events and self-heal local triggers on ANY local schema mutation (including DROP/MODIFY/RENAME COLUMN).
	for _, tbl := range orderedTables {
		r, ok := existingRules[tbl]
		if !ok || !r.Enabled {
			continue
		}
		liveSchema, err := intro.GetTableSchema(ctx, tbl)
		if err != nil || liveSchema == nil {
			continue
		}
		if r.Direction == rules.DirectionBidirectional && liveSchema.HasAutoIncPK {
			autoIncWarns = append(autoIncWarns, tbl)
		}

		e.schemaMu.RLock()
		prevSchema := e.knownSchemas[tbl]
		e.schemaMu.RUnlock()

		if prevSchema == nil {
			// Brand-new (or re-created) table observed at runtime (including explicit rule tables created after node startup)!
			// Emit OpDDL BEFORE updating knownSchemas so a transient failure cleanly retries on next tick!
			if r.SyncDDL {
				evt, err := e.emitDDLEventDeferred(ctx, cfg.Version, r, ddlActionCreateTable, liveSchema, nil)
				if err != nil {
					return rep, err
				}
				emittedEvents = append(emittedEvents, evt)
				rep.DDLEventsEmitted++
			}
			e.schemaMu.Lock()
			if e.knownSchemas == nil {
				e.knownSchemas = make(map[string]*storage.TableSchema)
			}
			e.knownSchemas[tbl] = liveSchema
			e.schemaMu.Unlock()
			e.InvalidateSchemaCache()
			markNeedsTrigger(tbl)

			alreadyReported := false
			for _, d := range rep.DiscoveredTables {
				if d == tbl {
					alreadyReported = true
					break
				}
			}
			if !alreadyReported {
				rep.DiscoveredTables = append(rep.DiscoveredTables, tbl)
			}
			continue
		}

		diff := storage.DiffTableSchema(liveSchema, prevSchema)
		schemaChangedLocally := false
		widenedSet := make(map[string]bool, len(diff.WidenedColumns))

		if len(diff.AddedColumns) > 0 {
			// Emit OpDDL BEFORE updating knownSchemas so a transient failure never silently skips DDL broadcast!
			if r.SyncDDL {
				evt, err := e.emitDDLEventDeferred(ctx, cfg.Version, r, ddlActionAddColumns, liveSchema, diff.AddedColumns)
				if err != nil {
					return rep, err
				}
				emittedEvents = append(emittedEvents, evt)
				rep.DDLEventsEmitted++
			}
			colNames := make([]string, 0, len(diff.AddedColumns))
			for _, c := range diff.AddedColumns {
				colNames = append(colNames, c.Name)
			}
			rep.AddedColumns[tbl] = colNames
			schemaChangedLocally = true
		}

		if len(diff.WidenedColumns) > 0 {
			if r.SyncDDL {
				evt, err := e.emitDDLEventDeferred(ctx, cfg.Version, r, ddlActionModifyColumns, liveSchema, diff.WidenedColumns)
				if err != nil {
					return rep, err
				}
				emittedEvents = append(emittedEvents, evt)
				rep.DDLEventsEmitted++
			}
			colNames := make([]string, 0, len(diff.WidenedColumns))
			for _, c := range diff.WidenedColumns {
				colNames = append(colNames, c.Name)
				widenedSet[strings.ToLower(c.Name)] = true
			}
			rep.ModifiedColumns[tbl] = colNames
			schemaChangedLocally = true
		}

		if !schemaChangedLocally && storage.SchemaNeedsLocalTriggerOrCacheRefresh(liveSchema, prevSchema) {
			schemaChangedLocally = true
		}

		if schemaChangedLocally {
			markNeedsTrigger(tbl)
			e.schemaMu.Lock()
			e.knownSchemas[tbl] = liveSchema
			e.schemaMu.Unlock()
			e.InvalidateSchemaCache()
		}

		// Filter out compatibility warnings that correspond to columns already handled as safe widenings.
		var remainingUnsafe []string
		widenedMsgs := make(map[string]bool)
		if len(widenedSet) > 0 {
			for _, iss := range diff.ColumnIssues {
				if widenedSet[strings.ToLower(iss.ColumnName)] {
					widenedMsgs[iss.Message] = true
				}
			}
		}
		for _, msg := range diff.UnsafeChanges {
			if widenedMsgs[msg] {
				continue
			}
			remainingUnsafe = append(remainingUnsafe, msg)
		}
		if len(remainingUnsafe) > 0 {
			log.Printf("[TreeSync SchemaWatch] node=%s table=%s skipped destructive DDL (local triggers refreshed): %s",
				e.nodeID, tbl, strings.Join(remainingUnsafe, "; "))
		}
	}

	// 2.5. Verify trigger coverage in O(1) catalog query to self-heal triggers lost after rapid
	// DROP TABLE + CREATE TABLE (same schema) or manual trigger drops.
	if e.capture != nil && e.capture.Mode() == topology.CaptureTriggerOutbox {
		if inspector, ok := e.db.(storage.TriggerCoverageInspector); ok {
			if covered, tErr := inspector.ListManagedTriggerTables(ctx); tErr == nil {
				for _, tbl := range orderedTables {
					r, ok := existingRules[tbl]
					if !ok || !r.Enabled {
						continue
					}
					if !triggerSet[tbl] && !covered[tbl] {
						markNeedsTrigger(tbl)
						rep.HealedTriggerTables = append(rep.HealedTriggerTables, tbl)
						log.Printf("[TreeSync CDC] node=%s detected missing capture triggers on table=%s; auto-reinstalling", e.nodeID, tbl)
					}
				}
			}
		}
	}

	// 3. Reconfigure capture plugin serialized under captureMu (prevents racing HotReloadConfig and wiping v2 triggers!).
	if len(tablesNeedingTrigger) > 0 || droppedTablesDetected {
		e.captureMu.Lock()
		if e.Config() == origCfg {
			allConcrete := e.ActiveRules(ctx)
			if err := e.capture.Configure(ctx, e.db, allConcrete); err != nil {
				e.captureMu.Unlock()
				return rep, fmt.Errorf("reconfigure capture after schema discovery on %s: %w", e.nodeID, err)
			}
		}
		e.captureMu.Unlock()
	} else if healer, ok := e.capture.(cdc.PendingTriggerHealer); ok && healer.HasPendingTables() {
		e.captureMu.Lock()
		healed, err := healer.EnsurePendingTables(ctx, e.db)
		e.captureMu.Unlock()
		if err != nil {
			return rep, fmt.Errorf("heal pending triggers on %s: %w", e.nodeID, err)
		} else if len(healed) > 0 {
			e.InvalidateSchemaCache()
			for _, tbl := range healed {
				rep.DiscoveredTables = append(rep.DiscoveredTables, tbl)
			}
		}
	}

	e.schemaMu.Lock()
	e.skippedNoPK = skippedNoPK
	e.autoIncWarnTables = autoIncWarns
	e.schemaMu.Unlock()

	rep.SkippedNoPKTables = e.SkippedNoPKTables()
	rep.AutoIncWarnTables = autoIncWarns
	rep.ActiveSyncedTables = e.ActiveSyncedTables(ctx)

	// Release schemaDiscoverMu BEFORE invoking outbox hooks to avoid holding lock across downstream callbacks.
	unlock()
	for _, evt := range emittedEvents {
		e.fireOutboxHook(evt)
	}
	return rep, nil
}

func (e *NodeEngine) emitDDLEventDeferred(ctx context.Context, cfgVer int64, rule *rules.SyncRule, action string, schema *storage.TableSchema, cols []storage.ColumnSchema) (model.SyncEvent, error) {
	schemaMap := toGenericMap(schema)
	after := map[string]any{
		"ddl_action":    action,
		"source_driver": e.db.DriverName(),
		"schema":        schemaMap,
	}
	if len(cols) > 0 {
		switch action {
		case ddlActionModifyColumns:
			after["modified_columns"] = toGenericSlice(cols)
		default:
			after["added_columns"] = toGenericSlice(cols)
		}
	}
	ts := e.Clock().Now()
	evt := model.SyncEvent{
		EventID:       "ddl-" + e.nodeID + "-" + uuid.NewString()[:12],
		TableName:     rule.TableName,
		Op:            model.OpDDL,
		PKColumn:      rule.PrimaryKey,
		PKValue:       action + ":" + rule.TableName,
		OriginNodeID:  e.nodeID,
		OriginLevel:   e.NodeLevel(),
		Hops:          []string{e.nodeID},
		HLC:           ts,
		AfterData:     after,
		ConfigVersion: cfgVer,
		CreatedAt:     time.Now(),
	}
	if err := e.withOutboxWrite(func() error {
		if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
			if _, bErr := batchDB.ApplyRemoteBatchTx(ctx, []storage.BatchApplyItem{{
				Event:       evt,
				Action:      "ORIGIN",
				ApplyStatus: "ORIGIN",
				RelayEvent:  &evt,
			}}); bErr != nil {
				return bErr
			}
			e.outboxRing.Push(evt)
			return nil
		}
		if _, aErr := e.db.AppendOutbox(ctx, &evt); aErr != nil {
			return aErr
		}
		e.outboxRing.Push(evt)
		return e.db.MarkEventApplied(ctx, evt, "ORIGIN")
	}); err != nil {
		return model.SyncEvent{}, fmt.Errorf("persist origin DDL event %s.%s: %w", rule.TableName, action, err)
	}
	return evt, nil
}

// DiffRemoteTableSchema compares remoteSchema against the local table without modifying any local DDL.
func (e *NodeEngine) DiffRemoteTableSchema(ctx context.Context, remoteSchema *storage.TableSchema) (*storage.SchemaDiff, error) {
	if remoteSchema == nil {
		return nil, fmt.Errorf("nil remote table schema")
	}
	if err := storage.ValidateIdentifier(remoteSchema.TableName); err != nil {
		return nil, err
	}
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return nil, fmt.Errorf("driver %q does not support schema introspection", e.db.DriverName())
	}
	localSchema, err := intro.GetTableSchema(ctx, remoteSchema.TableName)
	if err != nil {
		return nil, err
	}
	diff := storage.DiffTableSchema(remoteSchema, localSchema)
	return &diff, nil
}

// ApplyRemoteTableSchema idempotently creates a missing table (or applies safe additive ADD COLUMN diffs if it exists)
// using this node's target DB dialect, registers the concrete SyncRule, and refreshes CDC triggers.
func (e *NodeEngine) ApplyRemoteTableSchema(ctx context.Context, remoteSchema *storage.TableSchema) (tableCreated bool, colsAdded int, err error) {
	created, added, _, err := e.ApplyRemoteTableSchemaDetailed(ctx, remoteSchema)
	return created, added, err
}

// ApplyRemoteTableSchemaDetailed performs ApplyRemoteTableSchema and also returns the computed SchemaDiff
// (including per-column precision/length narrowing issues and unsafe changes).
func (e *NodeEngine) ApplyRemoteTableSchemaDetailed(ctx context.Context, remoteSchema *storage.TableSchema) (tableCreated bool, colsAdded int, diff *storage.SchemaDiff, err error) {
	e.schemaDiscoverMu.Lock()
	defer e.schemaDiscoverMu.Unlock()
	return e.applyRemoteTableSchemaDetailedLocked(ctx, remoteSchema)
}

func (e *NodeEngine) applyRemoteTableSchemaDetailedLocked(ctx context.Context, remoteSchema *storage.TableSchema) (tableCreated bool, colsAdded int, diff *storage.SchemaDiff, err error) {
	if remoteSchema == nil {
		return false, 0, nil, fmt.Errorf("nil remote table schema")
	}
	if err := storage.ValidateIdentifier(remoteSchema.TableName); err != nil {
		return false, 0, nil, err
	}
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return false, 0, nil, fmt.Errorf("driver %q does not support DDL translation", e.db.DriverName())
	}

	localSchema, err := intro.GetTableSchema(ctx, remoteSchema.TableName)
	if err != nil {
		return false, 0, nil, err
	}
	computedDiff := storage.DiffTableSchema(remoteSchema, localSchema)
	diff = &computedDiff

	if localSchema == nil {
		stmts, err := intro.BuildCreateTableDDL(remoteSchema)
		if err != nil {
			return false, 0, diff, fmt.Errorf("build CREATE TABLE DDL for %s: %w", remoteSchema.TableName, err)
		}
		alreadyExisted := false
		for _, stmt := range stmts {
			if err := e.db.ExecDDL(ctx, stmt); err != nil {
				if storage.IsTableAlreadyExistsError(err) {
					reloaded, rErr := intro.GetTableSchema(ctx, remoteSchema.TableName)
					if rErr == nil && reloaded != nil {
						localSchema = reloaded
						computedDiff = storage.DiffTableSchema(remoteSchema, localSchema)
						diff = &computedDiff
						alreadyExisted = true
						break
					}
				}
				return false, 0, diff, fmt.Errorf("exec DDL on %s (%s): %w", e.nodeID, stmt, err)
			}
		}
		if !alreadyExisted {
			tableCreated = true
		}
	}
	if localSchema != nil {
		added, _, addErr := e.execAddColumnsIdempotentLocked(ctx, intro, remoteSchema.SourceDriver, remoteSchema.TableName, localSchema, computedDiff.AddedColumns)
		colsAdded = added
		if addErr != nil {
			if added > 0 {
				_ = e.ensureLocalRuleAndTriggersAfterDDL(ctx, remoteSchema.TableName, remoteSchema.PrimaryKeys)
			}
			return false, colsAdded, diff, addErr
		}
	}

	if err := e.ensureLocalRuleAndTriggersAfterDDL(ctx, remoteSchema.TableName, remoteSchema.PrimaryKeys); err != nil {
		return tableCreated, colsAdded, diff, err
	}
	return tableCreated, colsAdded, diff, nil
}

// ApplyRemoteAddedColumns idempotently executes safe ADD COLUMN statements for columns missing locally
// and refreshes local CDC triggers so new columns are immediately captured.
func (e *NodeEngine) ApplyRemoteAddedColumns(ctx context.Context, tableName string, cols []storage.ColumnSchema, remotePKs []string) (int, error) {
	e.schemaDiscoverMu.Lock()
	defer e.schemaDiscoverMu.Unlock()
	return e.applyRemoteAddedColumnsLocked(ctx, "", tableName, cols, remotePKs)
}

func (e *NodeEngine) applyRemoteAddedColumnsLocked(ctx context.Context, sourceDriver, tableName string, cols []storage.ColumnSchema, remotePKs []string) (int, error) {
	if err := storage.ValidateIdentifier(tableName); err != nil {
		return 0, err
	}
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return 0, fmt.Errorf("driver %q does not support DDL translation", e.db.DriverName())
	}
	localSchema, err := intro.GetTableSchema(ctx, tableName)
	if err != nil {
		return 0, err
	}
	if localSchema == nil {
		return 0, fmt.Errorf("target table %q does not exist locally for ADD_COLUMNS", tableName)
	}
	added, syncedExisting, err := e.execAddColumnsIdempotentLocked(ctx, intro, sourceDriver, tableName, localSchema, cols)
	if err != nil {
		if added > 0 || syncedExisting {
			_ = e.ensureLocalRuleAndTriggersAfterDDL(ctx, tableName, remotePKs)
		}
		return added, err
	}
	if added > 0 || syncedExisting {
		if err := e.ensureLocalRuleAndTriggersAfterDDL(ctx, tableName, remotePKs); err != nil {
			return added, err
		}
	}
	return added, nil
}

// ApplyRemoteModifiedColumns idempotently executes strictly lossless widening ALTER TABLE MODIFY/ALTER COLUMN
// statements for columns whose live target definition is still narrower than desired, then refreshes triggers.
func (e *NodeEngine) ApplyRemoteModifiedColumns(ctx context.Context, sourceDriver, tableName string, cols []storage.ColumnSchema, remotePKs []string) (int, error) {
	e.schemaDiscoverMu.Lock()
	defer e.schemaDiscoverMu.Unlock()
	return e.applyRemoteModifiedColumnsLocked(ctx, sourceDriver, tableName, cols, remotePKs)
}

func (e *NodeEngine) applyRemoteModifiedColumnsLocked(ctx context.Context, sourceDriver, tableName string, cols []storage.ColumnSchema, remotePKs []string) (int, error) {
	if err := storage.ValidateIdentifier(tableName); err != nil {
		return 0, err
	}
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		return 0, fmt.Errorf("driver %q does not support DDL translation", e.db.DriverName())
	}
	modAdapter, canModify := e.db.(storage.SchemaModifyAdapter)
	if !canModify {
		log.Printf("[TreeSync DDL] node=%s driver=%s does not support online MODIFY COLUMN; safely skipping widening on %s",
			e.nodeID, e.db.DriverName(), tableName)
		return 0, nil
	}
	localSchema, err := intro.GetTableSchema(ctx, tableName)
	if err != nil {
		return 0, err
	}
	if localSchema == nil {
		return 0, fmt.Errorf("target table %q does not exist locally for MODIFY_COLUMNS", tableName)
	}
	srcAware, hasSrcAware := e.db.(storage.SourceAwareSchemaDDLAdapter)
	existingCols := localSchema.ColumnMap()
	pkSet := make(map[string]bool, len(localSchema.PrimaryKeys)+len(remotePKs))
	for _, pk := range localSchema.PrimaryKeys {
		pkSet[strings.ToLower(pk)] = true
	}
	for _, pk := range remotePKs {
		pkSet[strings.ToLower(pk)] = true
	}

	modified := 0
	for _, col := range cols {
		if col.Generated {
			continue
		}
		colKey := strings.ToLower(col.Name)
		localCol, exists := existingCols[colKey]
		if !exists {
			continue
		}
		if pkSet[colKey] || !storage.IsSafeColumnWidening(col, localCol, false) {
			// Already equal, already wider (out-of-order DDL), PK column, or non-widening -> idempotent skip!
			continue
		}
		var stmts []string
		var bErr error
		if hasSrcAware {
			stmts, bErr = srcAware.BuildModifyColumnDDLWithSource(sourceDriver, tableName, localCol, col)
		} else {
			stmts, bErr = modAdapter.BuildModifyColumnDDL(tableName, localCol, col)
		}
		if bErr != nil {
			if modified > 0 {
				_ = e.ensureLocalRuleAndTriggersAfterDDL(ctx, tableName, remotePKs)
			}
			return modified, bErr
		}
		for _, stmt := range stmts {
			if execErr := e.db.ExecDDL(ctx, stmt); execErr != nil {
				if modified > 0 {
					_ = e.ensureLocalRuleAndTriggersAfterDDL(ctx, tableName, remotePKs)
				}
				return modified, fmt.Errorf("exec MODIFY COLUMN %s.%s on %s: %w", tableName, col.Name, e.nodeID, execErr)
			}
		}
		if len(stmts) > 0 {
			existingCols[colKey] = col
			modified++
		}
	}
	if modified > 0 {
		if err := e.ensureLocalRuleAndTriggersAfterDDL(ctx, tableName, remotePKs); err != nil {
			return modified, err
		}
	}
	return modified, nil
}

func (e *NodeEngine) execAddColumnsIdempotentLocked(
	ctx context.Context,
	intro storage.SchemaIntrospectAdapter,
	sourceDriver string,
	tableName string,
	localSchema *storage.TableSchema,
	cols []storage.ColumnSchema,
) (added int, syncedExisting bool, err error) {
	srcAware, hasSrcAware := e.db.(storage.SourceAwareSchemaDDLAdapter)
	existingCols := localSchema.ColumnMap()
	for _, col := range cols {
		if col.Generated {
			continue
		}
		colKey := strings.ToLower(col.Name)
		if _, exists := existingCols[colKey]; exists {
			continue
		}
		var stmt string
		var bErr error
		if hasSrcAware {
			stmt, bErr = srcAware.BuildAddColumnDDLWithSource(sourceDriver, tableName, col)
		} else {
			stmt, bErr = intro.BuildAddColumnDDL(tableName, col)
		}
		if bErr != nil {
			return added, syncedExisting, bErr
		}
		if execErr := e.db.ExecDDL(ctx, stmt); execErr != nil {
			if storage.IsDuplicateColumnError(execErr) {
				// Re-introspect to confirm the column is genuinely present (e.g. concurrent external migration)
				// before treating it as idempotently satisfied and continuing remaining columns.
				if reloaded, rErr := intro.GetTableSchema(ctx, tableName); rErr == nil && reloaded != nil {
					existingCols = reloaded.ColumnMap()
					if _, nowExists := existingCols[colKey]; nowExists {
						syncedExisting = true
						continue
					}
				}
			}
			return added, syncedExisting, fmt.Errorf("exec ADD COLUMN %s.%s on %s: %w", tableName, col.Name, e.nodeID, execErr)
		}
		existingCols[colKey] = col
		added++
	}
	return added, syncedExisting, nil
}

func (e *NodeEngine) ensureLocalRuleAndTriggersAfterDDL(ctx context.Context, tableName string, fallbackPKs []string) error {
	intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter)

	e.InvalidateSchemaCache()

	// Inspect wildcard rules without holding cfgMu across DB introspection I/O.
	e.cfgMu.RLock()
	origCfg := e.cfg
	concreteRule, exists := e.ruleByTable[tableName]
	var matchedWildcard *rules.SyncRule
	if !exists {
		for _, wr := range e.wildcardRules {
			if !wr.MatchesTable(tableName) {
				continue
			}
			if matchedWildcard == nil {
				matchedWildcard = wr.DeepCopy()
			} else if strings.HasPrefix(wr.ID, "union:") {
				mergeUnionWildcardCapabilities(matchedWildcard, wr)
			} else {
				break
			}
		}
	}
	e.cfgMu.RUnlock()

	if !exists && matchedWildcard != nil {
		pkStr := strings.TrimSpace(matchedWildcard.PrimaryKey)
		if pkStr == "" && hasIntro {
			if pks, err := intro.GetTablePrimaryKeys(ctx, tableName); err == nil && len(pks) > 0 {
				pkStr = strings.Join(pks, ",")
			}
		}
		if pkStr == "" && len(fallbackPKs) > 0 {
			pkStr = strings.Join(fallbackPKs, ",")
		}
		if pkStr != "" {
			expanded := matchedWildcard.DeepCopy()
			expanded.ID = fmt.Sprintf("%s:%s", matchedWildcard.ID, tableName)
			expanded.DeclaredRuleID = matchedWildcard.ID
			expanded.TableName = tableName
			expanded.PrimaryKey = pkStr
			expanded.ExcludeTables = nil
			expanded.Normalize()
			e.cfgMu.Lock()
			if e.cfg == origCfg {
				if existingRule, nowExists := e.ruleByTable[tableName]; nowExists {
					concreteRule = existingRule
					exists = true
				} else {
					e.ruleByTable[tableName] = expanded
					concreteRule = expanded
					exists = true
				}
			}
			e.cfgMu.Unlock()
		}
	}

	// Refresh knownSchemas snapshot so receiving node won't re-echo this remote DDL as a local DDL!
	if hasIntro {
		if updated, err := intro.GetTableSchema(ctx, tableName); err == nil && updated != nil {
			e.schemaMu.Lock()
			if e.knownSchemas == nil {
				e.knownSchemas = make(map[string]*storage.TableSchema)
			}
			e.knownSchemas[tableName] = updated
			e.schemaMu.Unlock()
		}
	}

	if exists && concreteRule != nil && concreteRule.Enabled {
		e.captureMu.Lock()
		var cfgErr error
		if e.Config() == origCfg {
			cfgErr = e.capture.Configure(ctx, e.db, e.ActiveRules(ctx))
		}
		e.captureMu.Unlock()
		if cfgErr != nil {
			return fmt.Errorf("refresh capture triggers after DDL for %s: %w", tableName, cfgErr)
		}
	}
	return nil
}

// applyDDLEvent processes an incoming OpDDL SyncEvent with strict idempotency, target-dialect translation,
// trigger refresh, multi-hop tree relay, and DLQ quarantine on deterministic errors.
func (e *NodeEngine) applyDDLEvent(ctx context.Context, cfg *model.ClusterConfig, fromNodeID string, evt model.SyncEvent, resp *model.PushResponse) error {
	return e.applyDDLEventInternal(ctx, cfg, fromNodeID, evt, resp, true)
}

// applyDDLEventNoQuarantine executes an OpDDL event without inserting a new DLQ row on deterministic failure
// (used by RetryDLQ so repeated retries update the original DLQ record in place rather than cloning duplicates).
func (e *NodeEngine) applyDDLEventNoQuarantine(ctx context.Context, cfg *model.ClusterConfig, fromNodeID string, evt model.SyncEvent, resp *model.PushResponse) error {
	return e.applyDDLEventInternal(ctx, cfg, fromNodeID, evt, resp, false)
}

func (e *NodeEngine) applyDDLEventInternal(ctx context.Context, cfg *model.ClusterConfig, fromNodeID string, evt model.SyncEvent, resp *model.PushResponse, quarantineOnError bool) error {
	e.Clock().Update(evt.HLC)

	// Serialize inbound DDL apply with concurrent Push/Pull/Tunnel deliveries and background
	// DiscoverAndSyncLocalSchema scans to eliminate duplicate ADD COLUMN (MySQL 1060) TOCTOU races
	// and prevent partial-DDL mis-discovery.
	e.schemaDiscoverMu.Lock()
	locked := true
	unlock := func() {
		if locked {
			locked = false
			e.schemaDiscoverMu.Unlock()
		}
	}
	defer unlock()

	applied, err := e.db.IsEventApplied(ctx, evt.EventID)
	if err != nil {
		return err
	}
	if applied {
		resp.SkippedIdemp++
		return nil
	}

	var rule *rules.SyncRule
	var ok bool
	if cfg != nil && cfg.IsGraphMode() {
		rule, ok = e.resolveApplyRule(ctx, cfg, evt)
	} else {
		rule, ok = e.MatchRuleTemplate(evt.TableName)
	}
	if !ok || !rule.Enabled || !rule.SyncDDL {
		if err := e.db.MarkEventApplied(ctx, evt, "DDL_SKIPPED"); err != nil {
			return err
		}
		resp.SkippedIdemp++
		return nil
	}

	lowerEvtTbl := strings.ToLower(strings.TrimSpace(evt.TableName))
	if lowerEvtTbl == "" || strings.HasPrefix(lowerEvtTbl, "_sync_") || strings.HasPrefix(lowerEvtTbl, "sqlite_") {
		return fmt.Errorf("refused DDL targeting reserved system table %q", evt.TableName)
	}

	action, _ := evt.AfterData["ddl_action"].(string)
	sourceDriver, _ := evt.AfterData["source_driver"].(string)
	var remoteSchema *storage.TableSchema
	var ddlErr error
	if rawSch, exists := evt.AfterData["schema"]; exists && rawSch != nil {
		remoteSchema = &storage.TableSchema{}
		if b, mErr := json.Marshal(rawSch); mErr != nil {
			ddlErr = fmt.Errorf("marshal schema payload for %s: %w", evt.TableName, mErr)
		} else if uErr := json.Unmarshal(b, remoteSchema); uErr != nil {
			ddlErr = fmt.Errorf("unmarshal schema payload for %s: %w", evt.TableName, uErr)
		} else {
			if remoteSchema.SourceDriver == "" && sourceDriver != "" {
				remoteSchema.SourceDriver = sourceDriver
			}
			if remoteSchema.TableName != "" && remoteSchema.TableName != evt.TableName {
				ddlErr = fmt.Errorf("DDL schema table %q does not match authorized event table %q", remoteSchema.TableName, evt.TableName)
			} else if strings.HasPrefix(strings.ToLower(remoteSchema.TableName), "_sync_") || strings.HasPrefix(strings.ToLower(remoteSchema.TableName), "sqlite_") {
				ddlErr = fmt.Errorf("refused DDL schema targeting reserved system table %q", remoteSchema.TableName)
			}
		}
	}

	if ddlErr == nil {
		switch action {
		case ddlActionCreateTable:
			if remoteSchema == nil || remoteSchema.TableName == "" {
				ddlErr = fmt.Errorf("invalid CREATE_TABLE DDL payload for %s", evt.TableName)
			} else {
				_, _, _, ddlErr = e.applyRemoteTableSchemaDetailedLocked(ctx, remoteSchema)
			}
		case ddlActionAddColumns:
			var addedCols []storage.ColumnSchema
			if rawCols, exists := evt.AfterData["added_columns"]; exists && rawCols != nil {
				if b, mErr := json.Marshal(rawCols); mErr != nil {
					ddlErr = fmt.Errorf("marshal added_columns payload for %s: %w", evt.TableName, mErr)
				} else if uErr := json.Unmarshal(b, &addedCols); uErr != nil {
					ddlErr = fmt.Errorf("unmarshal added_columns payload for %s: %w", evt.TableName, uErr)
				}
			}
			if ddlErr == nil && len(addedCols) == 0 {
				ddlErr = fmt.Errorf("empty or malformed added_columns payload for %s", evt.TableName)
			}
			var fallbackPKs []string
			if remoteSchema != nil {
				fallbackPKs = remoteSchema.PrimaryKeys
			}
			if ddlErr == nil && len(addedCols) > 0 {
				// If table doesn't exist yet locally and full schema was attached, auto-create it cleanly!
				if intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter); hasIntro {
					localSch, schErr := intro.GetTableSchema(ctx, evt.TableName)
					if schErr != nil {
						ddlErr = schErr
					} else if localSch == nil && remoteSchema != nil {
						_, _, _, ddlErr = e.applyRemoteTableSchemaDetailedLocked(ctx, remoteSchema)
					} else {
						_, ddlErr = e.applyRemoteAddedColumnsLocked(ctx, sourceDriver, evt.TableName, addedCols, fallbackPKs)
					}
				}
			}
		case ddlActionModifyColumns:
			var modCols []storage.ColumnSchema
			if rawCols, exists := evt.AfterData["modified_columns"]; exists && rawCols != nil {
				if b, mErr := json.Marshal(rawCols); mErr != nil {
					ddlErr = fmt.Errorf("marshal modified_columns payload for %s: %w", evt.TableName, mErr)
				} else if uErr := json.Unmarshal(b, &modCols); uErr != nil {
					ddlErr = fmt.Errorf("unmarshal modified_columns payload for %s: %w", evt.TableName, uErr)
				}
			}
			if ddlErr == nil && len(modCols) == 0 {
				ddlErr = fmt.Errorf("empty or malformed modified_columns payload for %s", evt.TableName)
			}
			var fallbackPKs []string
			if remoteSchema != nil {
				fallbackPKs = remoteSchema.PrimaryKeys
			}
			if ddlErr == nil && len(modCols) > 0 {
				if intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter); hasIntro {
					localSch, schErr := intro.GetTableSchema(ctx, evt.TableName)
					if schErr != nil {
						ddlErr = schErr
					} else if localSch == nil && remoteSchema != nil {
						_, _, _, ddlErr = e.applyRemoteTableSchemaDetailedLocked(ctx, remoteSchema)
					} else {
						_, ddlErr = e.applyRemoteModifiedColumnsLocked(ctx, sourceDriver, evt.TableName, modCols, fallbackPKs)
					}
				}
			}
		default:
			// Unknown or destructive DDL action -> never execute automatically!
			if err := e.db.MarkEventApplied(ctx, evt, "DDL_IGNORED"); err != nil {
				return err
			}
			resp.SkippedIdemp++
			return nil
		}
	}

	if ddlErr != nil {
		if storage.IsTransientDBError(ddlErr) {
			return fmt.Errorf("transient DDL error applying %s (%s): %w", evt.EventID, evt.TableName, ddlErr)
		}
		if !quarantineOnError {
			return ddlErr
		}
		dlqPayload := evt
		dlqPayload.ReceivedFrom = fromNodeID
		dlqRec := model.DLQRecord{
			DLQID:      e.dlqRecordID(evt.EventID),
			EventID:    evt.EventID,
			TableName:  evt.TableName,
			PKValue:    evt.PKValue,
			Payload:    dlqPayload,
			ErrorMsg:   ddlErr.Error(),
			RetryCount: 0,
			Status:     "PENDING",
			CreatedAt:  time.Now(),
		}
		if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
			return fmt.Errorf("persist DDL DLQ record for %s failed: %w", evt.EventID, dlqErr)
		}
		if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
			return fmt.Errorf("mark DDL DLQ event %s failed: %w", evt.EventID, markErr)
		}
		resp.DLQCount++
		return nil
	}

	// Atomically record DDL_APPLIED AND relay onward across the tree/graph in ONE transaction under outboxWriteTracker!
	var relayed *model.SyncEvent
	inEdgeID := incomingEdgeFromContext(ctx)
	if inEdgeID == "" {
		inEdgeID = evt.EdgeID
	}
	shouldRelayDDL := false
	if cfg != nil && cfg.IsGraphMode() {
		shouldRelayDDL = e.needsRelayForGraph(cfg, inEdgeID, fromNodeID, evt)
	} else if cfg != nil && cfg.Topology != nil {
		shouldRelayDDL = e.needsRelayEvent(cfg.Topology, fromNodeID, nil, evt)
	}
	if shouldRelayDDL {
		rCopy := evt
		rCopy.SeqID = 0
		rCopy.ReceivedFrom = fromNodeID
		if cfg != nil && cfg.IsGraphMode() {
			rCopy.SourceEdgeID = inEdgeID
			rCopy.EdgeID = ""
		}
		rCopy.Hops = append(append([]string(nil), evt.Hops...), e.nodeID)
		relayed = &rCopy
	}

	commitDDL := func() error {
		if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
			if _, bErr := batchDB.ApplyRemoteBatchTx(ctx, []storage.BatchApplyItem{{
				Event:       evt,
				Action:      "DDL_APPLIED",
				ApplyStatus: "DDL_APPLIED",
				RelayEvent:  relayed,
			}}); bErr != nil {
				return bErr
			}
			if relayed != nil && relayed.SeqID > 0 {
				e.outboxRing.Push(*relayed)
			}
			return nil
		}
		if err := e.db.MarkEventApplied(ctx, evt, "DDL_APPLIED"); err != nil {
			return err
		}
		if relayed != nil {
			if _, err := e.db.AppendOutbox(ctx, relayed); err != nil {
				return fmt.Errorf("relay DDL event %s failed: %w", evt.EventID, err)
			}
			e.outboxRing.Push(*relayed)
		}
		return nil
	}
	if relayed != nil {
		if err := e.withOutboxWrite(commitDDL); err != nil {
			return err
		}
		resp.Applied++
		resp.Relayed++
		unlock()
		e.fireOutboxHook(*relayed)
	} else {
		if err := commitDDL(); err != nil {
			return err
		}
		resp.Applied++
	}
	return nil
}

func toGenericMap(v any) map[string]any {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return m
}

func toGenericSlice(v any) []any {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var s []any
	_ = json.Unmarshal(b, &s)
	return s
}
