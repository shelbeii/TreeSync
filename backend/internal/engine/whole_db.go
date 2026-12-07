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
)

const (
	ddlActionCreateTable = "CREATE_TABLE"
	ddlActionAddColumns  = "ADD_COLUMNS"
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

	healed, err := healer.EnsurePendingTables(ctx, e.db)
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

// GetFKDepsCached returns the local database foreign-key dependency graph (childTable -> []parentTables), cached for schemaCacheTTL.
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
	deps, err := intro.GetForeignKeyDeps(ctx)
	if err != nil {
		return nil
	}
	e.fkCacheMu.Lock()
	e.fkDepsCache = deps
	e.fkDepsFetched = time.Now()
	e.fkCacheMu.Unlock()
	return deps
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
	for _, table := range catalog {
		if _, exists := concrete[table]; exists {
			continue
		}
		for _, wildcard := range wildcards {
			if !wildcard.MatchesTable(table) {
				continue
			}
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
			expanded := wildcard.DeepCopy()
			expanded.ID = fmt.Sprintf("%s:%s", wildcard.ID, table)
			expanded.DeclaredRuleID = wildcard.ID
			expanded.TableName = table
			expanded.PrimaryKey = primaryKey
			expanded.ExcludeTables = nil
			expanded.Normalize()
			concrete[table] = expanded
			break
		}
	}
	return concrete, wildcards, skippedNoPK
}

// seedKnownSchemasLocked snapshots currently existing synced tables so initial tables do not emit spurious DDL storms.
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
	if cfg == nil || cfg.Topology == nil {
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

// DiscoverAndSyncLocalSchema scans the local DB for newly created tables matching wildcard/AutoDiscover rules
// and newly added columns on synced tables. It installs/refreshes CDC triggers immediately and, when SyncDDL=true,
// emits database-neutral OpDDL SyncEvents into _sync_outbox so downstream/upstream peers evolve automatically!
func (e *NodeEngine) DiscoverAndSyncLocalSchema(ctx context.Context) (model.SchemaDiscoveryReport, error) {
	rep := model.SchemaDiscoveryReport{
		NodeID:       e.nodeID,
		AddedColumns: make(map[string][]string),
	}
	intro, ok := e.db.(storage.SchemaIntrospectAdapter)
	if !ok {
		rep.ActiveSyncedTables = e.ActiveSyncedTables(ctx)
		return rep, nil
	}
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return rep, nil
	}

	e.schemaDiscoverMu.Lock()
	defer e.schemaDiscoverMu.Unlock()

	tables, err := e.db.ListTables(ctx)
	if err != nil {
		return rep, err
	}
	deps, _ := intro.GetForeignKeyDeps(ctx)
	orderedTables, _ := storage.SortTablesByFKDeps(tables, deps)

	e.cfgMu.RLock()
	wildcards := make([]*rules.SyncRule, len(e.wildcardRules))
	copy(wildcards, e.wildcardRules)
	existingRules := make(map[string]*rules.SyncRule, len(e.ruleByTable))
	for k, v := range e.ruleByTable {
		existingRules[k] = v.DeepCopy()
	}
	e.cfgMu.RUnlock()

	var (
		newlyDiscoveredRules []*rules.SyncRule
		tablesNeedingTrigger []string
		skippedNoPK          []string
		autoIncWarns         []string
	)

	// 1. Detect newly created tables matching wildcard rules
	for _, tbl := range orderedTables {
		if _, known := existingRules[tbl]; known {
			continue
		}
		for _, wr := range wildcards {
			if !wr.MatchesTable(tbl) {
				continue
			}
			pks, pkErr := intro.GetTablePrimaryKeys(ctx, tbl)
			if pkErr != nil || len(pks) == 0 {
				skippedNoPK = append(skippedNoPK, tbl)
				break
			}
			expanded := wr.DeepCopy()
			expanded.ID = fmt.Sprintf("%s:%s", wr.ID, tbl)
			expanded.DeclaredRuleID = wr.ID
			expanded.TableName = tbl
			expanded.PrimaryKey = strings.Join(pks, ",")
			expanded.ExcludeTables = nil
			expanded.Normalize()

			existingRules[tbl] = expanded
			newlyDiscoveredRules = append(newlyDiscoveredRules, expanded)
			rep.DiscoveredTables = append(rep.DiscoveredTables, tbl)
			tablesNeedingTrigger = append(tablesNeedingTrigger, tbl)
			break
		}
	}

	// Register newly discovered rules before emitting DDL or configuring capture
	if len(newlyDiscoveredRules) > 0 {
		e.cfgMu.Lock()
		for _, r := range newlyDiscoveredRules {
			e.ruleByTable[r.TableName] = r
		}
		e.cfgMu.Unlock()
		e.InvalidateSchemaCache()
	}

	// 2. Compare live schemas against knownSchemas to emit safe CREATE_TABLE / ADD_COLUMNS OpDDL events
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
			// Brand-new table observed at runtime (including explicit rule tables created after node startup)!
			// Emit OpDDL BEFORE updating knownSchemas so a transient failure cleanly retries on next tick!
			if r.SyncDDL {
				if err := e.emitDDLEvent(ctx, cfg.Version, r, ddlActionCreateTable, liveSchema, nil); err != nil {
					return rep, err
				}
				rep.DDLEventsEmitted++
			}
			e.schemaMu.Lock()
			if e.knownSchemas == nil {
				e.knownSchemas = make(map[string]*storage.TableSchema)
			}
			e.knownSchemas[tbl] = liveSchema
			e.schemaMu.Unlock()
			e.InvalidateSchemaCache()
			tablesNeedingTrigger = append(tablesNeedingTrigger, tbl)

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
		if len(diff.AddedColumns) > 0 {
			// Emit OpDDL BEFORE updating knownSchemas so a transient failure never silently skips DDL broadcast!
			if r.SyncDDL {
				if err := e.emitDDLEvent(ctx, cfg.Version, r, ddlActionAddColumns, liveSchema, diff.AddedColumns); err != nil {
					return rep, err
				}
				rep.DDLEventsEmitted++
			}
			colNames := make([]string, 0, len(diff.AddedColumns))
			for _, c := range diff.AddedColumns {
				colNames = append(colNames, c.Name)
			}
			rep.AddedColumns[tbl] = colNames
			tablesNeedingTrigger = append(tablesNeedingTrigger, tbl)

			e.schemaMu.Lock()
			e.knownSchemas[tbl] = liveSchema
			e.schemaMu.Unlock()
			e.InvalidateSchemaCache()
		}
		if len(diff.UnsafeChanges) > 0 {
			log.Printf("[TreeSync SchemaWatch] node=%s table=%s skipped destructive DDL: %s", e.nodeID, tbl, strings.Join(diff.UnsafeChanges, "; "))
		}
	}

	// 3. Reconfigure capture plugin (rebuilds triggers for new tables, late-created explicit rule tables & tables with newly added columns!)
	if len(tablesNeedingTrigger) > 0 {
		allConcrete := e.ActiveRules(ctx)
		if err := e.capture.Configure(ctx, e.db, allConcrete); err != nil {
			return rep, fmt.Errorf("reconfigure capture after schema discovery on %s: %w", e.nodeID, err)
		}
	} else if healer, ok := e.capture.(cdc.PendingTriggerHealer); ok && healer.HasPendingTables() {
		if healed, err := healer.EnsurePendingTables(ctx, e.db); err != nil {
			return rep, fmt.Errorf("heal pending triggers on %s: %w", e.nodeID, err)
		} else if len(healed) > 0 {
			e.InvalidateSchemaCache()
			for _, tbl := range healed {
				rep.DiscoveredTables = append(rep.DiscoveredTables, tbl)
			}
		}
	}

	e.schemaMu.Lock()
	if len(skippedNoPK) > 0 {
		e.skippedNoPK = skippedNoPK
	}
	e.autoIncWarnTables = autoIncWarns
	e.schemaMu.Unlock()

	rep.SkippedNoPKTables = e.SkippedNoPKTables()
	rep.AutoIncWarnTables = autoIncWarns
	rep.ActiveSyncedTables = e.ActiveSyncedTables(ctx)
	return rep, nil
}

func (e *NodeEngine) emitDDLEvent(ctx context.Context, cfgVer int64, rule *rules.SyncRule, action string, schema *storage.TableSchema, addedCols []storage.ColumnSchema) error {
	schemaMap := toGenericMap(schema)
	after := map[string]any{
		"ddl_action":    action,
		"source_driver": e.db.DriverName(),
		"schema":        schemaMap,
	}
	if len(addedCols) > 0 {
		after["added_columns"] = toGenericSlice(addedCols)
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
		return fmt.Errorf("persist origin DDL event %s.%s: %w", rule.TableName, action, err)
	}
	e.fireOutboxHook(evt)
	return nil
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
		for _, stmt := range stmts {
			if err := e.db.ExecDDL(ctx, stmt); err != nil {
				return false, 0, diff, fmt.Errorf("exec DDL on %s (%s): %w", e.nodeID, stmt, err)
			}
		}
		tableCreated = true
	} else {
		for _, col := range computedDiff.AddedColumns {
			stmt, err := intro.BuildAddColumnDDL(remoteSchema.TableName, col)
			if err != nil {
				return false, colsAdded, diff, err
			}
			if err := e.db.ExecDDL(ctx, stmt); err != nil {
				return false, colsAdded, diff, fmt.Errorf("exec ADD COLUMN on %s (%s): %w", e.nodeID, stmt, err)
			}
			colsAdded++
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
	existingCols := localSchema.ColumnMap()
	added := 0
	for _, col := range cols {
		if _, exists := existingCols[strings.ToLower(col.Name)]; exists {
			continue
		}
		stmt, err := intro.BuildAddColumnDDL(tableName, col)
		if err != nil {
			return added, err
		}
		if err := e.db.ExecDDL(ctx, stmt); err != nil {
			return added, fmt.Errorf("exec ADD COLUMN %s.%s on %s: %w", tableName, col.Name, e.nodeID, err)
		}
		added++
	}
	if added > 0 {
		if err := e.ensureLocalRuleAndTriggersAfterDDL(ctx, tableName, remotePKs); err != nil {
			return added, err
		}
	}
	return added, nil
}

func (e *NodeEngine) ensureLocalRuleAndTriggersAfterDDL(ctx context.Context, tableName string, fallbackPKs []string) error {
	intro, hasIntro := e.db.(storage.SchemaIntrospectAdapter)

	e.InvalidateSchemaCache()

	// Inspect wildcard rules without holding cfgMu across DB introspection I/O.
	e.cfgMu.RLock()
	concreteRule, exists := e.ruleByTable[tableName]
	var matchedWildcard *rules.SyncRule
	if !exists {
		for _, wr := range e.wildcardRules {
			if wr.MatchesTable(tableName) {
				matchedWildcard = wr.DeepCopy()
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
			if existingRule, nowExists := e.ruleByTable[tableName]; nowExists {
				concreteRule = existingRule
				exists = true
			} else {
				e.ruleByTable[tableName] = expanded
				concreteRule = expanded
				exists = true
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
		if err := e.capture.Configure(ctx, e.db, e.ActiveRules(ctx)); err != nil {
			return fmt.Errorf("refresh capture triggers after DDL for %s: %w", tableName, err)
		}
	}
	return nil
}

// applyDDLEvent processes an incoming OpDDL SyncEvent with strict idempotency, target-dialect translation,
// trigger refresh, and multi-hop tree relay.
func (e *NodeEngine) applyDDLEvent(ctx context.Context, cfg *model.ClusterConfig, fromNodeID string, evt model.SyncEvent, resp *model.PushResponse) error {
	e.Clock().Update(evt.HLC)

	applied, err := e.db.IsEventApplied(ctx, evt.EventID)
	if err != nil {
		return err
	}
	if applied {
		resp.SkippedIdemp++
		return nil
	}

	rule, ok := e.MatchRuleTemplate(evt.TableName)
	if !ok || !rule.Enabled || !rule.SyncDDL {
		if err := e.db.MarkEventApplied(ctx, evt, "DDL_SKIPPED"); err != nil {
			return err
		}
		resp.SkippedIdemp++
		return nil
	}

	action, _ := evt.AfterData["ddl_action"].(string)
	var remoteSchema *storage.TableSchema
	var ddlErr error
	if rawSch, exists := evt.AfterData["schema"]; exists && rawSch != nil {
		remoteSchema = &storage.TableSchema{}
		if b, mErr := json.Marshal(rawSch); mErr != nil {
			ddlErr = fmt.Errorf("marshal schema payload for %s: %w", evt.TableName, mErr)
		} else if uErr := json.Unmarshal(b, remoteSchema); uErr != nil {
			ddlErr = fmt.Errorf("unmarshal schema payload for %s: %w", evt.TableName, uErr)
		}
	}

	if ddlErr == nil {
		switch action {
		case ddlActionCreateTable:
			if remoteSchema == nil || remoteSchema.TableName == "" {
				ddlErr = fmt.Errorf("invalid CREATE_TABLE DDL payload for %s", evt.TableName)
			} else {
				_, _, ddlErr = e.ApplyRemoteTableSchema(ctx, remoteSchema)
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
						_, _, ddlErr = e.ApplyRemoteTableSchema(ctx, remoteSchema)
					} else {
						_, ddlErr = e.ApplyRemoteAddedColumns(ctx, evt.TableName, addedCols, fallbackPKs)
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
		dlqPayload := evt
		dlqPayload.ReceivedFrom = fromNodeID
		dlqRec := model.DLQRecord{
			DLQID:      uuid.NewString(),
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

	// Atomically record DDL_APPLIED AND relay onward across the tree in ONE transaction under outboxWriteTracker!
	var relayed *model.SyncEvent
	if e.needsRelayEvent(cfg.Topology, fromNodeID, nil, evt) {
		rCopy := evt
		rCopy.SeqID = 0
		rCopy.ReceivedFrom = fromNodeID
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
