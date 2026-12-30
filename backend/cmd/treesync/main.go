package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/console"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
	"github.com/treesync/treesync/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "-h", "--help", "help":
		printUsage()
	case "demo":
		if err := runDemo(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Printf("[TreeSync] Demo exited with error: %v", err)
			os.Exit(1)
		}
	case "serve":
		if err := runServe(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Printf("[TreeSync] Server exited with error: %v", err)
			os.Exit(1)
		}
	case "binlog-handoff":
		if err := runBinlogHandoff(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Printf("[TreeSync] Binlog handoff: %v", err)
			os.Exit(1)
		}
	case "init-db":
		if err := runInitDB(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Printf("[TreeSync init-db] %v", err)
			os.Exit(1)
		}
	case "bastion":
		if err := runBastion(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Printf("[TreeSync Bastion] error: %v", err)
			os.Exit(1)
		}
	case "version":
		fmt.Printf("TreeSync %s — Lightweight Multi-Tier Hierarchical Database Sync Engine\n", version.Version)
	default:
		printUsage()
		os.Exit(1)
	}
}

func runBastion(args []string) error {
	fs := flag.NewFlagSet("bastion", flag.ContinueOnError)
	listen := fs.String("listen", ":2222", "SSH bastion listen address")
	user := fs.String("user", "jumpuser", "SSH username")
	pass := fs.String("pass", "", "SSH password (prefer TREESYNC_BASTION_PASSWORD env var to avoid ps/argv exposure)")
	allowTargets := fs.String("allow-targets", "", "Comma-separated direct-tcpip target allowlist (e.g. '10.10.1.10:27310,group-hq:*')")
	allowAnyTarget := fs.Bool("allow-any-target", false, "Explicitly permit forwarding to any target when --allow-targets is empty (insecure for production)")
	hostKeyPath := fs.String("host-key", "", "Optional PEM private host key file for stable SSH host key fingerprint across restarts")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(*user) == "" {
		return fmt.Errorf("--user cannot be empty")
	}

	effectivePass := *pass
	if effectivePass == "" {
		effectivePass = os.Getenv("TREESYNC_BASTION_PASSWORD")
	}
	if effectivePass == "" {
		return fmt.Errorf("bastion password is required via TREESYNC_BASTION_PASSWORD env var or --pass")
	}

	var allowlist []string
	for _, part := range strings.Split(*allowTargets, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			allowlist = append(allowlist, trimmed)
		}
	}
	if len(allowlist) == 0 && !*allowAnyTarget {
		return fmt.Errorf("--allow-targets is required to prevent open TCP relay SSRF (or pass --allow-any-target explicitly)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return transport.ServeSSHBastionWithOptions(ctx, *listen, *user, effectivePass, transport.BastionServerOptions{
		AllowedTargets: allowlist,
		HostKeyPath:    strings.TrimSpace(*hostKeyPath),
	})
}

func printUsage() {
	fmt.Println(`TreeSync — Multi-Tier Hierarchical & GraphSync Database Bidirectional Sync Engine

Usage:
  treesync demo     [--mode graph|tree] [--port 8080] [--data-dir ./demo-data]
                    Launch an embedded demo cluster: 'graph' (default: 9-node / 3-subgraph GraphSync
                    sandbox) or 'tree' (classic 6-node hierarchical cluster) with independent SQLite
                    databases, real HTTP/WS links, and the Control Plane REST API server.

  treesync serve    --config ./node.yaml [--check-config | --init-binlog-recovery-watermark]
                    Run a production TreeSync node agent against MySQL (5.6~9.x), MariaDB (10.2+),
                    PostgreSQL (10+), or SQLite. --check-config validates startup configuration and exits.
                    --init-binlog-recovery-watermark provisions the configured local file and exits.

  treesync bastion  --listen :2222 --user jumpuser --allow-targets host:port,... [--host-key key.pem]
                    Run the built-in RFC 4254 SSH direct-tcpip bastion relay (set password via
                    TREESYNC_BASTION_PASSWORD env var or --pass; pass --allow-any-target only in dev).

  treesync binlog-handoff --config source.yaml --replacement-config replacement.yaml --replacement-uuid UUID
                    Record and verify offline MySQL handoff prerequisites.
                    Add --replacement-log FILE to stage a position or --commit to install it.
                    Use --config source.yaml --abort before starting the checkpoint write.

  treesync init-db  [--config ./node.yaml] [--driver mysql|mysql56|mariadb|postgres] [--meta-db treesync_meta] [--print-sql] [--with-triggers]
                    Initialize the dedicated metadata database/schema (if configured) and all 13 _sync_*
                    sidecar tables with full Chinese table/column comments, or export DDL SQL for DBA review.

  treesync version`)
}

func runInitDB(args []string) error {
	fs := flag.NewFlagSet("init-db", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "Path to YAML node config file (optional when --print-sql is set)")
	driverFlag := fs.String("driver", "", "SQL dialect for --print-sql: mysql, mysql56, mariadb, postgres (default mysql)")
	metaDBFlag := fs.String("meta-db", "", "Dedicated metadata database/schema name override (e.g. treesync_meta)")
	printSQL := fs.Bool("print-sql", false, "Print full initialization DDL SQL to stdout without connecting to DB")
	withTriggers := fs.Bool("with-triggers", false, "Also install CDC triggers for enabled rules in --config")
	timeout := fs.Duration("timeout", 2*time.Minute, "Database initialization timeout (e.g. 2m, 5m)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	metaDB := strings.TrimSpace(*metaDBFlag)
	dialect := strings.ToLower(strings.TrimSpace(*driverFlag))
	var (
		fc         *server.NodeFileConfig
		clusterCfg *model.ClusterConfig
	)

	if *cfgPath != "" {
		loadedFC, loadedCluster, err := server.LoadNodeFileConfig(*cfgPath)
		if err != nil {
			return fmt.Errorf("failed to load config: %w", err)
		}
		fc = loadedFC
		clusterCfg = loadedCluster
		if me, ok := lookupLocalLegacyNode(clusterCfg, fc.NodeID); ok {
			if metaDB == "" {
				metaDB = strings.TrimSpace(me.DB.MetaDB)
			}
			if dialect == "" {
				dialect = strings.ToLower(strings.TrimSpace(me.DB.Driver))
			}
		}
	}
	if dialect == "" {
		dialect = "mysql"
	}

	if *timeout <= 0 {
		return fmt.Errorf("--timeout must be positive (got %s)", *timeout)
	}
	if *printSQL && *withTriggers {
		return fmt.Errorf("--with-triggers cannot be combined with --print-sql (trigger DDL depends on live table schemas; run without --print-sql to install triggers)")
	}
	if *printSQL {
		var (
			ddls []string
			err  error
		)
		switch dialect {
		case "postgres", "postgresql", "pg":
			ddls, err = storage.BuildPostgresSystemTableDDLs(metaDB)
		case "mysql56", "mysql-5.6", "mysql5.6":
			ddls, err = storage.BuildMySQLSystemTableDDLsForInfo(metaDB, storage.LegacyMySQL56ServerInfo())
		case "mysql", "mariadb":
			ddls, err = storage.BuildMySQLSystemTableDDLs(metaDB)
		default:
			return fmt.Errorf("unsupported --driver %q for --print-sql (supported: mysql, mysql56, mariadb, postgres)", dialect)
		}
		if err != nil {
			return fmt.Errorf("invalid meta_db: %w", err)
		}
		fmt.Println("-- =============================================================================")
		if metaDB != "" {
			fmt.Printf("-- TreeSync 专用元数据边车库/Schema 初始化脚本（driver = %s, meta_db = %s）\n", dialect, metaDB)
		} else {
			fmt.Printf("-- TreeSync 系统边车表初始化脚本（driver = %s，与业务库同库/同 Schema 模式）\n", dialect)
		}
		fmt.Println("-- 说明：包含全部 _sync_* 系统边车表（含 _sync_users / _sync_sessions）及完整表/列中文注释，支持重复安全执行")
		fmt.Println("-- =============================================================================")
		fmt.Println()
		for _, stmt := range ddls {
			fmt.Println(strings.TrimRight(stmt, ";") + ";")
			fmt.Println()
		}
		if metaDB != "" {
			if dialect == "postgres" || dialect == "postgresql" || dialect == "pg" {
				fmt.Printf("-- 最小权限与表属主授权示例（PostgreSQL，业务 schema 默认 public，边车 schema 为 %s）：\n", metaDB)
				fmt.Printf("-- GRANT CONNECT ON DATABASE your_biz_db TO treesync;\n")
				fmt.Printf("-- GRANT USAGE, CREATE ON SCHEMA public TO treesync;\n")
				fmt.Printf("-- GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;\n")
				fmt.Printf("-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO treesync;\n")
				fmt.Printf("-- GRANT ALL PRIVILEGES ON SCHEMA \"%s\" TO treesync;\n", metaDB)
				fmt.Printf("-- GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA \"%s\" TO treesync;\n", metaDB)
				fmt.Printf("-- GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA \"%s\" TO treesync;\n", metaDB)
				for _, sysTbl := range []string{
					"_sync_tx_marker", "_sync_raw_capture", "_sync_outbox", "_sync_applied_events",
					"_sync_row_meta", "_sync_checkpoints", "_sync_conflicts", "_sync_dlq",
					"_sync_config_store", "_sync_leader_lease", "_sync_schema_migrations",
					"_sync_users", "_sync_sessions",
				} {
					fmt.Printf("-- ALTER TABLE \"%s\".\"%s\" OWNER TO treesync;\n", metaDB, sysTbl)
				}
				fmt.Printf("-- 注：PG 中删除/重建触发器及 sync_ddl ALTER TABLE 需要业务表属主权限：GRANT <app_owner_role> TO treesync;\n")
			} else {
				fmt.Printf("-- 最小权限授权示例（MySQL/MariaDB，业务库按需替换 your_biz_db，边车库为 %s）：\n", metaDB)
				fmt.Printf("-- GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, REFERENCES, TRIGGER ON your_biz_db.* TO 'treesync'@'%%';\n")
				fmt.Printf("-- GRANT ALL PRIVILEGES ON `%s`.* TO 'treesync'@'%%';\n", metaDB)
				fmt.Println("-- FLUSH PRIVILEGES;")
			}
		}
		return nil
	}

	if *cfgPath == "" || fc == nil || clusterCfg == nil {
		return fmt.Errorf("--config is required when executing against a database (or use --print-sql to export DDL)")
	}
	me, ok := lookupLocalLegacyNode(clusterCfg, fc.NodeID)
	if !ok {
		return fmt.Errorf("node_id %q not found in config", fc.NodeID)
	}
	if metaDB == "" {
		metaDB = strings.TrimSpace(me.DB.MetaDB)
	}

	db, err := storage.OpenAdapterWithConfig(me.DB.Driver, me.DB.DSN, me.DB.Schema, metaDB)
	if err != nil {
		return fmt.Errorf("failed to connect DB (%s): %w", me.DB.Driver, err)
	}
	defer db.Close()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(sigCtx, *timeout)
	defer cancel()

	if err := db.InitSystemTables(ctx); err != nil {
		return fmt.Errorf("failed to initialize system tables: %w", err)
	}

	targetDesc := "co-located in business DB"
	if metaDB != "" {
		targetDesc = fmt.Sprintf("dedicated meta_db=%q", metaDB)
	}
	log.Printf("[TreeSync init-db] Initialized all 13 _sync_* sidecar tables with comments (%s, driver=%s)", targetDesc, me.DB.Driver)

	if *withTriggers {
		if me.DB.CaptureMode != "" && me.DB.CaptureMode != topology.CaptureTriggerOutbox {
			log.Printf("[TreeSync init-db] Skipping --with-triggers because capture_mode=%q (zero-trigger mode)", me.DB.CaptureMode)
			return nil
		}
		var triggerRules []*rules.SyncRule
		seen := make(map[string]bool)
		allTables, listErr := db.ListTables(ctx)
		intro, hasIntro := db.(storage.SchemaIntrospectAdapter)
		resolvePK := func(tbl, configuredPK string) string {
			if configuredPK != "" {
				return configuredPK
			}
			if hasIntro {
				if sch, err := intro.GetTableSchema(ctx, tbl); err == nil && sch != nil && len(sch.PrimaryKeys) > 0 {
					return strings.Join(sch.PrimaryKeys, ",")
				}
			}
			return ""
		}
		if clusterCfg.IsGraphMode() && clusterCfg.Graph != nil {
			for _, outView := range clusterCfg.Graph.LogicalOutEdges(fc.NodeID) {
				if outView.Edge == nil || !outView.Edge.Enabled {
					continue
				}
				for _, er := range rules.ResolveEffectiveEdgeRules(outView.Edge, clusterCfg.RuleTemplates, clusterCfg.EdgeBindings) {
					if er == nil || !er.Enabled {
						continue
					}
					if !er.IsWildcard() {
						if !seen[er.SourceTable] {
							if pk := resolvePK(er.SourceTable, er.PrimaryKey); pk != "" {
								seen[er.SourceTable] = true
								triggerRules = append(triggerRules, er.ToSyncRule(er.SourceTable, pk))
							} else {
								log.Printf("[TreeSync init-db] WARN: skipping table %q (could not resolve primary key)", er.SourceTable)
							}
						}
					} else {
						if listErr != nil {
							return fmt.Errorf("list tables for wildcard rule %q: %w", er.SourceTable, listErr)
						}
						for _, tbl := range allTables {
							if !seen[tbl] && er.MatchesSourceTable(tbl) {
								if pk := resolvePK(tbl, er.PrimaryKey); pk != "" {
									seen[tbl] = true
									triggerRules = append(triggerRules, er.ToSyncRule(tbl, pk))
								}
							}
						}
					}
				}
			}
		} else {
			// Expand wildcard rules & auto-resolve missing PKs in Tree mode too (matching Graph branch).
			for _, r := range clusterCfg.Rules {
				if r == nil || !r.Enabled {
					continue
				}
				if !r.IsWildcard() {
					if !seen[r.TableName] {
						if pk := resolvePK(r.TableName, r.PrimaryKey); pk != "" {
							seen[r.TableName] = true
							cp := r.DeepCopy()
							cp.PrimaryKey = pk
							triggerRules = append(triggerRules, cp)
						} else {
							log.Printf("[TreeSync init-db] WARN: skipping table %q (could not resolve primary key)", r.TableName)
						}
					}
				} else {
					if listErr != nil {
						return fmt.Errorf("list tables for wildcard rule %q: %w", r.TableName, listErr)
					}
					for _, tbl := range allTables {
						if !seen[tbl] && r.MatchesTable(tbl) {
							if pk := resolvePK(tbl, r.PrimaryKey); pk != "" {
								seen[tbl] = true
								cp := r.DeepCopy()
								cp.TableName = tbl
								cp.PrimaryKey = pk
								triggerRules = append(triggerRules, cp)
							}
						}
					}
				}
			}
		}
		if len(triggerRules) > 0 {
			capPlugin := cdc.Create(topology.CaptureTriggerOutbox)
			if err := capPlugin.Configure(ctx, db, triggerRules); err != nil {
				return fmt.Errorf("failed to install CDC triggers: %w", err)
			}
			log.Printf("[TreeSync init-db] Installed CDC triggers for enabled rules (%d tables)", len(triggerRules))
		}
	}
	return nil
}

func runDemo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	port := fs.Int("port", 8080, "Control Plane REST API HTTP port")
	dataDir := fs.String("data-dir", "", "Directory to store independent node databases (temp dir if empty)")
	mode := fs.String("mode", "graph", "Demo topology mode: 'graph' (multi-subgraph free-form canvas) or 'tree' (classic 6-node tree)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if *port < 1 || *port > 65535 {
		return fmt.Errorf("invalid --port %d (must be 1..65535)", *port)
	}
	normMode := strings.ToLower(strings.TrimSpace(*mode))
	if normMode != "graph" && normMode != "tree" {
		return fmt.Errorf("invalid --mode %q (expected 'graph' or 'tree')", *mode)
	}

	var (
		mgr *cluster.Manager
		err error
	)
	if normMode == "tree" {
		mgr, err = cluster.NewDemoClusterManager(*dataDir, "treesync-demo-secret", 0)
		if err != nil {
			return fmt.Errorf("failed to boot tree demo cluster: %w", err)
		}
		log.Printf("[TreeSync] 6-node hierarchical tree cluster started successfully:")
		for _, n := range mgr.Config().Topology.AllSorted() {
			log.Printf("  - L%d %-12s %-28s endpoint=%s transport=%s", n.Level, n.ID, n.Name, n.Endpoint, n.TransportMode)
		}
	} else {
		mgr, err = cluster.NewGraphDemoClusterManager(*dataDir, "treesync-demo-secret", 0)
		if err != nil {
			return fmt.Errorf("failed to boot graph demo cluster: %w", err)
		}
		log.Printf("[TreeSync GraphSync] 9-node / 3-subgraph free-form topology cluster started successfully:")
		for _, n := range mgr.Config().Graph.AllNodesSorted() {
			log.Printf("  - [%-16s] %-14s %-22s priority=%-3d endpoint=%s", n.GroupID, n.ID, n.Name, n.Priority, n.Endpoint)
		}
	}
	defer mgr.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := console.NewServerWithOptions(mgr, console.ServerOptions{
		DefaultAdminUsername: console.DefaultAdminUsername,
		DefaultAdminPassword: console.DefaultAdminPassword,
		EnableDemoEndpoints:  true,
	})
	addr := fmt.Sprintf(":%d", *port)
	log.Printf("[TreeSync] Control Plane API server listening on http://127.0.0.1%s (account login enabled, default admin: %s / %s)",
		addr, console.DefaultAdminUsername, console.DefaultAdminPassword)
	if err := srv.ListenAndServe(ctx, addr); err != nil {
		return fmt.Errorf("control plane API server error: %w", err)
	}
	return nil
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	cfgPath := fs.String("config", "", "Path to YAML node config file")
	checkConfig := fs.Bool("check-config", false, "Validate the configuration and TLS files without starting the service")
	initWatermark := fs.Bool("init-binlog-recovery-watermark", false, "Create the configured recovery watermark file once and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	if *cfgPath == "" {
		return fmt.Errorf("--config is required for `treesync serve`")
	}

	fc, clusterCfg, err := server.LoadNodeFileConfig(*cfgPath)
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}
	serverTLS, clientTLS, err := fc.TLS.BuildTLSConfigs()
	if err != nil {
		return fmt.Errorf("invalid TLS config: %w", err)
	}
	if *initWatermark {
		if *checkConfig || fc.BinlogRecoveryWatermarkPath == "" {
			return fmt.Errorf("--init-binlog-recovery-watermark requires binlog_recovery_watermark_path and cannot be combined with --check-config")
		}
		if err := cdc.InitializeBinlogRecoveryWatermark(context.Background(), fc.BinlogRecoveryWatermarkPath, fc.NodeID); err != nil {
			return err
		}
		fmt.Printf("TreeSync provisioned binlog recovery watermark for %s\n", fc.NodeID)
		return nil
	}
	if *checkConfig {
		fmt.Println(formatCheckConfigSummary(fc, clusterCfg))
		return nil
	}
	me, ok := lookupLocalLegacyNode(clusterCfg, fc.NodeID)
	if !ok {
		return fmt.Errorf("node_id %q not found in topology/graph", fc.NodeID)
	}
	// Restored topology may contain the former database address. Both SQL
	// pools must use the local startup configuration selected for this run.
	poolConfig := me.DB
	if fc.Tuning.AdminWriteAllowLegacy {
		log.Printf("[TreeSync] node=%s accepts legacy management signatures during rolling upgrade", fc.NodeID)
	}

	// Register OS shutdown signals BEFORE DB startup retry loop so SIGTERM/SIGINT exits immediately.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var watermark *cdc.BinlogRecoveryWatermark
	if fc.BinlogRecoveryWatermarkPath != "" {
		watermark, err = cdc.OpenBinlogRecoveryWatermark(ctx, fc.BinlogRecoveryWatermarkPath, fc.NodeID)
		if err != nil {
			return err
		}
		defer watermark.Close()
		if err := watermark.CheckCaptureAllowed(ctx); err != nil {
			return err
		}
	}

	var db storage.DBAdapter
	for attempt := 1; attempt <= 30; attempt++ {
		if ctx.Err() != nil {
			return fmt.Errorf("startup cancelled while waiting for DB")
		}
		db, err = storage.OpenAdapterWithAdapterOptions(me.DB.Driver, storage.AdapterOptions{
			DSN:          me.DB.DSN,
			BizSchema:    me.DB.Schema,
			MetaDB:       me.DB.MetaDB,
			MaxOpenConns: fc.Tuning.DBMaxOpenConns,
			MaxIdleConns: fc.Tuning.DBMaxIdleConns,
		})
		if err == nil {
			break
		}
		log.Printf("[TreeSync] Waiting for DB (%s) attempt %d/30: %v", me.DB.Driver, attempt, err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("startup cancelled while waiting for DB")
		case <-time.After(2 * time.Second):
		}
	}
	if err != nil {
		return fmt.Errorf("failed to connect DB (%s) after retries: %w", me.DB.Driver, err)
	}
	defer db.Close()

	switch typed := db.(type) {
	case *storage.MySQLAdapter:
		si := typed.ServerInfo()
		log.Printf("[TreeSync] Connected %s %s (json_object=%v upsert_row_alias=%v large_prefix=%v show_binary_log_status=%v)",
			si.Flavor, si.RawVersion, si.SupportsJSONObject, si.SupportsUpsertRowAlias, si.SupportsLargePrefix, si.UseShowBinaryLogStatus)
	case *storage.PostgresAdapter:
		si := typed.ServerInfo()
		log.Printf("[TreeSync] Connected PostgreSQL %d.%d (schema=%s meta_schema=%s execute_function=%v)",
			si.Major, si.Minor, typed.BizSchema(), typed.MetaSchema(), si.UseExecuteFunction)
	}

	// Restore any higher-version persisted cluster config from local DB (survives restarts after UI edits)
	activeCfg, restored := engine.ResolveStartupConfig(ctx, fc.NodeID, db, clusterCfg)
	if restored {
		log.Printf("[TreeSync] Restored persisted cluster config v%d from database (supersedes YAML v%d)", activeCfg.Version, clusterCfg.Version)
		if updatedMe, ok := lookupLocalLegacyNode(activeCfg, fc.NodeID); ok {
			me = updatedMe
		}
	}

	var eng *engine.NodeEngine
	if watermark != nil {
		if me.DB.CaptureMode != topology.CaptureMySQLBinlog {
			return fmt.Errorf("stored config must use mysql_binlog with a binlog recovery watermark")
		}
		eng, err = engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, fc.NodeID, db, activeCfg, watermark, fc.MySQLBinlogGTIDEventKeys)
	} else {
		eng, err = engine.NewNodeEngineWithOptions(ctx, fc.NodeID, db, me.DB.CaptureMode, activeCfg, fc.Tuning.EnableLeaderLease)
	}
	if err != nil {
		return fmt.Errorf("failed to init NodeEngine: %w", err)
	}
	defer eng.Close()
	agent := server.NewNodeAgent(eng, fc.ClusterSecret, fc.EnforceFirewall, fc.SyncInterval())

	// In HA Active-Standby mode on MySQL/MariaDB/PostgreSQL, dedicate an isolated 2-connection pool
	// exclusively for leader lease heartbeats and /readyz checks so business-pool saturation cannot
	// trigger false lease timeouts or split-brain failovers.
	driverLower := strings.ToLower(strings.TrimSpace(poolConfig.Driver))
	if fc.Tuning.EnableLeaderLease && (driverLower == "mysql" || driverLower == "mariadb" || driverLower == "postgres" || driverLower == "postgresql" || driverLower == "pg") {
		if leaseDB, lErr := storage.OpenAdapterWithAdapterOptions(poolConfig.Driver, storage.AdapterOptions{
			DSN:          poolConfig.DSN,
			BizSchema:    poolConfig.Schema,
			MetaDB:       poolConfig.MetaDB,
			MaxOpenConns: 2,
			MaxIdleConns: 2,
		}); lErr == nil {
			defer leaseDB.Close()
			agent.SetLeaseDB(leaseDB)
			log.Printf("[TreeSync HA] Dedicated 2-conn leader lease DB pool enabled for %s (%s)", fc.NodeID, poolConfig.Driver)
		} else {
			log.Printf("[TreeSync HA] WARN: failed to open dedicated lease DB pool (falling back to main pool): %v", lErr)
		}
	}

	agent.SetTuning(fc.Tuning)
	if fc.PreviousClusterSecret != "" {
		agent.SetPreviousSecret(fc.PreviousClusterSecret)
	}
	if fc.TLS.VerifyPeerIdentity {
		agent.SetVerifyPeerIdentity(true)
	}
	if serverTLS != nil || clientTLS != nil {
		agent.SetTLSConfig(serverTLS, clientTLS)
	}
	boundAddr, err := agent.ListenAndServe(fc.ListenAddr)
	if err != nil {
		return fmt.Errorf("failed to start data-plane listener on %s: %w", fc.ListenAddr, err)
	}
	defer agent.Stop()

	metaDesc := "<business_db>"
	if me.DB.MetaDB != "" {
		metaDesc = me.DB.MetaDB
	}
	log.Printf("[TreeSync %s] Node %q (L%d %s) data plane listening on %s (driver=%s meta_db=%s capture=%s config_v=%d tls=%v)",
		version.Version, me.ID, me.Level, me.Name, boundAddr, me.DB.Driver, metaDesc, me.DB.CaptureMode, activeCfg.Version, fc.TLS.Enabled)

	mgr := cluster.NewStandaloneManager(agent, activeCfg)
	defer mgr.Close()

	// If this node acts as root Control Plane and restored a newer config version, align reachable peers on boot
	// (strictly gated on IsLeader() AND in Graph mode strictly gated on ControlPlaneNodeID == fc.NodeID).
	shouldStartupPropagate := restored && ((activeCfg.IsGraphMode() && activeCfg.Graph != nil && activeCfg.Graph.ControlPlaneNodeID == fc.NodeID) ||
		(!activeCfg.IsGraphMode() && (fc.ConsoleAddr != "" || me.Level == 0)))
	if shouldStartupPropagate {
		propParentCtx, cancelProp := context.WithCancel(ctx)
		startupPropDone := make(chan struct{})
		defer func() { <-startupPropDone }()
		defer cancelProp()
		go func() {
			defer close(startupPropDone)
			timer := time.NewTimer(1500 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				if !agent.IsLeader() {
					return
				}
				propCtx, propCancel := context.WithTimeout(propParentCtx, 15*time.Second)
				defer propCancel()
				cur := eng.Config()
				if cur != nil && cur.IsGraphMode() {
					if errs, _ := agent.PropagateGraphConfigWithReceipts(propCtx, cur); len(errs) > 0 {
						log.Printf("[TreeSync GraphSync] Startup config propagation warnings: %v", errs)
					} else {
						log.Printf("[TreeSync GraphSync] Startup config v%d synchronized to all reachable graph nodes", cur.Version)
					}
					return
				}
				if errs := agent.PropagateConfigDown(propCtx, cur); len(errs) > 0 {
					log.Printf("[TreeSync] Startup config propagation warnings: %v", errs)
				} else {
					log.Printf("[TreeSync] Startup config v%d synchronized to all reachable descendants", cur.Version)
				}
			case <-propParentCtx.Done():
			}
		}()
	}

	if fc.ConsoleAddr != "" {
		if fc.ConsoleToken != "" || fc.ConsoleReadOnlyToken != "" {
			log.Printf("[TreeSync Auth] WARN: console_token / console_readonly_token 已废弃并被忽略，控制台现已切换为边车库账号密码登录（仅保留 console_metrics_token 供 Prometheus 采集 /metrics）")
		}
		consoleTLS := serverTLS
		if consoleTLS != nil {
			if fc.TLS.ConsoleClientAuth && !fc.TLS.ClientAuth {
				consoleTLS = consoleTLS.Clone()
				consoleTLS.ClientAuth = tls.RequireAndVerifyClientCert
			} else if fc.TLS.ClientAuth && !fc.TLS.ConsoleClientAuth {
				consoleTLS = consoleTLS.Clone()
				consoleTLS.ClientAuth = tls.NoClientCert
			}
		}
		srv := console.NewServerWithOptions(mgr, console.ServerOptions{
			DefaultAdminUsername: fc.ConsoleAdminUsername,
			DefaultAdminPassword: fc.ConsoleAdminPassword,
			SessionTTL:           fc.ConsoleSessionTTL(),
			MetricsToken:         fc.ConsoleMetricsToken,
			AllowedOrigins:       fc.CORSAllowedOrigins,
			EnableDemoEndpoints:  fc.EnableDemoEndpoints,
			TLSConfig:            consoleTLS,
		})
		scheme := "http"
		if serverTLS != nil {
			scheme = "https"
		}
		log.Printf("[TreeSync %s] Control Plane REST API listening on %s://%s (auth=account metrics_token=%v demo_endpoints=%v)",
			version.Version, scheme, fc.ConsoleAddr, fc.ConsoleMetricsToken != "", fc.EnableDemoEndpoints)
		if err := srv.ListenAndServe(ctx, fc.ConsoleAddr); err != nil {
			return fmt.Errorf("control plane API server error: %w", err)
		}
	} else {
		<-ctx.Done()
	}
	return nil
}

func lookupLocalLegacyNode(cfg *model.ClusterConfig, nodeID string) (*topology.Node, bool) {
	if cfg == nil {
		return nil, false
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		if gn, ok := cfg.Graph.GetNode(nodeID); ok && gn != nil {
			return gn.ToLegacyNode(), true
		}
		return nil, false
	}
	if cfg.Topology != nil {
		return cfg.Topology.Get(nodeID)
	}
	return nil, false
}

func formatCheckConfigSummary(fc *server.NodeFileConfig, clusterCfg *model.ClusterConfig) string {
	var b strings.Builder
	b.WriteString("TreeSync startup configuration is valid")
	if fc == nil || clusterCfg == nil {
		return b.String()
	}
	me, ok := lookupLocalLegacyNode(clusterCfg, fc.NodeID)
	if !ok {
		return b.String()
	}
	captureMode := me.DB.CaptureMode
	if captureMode == "" {
		captureMode = topology.CaptureTriggerOutbox
	}
	if clusterCfg.IsGraphMode() && clusterCfg.Graph != nil {
		fmt.Fprintf(&b, "\n  mode=graph node=%s driver=%s capture_mode=%s config_v=%d graph_nodes=%d graph_edges=%d templates=%d leader_lease=%v",
			fc.NodeID, me.DB.Driver, captureMode, clusterCfg.Version,
			len(clusterCfg.Graph.Nodes), len(clusterCfg.Graph.Edges), len(clusterCfg.RuleTemplates), fc.Tuning.EnableLeaderLease)
		return b.String()
	}
	ignoreExtraCount := 0
	for _, r := range clusterCfg.Rules {
		if r != nil && r.Enabled && (r.SchemaMismatchPolicy == "" || r.SchemaMismatchPolicy == rules.SchemaIgnoreExtraCols) {
			ignoreExtraCount++
		}
	}
	fmt.Fprintf(&b, "\n  node=%s driver=%s capture_mode=%s config_v=%d rules=%d leader_lease=%v",
		fc.NodeID, me.DB.Driver, captureMode, clusterCfg.Version, len(clusterCfg.Rules), fc.Tuning.EnableLeaderLease)
	if !fc.Tuning.EnableLeaderLease {
		b.WriteString("\n  note: tuning.enable_leader_lease=false (ensure old process exits completely before starting new process during deploy)")
	}
	if ignoreExtraCount > 0 {
		fmt.Fprintf(&b, "\n  note: %d enabled rule(s) use IGNORE_EXTRA_COLS (roll out ADD COLUMN + /api/v1/schema/discover across all nodes before writing new columns)", ignoreExtraCount)
	}
	if len(clusterCfg.Rules) == 0 && captureMode == topology.CaptureTriggerOutbox {
		b.WriteString("\n  note: YAML declares rules=[] (persisted DB config will be restored on boot; raw capture draining pauses until rules are active)")
	}
	return b.String()
}
