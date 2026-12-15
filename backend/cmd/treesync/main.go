package main

import (
	"context"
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
	case "demo":
		if err := runDemo(os.Args[2:]); err != nil {
			log.Printf("[TreeSync] Demo exited with error: %v", err)
			os.Exit(1)
		}
	case "serve":
		if err := runServe(os.Args[2:]); err != nil {
			log.Printf("[TreeSync] Server exited with error: %v", err)
			os.Exit(1)
		}
	case "binlog-handoff":
		if err := runBinlogHandoff(os.Args[2:]); err != nil {
			log.Printf("[TreeSync] Binlog handoff: %v", err)
			os.Exit(1)
		}
	case "init-db":
		runInitDB(os.Args[2:])
	case "bastion":
		runBastion(os.Args[2:])
	case "version":
		fmt.Printf("TreeSync %s — Lightweight Multi-Tier Hierarchical Database Sync Engine\n", version.Version)
	default:
		printUsage()
		os.Exit(1)
	}
}

func runBastion(args []string) {
	fs := flag.NewFlagSet("bastion", flag.ExitOnError)
	listen := fs.String("listen", ":2222", "SSH bastion listen address")
	user := fs.String("user", "jumpuser", "SSH username")
	pass := fs.String("pass", "jump-pass-2026", "SSH password")
	allowTargets := fs.String("allow-targets", "", "Optional comma-separated direct-tcpip target allowlist (e.g. '10.10.1.10:27310,group-hq:*')")
	_ = fs.Parse(args)

	var allowlist []string
	for _, part := range strings.Split(*allowTargets, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			allowlist = append(allowlist, trimmed)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := transport.ServeSSHBastionWithOptions(ctx, *listen, *user, *pass, transport.BastionServerOptions{
		AllowedTargets: allowlist,
	}); err != nil {
		log.Fatalf("[TreeSync Bastion] error: %v", err)
	}
}

func printUsage() {
	fmt.Println(`TreeSync — Multi-Tier Hierarchical Database Bidirectional Sync Engine

Usage:
  treesync demo     [--port 8080] [--data-dir ./demo-data]
                    Launch a full 6-node hierarchical cluster (Group -> 2 Branches -> 3 Stations)
                    with 6 independent databases, real HTTP/WS links, asymmetric firewall enforcement,
                    and the Control Plane REST API server (deploy frontend independently).

  treesync serve    --config ./node.yaml [--check-config | --init-binlog-recovery-watermark]
                    Run a production TreeSync node agent against MySQL (5.6~9.x), MariaDB (10.2+),
                    PostgreSQL (10+), or SQLite. --check-config validates startup configuration and exits.
                    --init-binlog-recovery-watermark provisions the configured local file and exits.

  treesync binlog-handoff --config source.yaml --replacement-config replacement.yaml --replacement-uuid UUID
                    Record and verify offline MySQL handoff prerequisites.
                    Add --replacement-log FILE to stage a position or --commit to install it.
                    Use --config source.yaml --abort before starting the checkpoint write.

  treesync init-db  [--config ./node.yaml] [--driver mysql|mysql56|mariadb|postgres] [--meta-db treesync_meta] [--print-sql] [--with-triggers]
                    Initialize the dedicated metadata database/schema (if configured) and all 13 _sync_*
                    sidecar tables with full Chinese table/column comments, or export DDL SQL for DBA review.

  treesync version`)
}

func runInitDB(args []string) {
	fs := flag.NewFlagSet("init-db", flag.ExitOnError)
	cfgPath := fs.String("config", "", "Path to YAML node config file (optional when --print-sql is set)")
	driverFlag := fs.String("driver", "", "SQL dialect for --print-sql: mysql, mysql56, mariadb, postgres (default mysql)")
	metaDBFlag := fs.String("meta-db", "", "Dedicated metadata database/schema name override (e.g. treesync_meta)")
	printSQL := fs.Bool("print-sql", false, "Print full initialization DDL SQL to stdout without connecting to DB")
	withTriggers := fs.Bool("with-triggers", false, "Also install CDC triggers for enabled rules in --config")
	_ = fs.Parse(args)

	metaDB := strings.TrimSpace(*metaDBFlag)
	dialect := strings.ToLower(strings.TrimSpace(*driverFlag))
	var (
		fc         *server.NodeFileConfig
		clusterCfg *model.ClusterConfig
	)

	if *cfgPath != "" {
		loadedFC, loadedCluster, err := server.LoadNodeFileConfig(*cfgPath)
		if err != nil {
			log.Fatalf("[TreeSync init-db] Failed to load config: %v", err)
		}
		fc = loadedFC
		clusterCfg = loadedCluster
		if me, ok := clusterCfg.Topology.Get(fc.NodeID); ok {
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
			log.Fatalf("[TreeSync init-db] Unsupported --driver %q for --print-sql (supported: mysql, mysql56, mariadb, postgres)", dialect)
		}
		if err != nil {
			log.Fatalf("[TreeSync init-db] Invalid meta_db: %v", err)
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
				fmt.Printf("-- 最小权限授权示例（PostgreSQL，业务 schema 默认 public，边车 schema 为 %s）：\n", metaDB)
				fmt.Printf("-- GRANT USAGE ON SCHEMA public TO treesync;\n")
				fmt.Printf("-- GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;\n")
				fmt.Printf("-- GRANT ALL PRIVILEGES ON SCHEMA \"%s\" TO treesync;\n", metaDB)
				fmt.Printf("-- GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA \"%s\" TO treesync;\n", metaDB)
				fmt.Printf("-- GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA \"%s\" TO treesync;\n", metaDB)
			} else {
				fmt.Printf("-- 最小权限授权示例（MySQL/MariaDB，业务库按需替换 your_biz_db，边车库为 %s）：\n", metaDB)
				fmt.Printf("-- GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER ON your_biz_db.* TO 'treesync'@'%%';\n")
				fmt.Printf("-- GRANT ALL PRIVILEGES ON `%s`.* TO 'treesync'@'%%';\n", metaDB)
				fmt.Println("-- FLUSH PRIVILEGES;")
			}
		}
		return
	}

	if *cfgPath == "" || fc == nil || clusterCfg == nil {
		log.Fatal("[TreeSync init-db] --config is required when executing against a database (or use --print-sql to export DDL)")
	}
	me, _ := clusterCfg.Topology.Get(fc.NodeID)
	if metaDB == "" {
		metaDB = strings.TrimSpace(me.DB.MetaDB)
	}

	db, err := storage.OpenAdapterWithConfig(me.DB.Driver, me.DB.DSN, me.DB.Schema, metaDB)
	if err != nil {
		log.Fatalf("[TreeSync init-db] Failed to connect DB (%s): %v", me.DB.Driver, err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := db.InitSystemTables(ctx); err != nil {
		log.Fatalf("[TreeSync init-db] Failed to initialize system tables: %v", err)
	}

	targetDesc := "co-located in business DB"
	if metaDB != "" {
		targetDesc = fmt.Sprintf("dedicated meta_db=%q", metaDB)
	}
	log.Printf("[TreeSync init-db] Initialized all 13 _sync_* sidecar tables with comments (%s, driver=%s)", targetDesc, me.DB.Driver)

	if *withTriggers && len(clusterCfg.Rules) > 0 {
		capPlugin := cdc.Create(me.DB.CaptureMode)
		if err := capPlugin.Configure(ctx, db, clusterCfg.Rules); err != nil {
			log.Fatalf("[TreeSync init-db] Failed to install CDC triggers: %v", err)
		}
		log.Printf("[TreeSync init-db] Installed CDC triggers for enabled rules (%d rules checked)", len(clusterCfg.Rules))
	}
}

func runDemo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	port := fs.Int("port", 8080, "Control Plane REST API HTTP port")
	dataDir := fs.String("data-dir", "", "Directory to store the 6 independent node databases (temp dir if empty)")
	_ = fs.Parse(args)

	mgr, err := cluster.NewDemoClusterManager(*dataDir, "treesync-demo-secret", 0)
	if err != nil {
		return fmt.Errorf("failed to boot demo cluster: %w", err)
	}
	defer mgr.Close()

	log.Printf("[TreeSync] 6-node hierarchical cluster started successfully:")
	for _, n := range mgr.Config().Topology.AllSorted() {
		log.Printf("  - L%d %-12s %-28s endpoint=%s transport=%s", n.Level, n.ID, n.Name, n.Endpoint, n.TransportMode)
	}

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
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", "", "Path to YAML node config file")
	checkConfig := fs.Bool("check-config", false, "Validate the configuration and TLS files without starting the service")
	initWatermark := fs.Bool("init-binlog-recovery-watermark", false, "Create the configured recovery watermark file once and exit")
	_ = fs.Parse(args)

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
	me, _ := clusterCfg.Topology.Get(fc.NodeID)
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
		if updatedMe, ok := activeCfg.Topology.Get(fc.NodeID); ok {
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

	// If this node acts as root Control Plane and restored a newer config version, align reachable descendants on boot
	// (strictly gated on IsLeader() so an Active-Standby warm standby never initiates config propagation).
	if (fc.ConsoleAddr != "" || me.Level == 0) && restored {
		go func() {
			select {
			case <-time.After(1500 * time.Millisecond):
				if !agent.IsLeader() {
					return
				}
				if errs := agent.PropagateConfigDown(ctx, eng.Config()); len(errs) > 0 {
					log.Printf("[TreeSync] Startup config propagation warnings: %v", errs)
				} else {
					log.Printf("[TreeSync] Startup config v%d synchronized to all reachable descendants", eng.Config().Version)
				}
			case <-ctx.Done():
			}
		}()
	}

	if fc.ConsoleAddr != "" {
		if fc.ConsoleToken != "" || fc.ConsoleReadOnlyToken != "" {
			log.Printf("[TreeSync Auth] WARN: console_token / console_readonly_token 已废弃并被忽略，控制台现已切换为边车库账号密码登录（仅保留 console_metrics_token 供 Prometheus 采集 /metrics）")
		}
		srv := console.NewServerWithOptions(mgr, console.ServerOptions{
			DefaultAdminUsername: fc.ConsoleAdminUsername,
			DefaultAdminPassword: fc.ConsoleAdminPassword,
			SessionTTL:           fc.ConsoleSessionTTL(),
			MetricsToken:         fc.ConsoleMetricsToken,
			AllowedOrigins:       fc.CORSAllowedOrigins,
			EnableDemoEndpoints:  fc.EnableDemoEndpoints,
			TLSConfig:            serverTLS,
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

func formatCheckConfigSummary(fc *server.NodeFileConfig, clusterCfg *model.ClusterConfig) string {
	var b strings.Builder
	b.WriteString("TreeSync startup configuration is valid")
	if fc == nil || clusterCfg == nil || clusterCfg.Topology == nil {
		return b.String()
	}
	me, ok := clusterCfg.Topology.Get(fc.NodeID)
	if !ok {
		return b.String()
	}
	captureMode := me.DB.CaptureMode
	if captureMode == "" {
		captureMode = topology.CaptureTriggerOutbox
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
