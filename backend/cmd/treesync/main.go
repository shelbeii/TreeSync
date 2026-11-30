package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/console"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/transport"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "demo":
		runDemo(os.Args[2:])
	case "serve":
		runServe(os.Args[2:])
	case "bastion":
		runBastion(os.Args[2:])
	case "version":
		fmt.Println("TreeSync v1.0.0 — Lightweight Multi-Tier Hierarchical Database Sync Engine")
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
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := transport.ServeSSHBastion(ctx, *listen, *user, *pass); err != nil {
		log.Fatalf("[TreeSync Bastion] error: %v", err)
	}
}

func printUsage() {
	fmt.Println(`TreeSync — Multi-Tier Hierarchical Database Bidirectional Sync Engine

Usage:
  treesync demo  [--port 8080] [--data-dir ./demo-data]
                 Launch a full 6-node hierarchical cluster (Group -> 2 Branches -> 3 Stations)
                 with 6 independent databases, real HTTP/WS links, asymmetric firewall enforcement,
                 and the Control Plane REST API server (deploy frontend independently).

  treesync serve --config ./node.yaml
                 Run a production TreeSync node agent against MySQL 8.0 or SQLite.

  treesync version`)
}

func runDemo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	port := fs.Int("port", 8080, "Control Plane REST API HTTP port")
	dataDir := fs.String("data-dir", "", "Directory to store the 6 independent node databases (temp dir if empty)")
	_ = fs.Parse(args)

	mgr, err := cluster.NewDemoClusterManager(*dataDir, "treesync-demo-secret", 0)
	if err != nil {
		log.Fatalf("[TreeSync] Failed to boot demo cluster: %v", err)
	}
	defer mgr.Close()

	log.Printf("[TreeSync] 6-node hierarchical cluster started successfully:")
	for _, n := range mgr.Config().Topology.AllSorted() {
		log.Printf("  - L%d %-12s %-28s endpoint=%s transport=%s", n.Level, n.ID, n.Name, n.Endpoint, n.TransportMode)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := console.NewServer(mgr)
	addr := fmt.Sprintf(":%d", *port)
	log.Printf("[TreeSync] Control Plane API server listening on http://127.0.0.1%s (API-only mode)", addr)
	if err := srv.ListenAndServe(ctx, addr); err != nil {
		log.Fatalf("[TreeSync] Control Plane API server error: %v", err)
	}
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", "", "Path to YAML node config file")
	_ = fs.Parse(args)

	if *cfgPath == "" {
		log.Fatal("[TreeSync] --config is required for `treesync serve`")
	}

	fc, clusterCfg, err := server.LoadNodeFileConfig(*cfgPath)
	if err != nil {
		log.Fatalf("[TreeSync] Failed to load config: %v", err)
	}
	me, _ := clusterCfg.Topology.Get(fc.NodeID)

	var db storage.DBAdapter
	for attempt := 1; attempt <= 30; attempt++ {
		db, err = storage.OpenAdapter(me.DB.Driver, me.DB.DSN)
		if err == nil {
			break
		}
		log.Printf("[TreeSync] Waiting for DB (%s) attempt %d/30: %v", me.DB.Driver, attempt, err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("[TreeSync] Failed to connect DB (%s) after retries: %v", me.DB.Driver, err)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Restore any higher-version persisted cluster config from local DB (survives restarts after UI edits)
	activeCfg, restored := engine.ResolveStartupConfig(ctx, fc.NodeID, db, clusterCfg)
	if restored {
		log.Printf("[TreeSync] Restored persisted cluster config v%d from database (supersedes YAML v%d)", activeCfg.Version, clusterCfg.Version)
		if updatedMe, ok := activeCfg.Topology.Get(fc.NodeID); ok {
			me = updatedMe
		}
	}

	eng, err := engine.NewNodeEngine(ctx, fc.NodeID, db, me.DB.CaptureMode, activeCfg)
	if err != nil {
		log.Fatalf("[TreeSync] Failed to init NodeEngine: %v", err)
	}
	agent := server.NewNodeAgent(eng, fc.ClusterSecret, fc.EnforceFirewall, fc.SyncInterval())
	boundAddr, err := agent.ListenAndServe(fc.ListenAddr)
	if err != nil {
		log.Fatalf("[TreeSync] Failed to start data-plane listener on %s: %v", fc.ListenAddr, err)
	}
	defer agent.Stop()

	log.Printf("[TreeSync] Node %q (L%d %s) data plane listening on %s (driver=%s capture=%s config_v=%d)",
		me.ID, me.Level, me.Name, boundAddr, me.DB.Driver, me.DB.CaptureMode, activeCfg.Version)

	mgr := cluster.NewStandaloneManager(agent, activeCfg)
	defer mgr.Close()

	// If this node acts as root Control Plane and restored a newer config version, align reachable descendants on boot.
	if (fc.ConsoleAddr != "" || me.Level == 0) && restored {
		go func() {
			select {
			case <-time.After(1500 * time.Millisecond):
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
		srv := console.NewServer(mgr)
		log.Printf("[TreeSync] Control Plane REST API listening on http://127.0.0.1%s (API-only mode; deploy frontend independently)", fc.ConsoleAddr)
		if err := srv.ListenAndServe(ctx, fc.ConsoleAddr); err != nil {
			log.Fatalf("[TreeSync] Control Plane API server error: %v", err)
		}
	} else {
		<-ctx.Done()
	}
}
