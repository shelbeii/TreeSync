package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func runBinlogHandoff(args []string) error {
	flags := flag.NewFlagSet("binlog-handoff", flag.ContinueOnError)
	config := flags.String("config", "", "Path to the original node's offline configuration")
	replacementConfig := flags.String("replacement-config", "", "Path to the replacement's offline configuration")
	replacementUUID := flags.String("replacement-uuid", "", "Expected MySQL server_uuid of the replacement")
	replacementLog := flags.String("replacement-log", "", "Stage the acknowledged position in this replacement Binlog file")
	commit := flags.Bool("commit", false, "Install the staged replacement checkpoint and bind the independent watermark")
	abort := flags.Bool("abort", false, "Clear the preparation after verifying the original source")
	timeout := flags.Duration("timeout", 5*time.Minute, "Overall timeout for binlog handoff operations")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *timeout <= 0 {
		return fmt.Errorf("--timeout must be positive")
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}
	if *config == "" {
		return fmt.Errorf("--config is required")
	}
	if *abort && (*replacementConfig != "" || *replacementUUID != "" || *replacementLog != "" || *commit) ||
		!*abort && (*replacementConfig == "" || *replacementUUID == "") {
		return fmt.Errorf("supply both replacement options for preparation, or use --abort alone")
	}
	if *commit && *replacementLog != "" {
		return fmt.Errorf("--commit uses the recorded position and cannot be combined with --replacement-log")
	}
	original, originalDB, err := loadHandoffConfig(*config)
	if err != nil {
		return err
	}
	var candidateDB topology.DBConfig
	if !*abort {
		var candidate *server.NodeFileConfig
		candidate, candidateDB, err = loadHandoffConfig(*replacementConfig)
		if err != nil {
			return err
		}
		if candidate.NodeID != original.NodeID || filepath.Clean(candidate.BinlogRecoveryWatermarkPath) != filepath.Clean(original.BinlogRecoveryWatermarkPath) {
			return fmt.Errorf("handoff configurations must name the same node and watermark file")
		}
	}
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(sigCtx, *timeout)
	defer cancel()
	w, err := cdc.OpenBinlogRecoveryWatermark(ctx, original.BinlogRecoveryWatermarkPath, original.NodeID)
	if err != nil {
		return err
	}
	defer w.Close()
	var report cdc.BinlogHandoffReport
	if *abort {
		oldPools, openErr := openHandoffPools(originalDB)
		if openErr != nil {
			return fmt.Errorf("open original: %w", openErr)
		}
		defer oldPools.Business.Close()
		defer oldPools.Probe.Close()
		report, err = w.AbortMySQLHandoff(ctx, oldPools)
	} else {
		newPools, openErr := openHandoffPools(candidateDB)
		if openErr != nil {
			return fmt.Errorf("open replacement: %w", openErr)
		}
		defer newPools.Business.Close()
		defer newPools.Probe.Close()
		oldPools, oldOpenErr := openHandoffPools(originalDB)
		if oldOpenErr == nil {
			defer oldPools.Business.Close()
			defer oldPools.Probe.Close()
		} else if !*commit {
			return fmt.Errorf("open original: %w", oldOpenErr)
		}
		switch {
		case *commit:
			report, err = w.CommitMySQLHandoff(ctx, oldPools, newPools, *replacementUUID)
			if err != nil && oldOpenErr != nil {
				return fmt.Errorf("open original (%w); commit recovery also failed: %w", oldOpenErr, err)
			}
		case *replacementLog != "":
			report, err = w.StageMySQLHandoff(ctx, oldPools, newPools, *replacementUUID, *replacementLog)
		default:
			report, err = w.PrepareMySQLHandoff(ctx, oldPools, newPools, *replacementUUID)
		}
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(report)
}

func loadHandoffConfig(path string) (*server.NodeFileConfig, topology.DBConfig, error) {
	cfg, cluster, err := server.LoadNodeFileConfig(path)
	if err != nil {
		return nil, topology.DBConfig{}, err
	}
	node, ok := lookupLocalLegacyNode(cluster, cfg.NodeID)
	if !ok || node == nil {
		return nil, topology.DBConfig{}, fmt.Errorf("node_id %q not found in handoff configuration", cfg.NodeID)
	}
	if !strings.EqualFold(strings.TrimSpace(node.DB.Driver), "mysql") || node.DB.CaptureMode != topology.CaptureMySQLBinlog ||
		cfg.BinlogRecoveryWatermarkPath == "" || cfg.Tuning.EnableLeaderLease {
		return nil, topology.DBConfig{}, fmt.Errorf("handoff requires single-active MySQL binlog with an independent recovery watermark")
	}
	return cfg, node.DB, nil
}

func openHandoffPools(db topology.DBConfig) (cdc.BinlogHandoffPools, error) {
	var pools cdc.BinlogHandoffPools
	dsn, err := mysqldriver.ParseDSN(db.DSN)
	if err != nil {
		return pools, fmt.Errorf("parse MySQL handoff DSN: %w", err)
	}
	for _, timeout := range []*time.Duration{&dsn.Timeout, &dsn.ReadTimeout, &dsn.WriteTimeout} {
		if *timeout <= 0 || *timeout > 5*time.Second {
			*timeout = 5 * time.Second
		}
	}
	options := storage.AdapterOptions{
		DSN: dsn.FormatDSN(), BizSchema: db.Schema, MetaDB: db.MetaDB,
		MaxOpenConns: 2, MaxIdleConns: 2,
	}
	pools.Business, err = storage.NewMySQLAdapterWithAdapterOptions(options)
	if err != nil {
		return pools, err
	}
	pools.Probe, err = storage.NewMySQLAdapterWithAdapterOptions(options)
	if err != nil {
		return cdc.BinlogHandoffPools{}, errors.Join(err, pools.Business.Close())
	}
	return pools, nil
}
