package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/treesync/treesync/internal/server"
)

func TestServeCheckConfigValidatesWithoutOpeningDatabase(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "node.yaml")
	databasePath := filepath.ToSlash(filepath.Join(dir, "test.db"))
	config := fmt.Sprintf(`node_id: hq
cluster_secret: config-check-test-secret
console_addr: ':27320'
nodes:
  - id: hq
    role: group
    db:
      driver: sqlite
      dsn: '%s'
`, strings.ReplaceAll(databasePath, "'", "''"))
	writeConfig := func(contents string) {
		t.Helper()
		if err := os.WriteFile(configPath, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	args := []string{"--config", configPath, "--check-config"}
	writeConfig(config)
	if err := runServe(args); err != nil {
		t.Fatalf("valid account-auth config rejected: %v", err)
	}
	if _, err := os.Stat(databasePath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("validation touched the configured database: %v", err)
	}

	writeConfig(config + "console_admin_username: 'x'\n")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "console_admin_username") {
		t.Fatalf("expected invalid console_admin_username rejection, got %v", err)
	}
	writeConfig(config + "console_admin_password: 'short'\n")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "console_admin_password") {
		t.Fatalf("expected short console_admin_password rejection, got %v", err)
	}
	writeConfig(config + "console_session_ttl_hours: 999\n")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "console_session_ttl_hours") {
		t.Fatalf("expected out-of-range console_session_ttl_hours rejection, got %v", err)
	}
	writeConfig(config + "console_admin_username: root_ops\nconsole_admin_password: 'StrongPassword@2026'\nconsole_metrics_token: monitor\nconsole_session_ttl_hours: 48\n")
	if err := runServe(args); err != nil {
		t.Fatalf("valid full console auth config must be accepted: %v", err)
	}

	writeConfig(config + "tls:\n  enabled: true\n")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "tls.cert_file") {
		t.Fatalf("expected TLS validation, got %v", err)
	}
}

func TestServeProvisionsBinlogRecoveryWatermarkOnce(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "node.yaml")
	watermarkPath := filepath.Join(dir, "binlog-state.sqlite")
	config := fmt.Sprintf(`node_id: hq
cluster_secret: watermark-test-secret
binlog_recovery_watermark_path: '%s'
nodes:
  - id: hq
    role: group
    db:
      driver: mysql
      capture_mode: mysql_binlog
      dsn: 'unreachable@tcp(127.0.0.1:1)/fixture'
`, strings.ReplaceAll(filepath.ToSlash(watermarkPath), "'", "''"))
	writeConfig := func(text string) {
		t.Helper()
		if err := os.WriteFile(configPath, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig(config)
	args := []string{"--config", configPath, "--check-config"}
	if err := runServe(args); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(watermarkPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("config check provisioned the file: %v", err)
	}
	args = []string{"--config", configPath, "--init-binlog-recovery-watermark"}
	if err := runServe(args); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(watermarkPath); err != nil {
		t.Fatal(err)
	}
	if err := runServe(args); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("second initialization did not preserve the existing file: %v", err)
	}
	writeConfig(config + "tuning:\n  enable_leader_lease: true\n")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "cannot be used with enable_leader_lease") {
		t.Fatalf("independent local files cannot coordinate two agents: %v", err)
	}
}

func TestFormatCheckConfigSummaryHighlightsReleaseNotes(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "pilot.yaml")
	raw := `node_id: group-hq
cluster_secret: check-summary-secret
nodes:
  - id: group-hq
    role: group
    db:
      driver: mysql
      dsn: "root:pass@tcp(127.0.0.1:3306)/biz"
      capture_mode: trigger_outbox
rules:
  - id: r1
    table_name: tnl_adit
    enabled: true
    primary_key: id
    schema_mismatch_policy: IGNORE_EXTRA_COLS
`
	if err := os.WriteFile(configPath, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	fc, clusterCfg, err := server.LoadNodeFileConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	summary := formatCheckConfigSummary(fc, clusterCfg)
	for _, want := range []string{
		"TreeSync startup configuration is valid",
		"node=group-hq",
		"capture_mode=trigger_outbox",
		"leader_lease=false",
		"1 enabled rule(s) use IGNORE_EXTRA_COLS",
	} {
		if !strings.Contains(summary, want) {
			t.Fatalf("check-config summary missing %q:\n%s", want, summary)
		}
	}

	// Empty rules YAML must display the no-rules raw capture preservation note.
	rawEmpty := `node_id: branch-zz
cluster_secret: check-summary-secret
nodes:
  - id: group-hq
    role: group
    db: { driver: mysql, dsn: "", capture_mode: trigger_outbox }
  - id: branch-zz
    role: branch
    parent_id: group-hq
    db: { driver: mysql, dsn: "root:pass@tcp(127.0.0.1:3306)/biz", capture_mode: trigger_outbox }
rules: []
`
	if err := os.WriteFile(configPath, []byte(rawEmpty), 0600); err != nil {
		t.Fatal(err)
	}
	fc2, clusterCfg2, err := server.LoadNodeFileConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	summary2 := formatCheckConfigSummary(fc2, clusterCfg2)
	if !strings.Contains(summary2, "YAML declares rules=[]") {
		t.Fatalf("expected rules=[] note in summary:\n%s", summary2)
	}
}
