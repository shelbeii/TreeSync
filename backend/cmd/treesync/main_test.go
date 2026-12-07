package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServeCheckConfigValidatesWithoutOpeningDatabase(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "node.yaml")
	databasePath := filepath.ToSlash(filepath.Join(dir, "test.db"))
	config := fmt.Sprintf(`node_id: hq
cluster_secret: config-check-test-secret
console_addr: ':27320'
console_token: '${TREESYNC_TEST_CONSOLE_TOKEN}'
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
	t.Setenv("TREESYNC_TEST_CONSOLE_TOKEN", "")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "console_addr requires console_token") {
		t.Fatalf("expected console token validation, got %v", err)
	}

	t.Setenv("TREESYNC_TEST_CONSOLE_TOKEN", "local-test-token")
	if err := runServe(args); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if _, err := os.Stat(databasePath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("validation touched the configured database: %v", err)
	}

	writeConfig(config + "tls:\n  enabled: true\n")
	if err := runServe(args); err == nil || !strings.Contains(err.Error(), "tls.cert_file") {
		t.Fatalf("expected TLS validation, got %v", err)
	}
}
