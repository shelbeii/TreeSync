package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestRound4_LoadNodeFileConfigASTEnvExpansion(t *testing.T) {
	// Password with backslashes, double quotes, and colon — would break naive pre-YAML string substitution!
	specialSecret := `p@ss"word\with:special#chars`
	t.Setenv("TS_R4_SPECIAL_SECRET", specialSecret)
	t.Setenv("TS_R4_CONSOLE_PASS", `Admin\"2026#Safe`)
	// Intentionally leave TS_R4_COMMENTED_UNSET unset!

	yamlDoc := `
# commented out template: "${TS_R4_COMMENTED_UNSET}"
node_id: hq
cluster_secret: "${TS_R4_SPECIAL_SECRET}"
console_addr: ":8080"
console_admin_password: "${TS_R4_CONSOLE_PASS}"
tls:
  console_client_auth: true
nodes:
  - id: hq
    role: group
`
	path := filepath.Join(t.TempDir(), "ast-env.yaml")
	if err := os.WriteFile(path, []byte(yamlDoc), 0600); err != nil {
		t.Fatal(err)
	}
	fc, _, err := LoadNodeFileConfig(path)
	if err != nil {
		t.Fatalf("LoadNodeFileConfig failed on AST env expansion: %v", err)
	}
	if fc.ClusterSecret != specialSecret {
		t.Fatalf("expected verbatim cluster_secret %q, got %q", specialSecret, fc.ClusterSecret)
	}
	if fc.ConsoleAdminPassword != `Admin\"2026#Safe` {
		t.Fatalf("expected verbatim console_admin_password, got %q", fc.ConsoleAdminPassword)
	}
	if !fc.TLS.ConsoleClientAuth {
		t.Fatalf("expected tls.console_client_auth=true")
	}
}

func TestRound4_TreeModeAuthorizeInboundBlocksSiblingAccess(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true},
		{ID: "west", Role: "branch", ParentID: "hq", Online: true},
		{ID: "east-s1", Role: "station", ParentID: "east", Online: true},
		{ID: "west-s1", Role: "station", ParentID: "west", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.NewNodeEngine(ctx, "east", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, "lineage-secret", false, time.Second)
	defer agent.Stop()

	for _, tc := range []struct {
		name    string
		caller  string
		scope   string
		allowed bool
	}{
		{"ancestor hq allowed", "hq", "hq", true},
		{"descendant east-s1 allowed", "east-s1", "east-s1", true},
		{"self east allowed", "east", "east", true},
		{"sibling branch west blocked", "west", "west", false},
		{"cousin station west-s1 blocked", "west-s1", "west-s1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/api/v1/sync/push", nil)
			r.Header.Set(transport.HeaderNodeID, tc.caller)
			w := httptest.NewRecorder()
			if got := agent.authorizeInbound(w, r, tc.scope, false); got != tc.allowed {
				t.Fatalf("caller=%s scope=%s: got allowed=%t want=%t (status=%d body=%s)", tc.caller, tc.scope, got, tc.allowed, w.Code, w.Body.String())
			}
		})
	}
}

func TestRound4_WholeDBRepairRetentionExpiresAndReleasesQuota(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "whole-ret.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, "ret-secret", false, time.Second)
	defer agent.Stop()

	// Seed expired repair_whole and whole_db_noop receipts + charge reservations (version=1 <= unixepoch('now'))
	wholeKey := "repair_whole:abcd1234"
	noopKey := "whole_db_noop:efgh5678"
	wholeChargeKey := "repair_charge:" + wholeKey
	noopChargeKey := "repair_charge:" + noopKey
	if err := db.SaveConfig(ctx, wholeKey, 1, []byte(`{"direction":"DOWN","mode":"SOURCE_WINS","tables":["orders"]}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.SaveConfig(ctx, noopKey, 1, []byte(`{"direction":"DOWN","mode":"SOURCE_WINS","reports":[{"table":"orders","large":"payload"}]}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.SaveConfig(ctx, wholeChargeKey, 1024, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.SaveConfig(ctx, noopChargeKey, 2048, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	wholeExpKey := "repair_expiry:" + wholeKey
	noopExpKey := "repair_expiry:" + noopKey
	if err := db.SaveConfig(ctx, wholeExpKey, 1, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.SaveConfig(ctx, noopExpKey, 1, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}

	if err := agent.pruneRepairReceipts(ctx); err != nil {
		t.Fatalf("pruneRepairReceipts: %v", err)
	}

	// Expiry markers AND quota charge reservations must be deleted; whole_db_noop compacted (reports stripped)
	for _, k := range []string{wholeExpKey, noopExpKey, wholeChargeKey, noopChargeKey} {
		if _, _, found, err := db.LoadConfig(ctx, k); err != nil || found {
			t.Fatalf("expected %s deleted after expiry, found=%t err=%v", k, found, err)
		}
	}
	_, compacted, found, err := db.LoadConfig(ctx, noopKey)
	if err != nil || !found {
		t.Fatalf("expected compacted whole_db_noop idempotency stub retained, found=%t err=%v", found, err)
	}
	if strings.Contains(string(compacted), `"reports"`) {
		t.Fatalf("expected bulky reports array stripped from compacted whole_db_noop, got %s", string(compacted))
	}
}
