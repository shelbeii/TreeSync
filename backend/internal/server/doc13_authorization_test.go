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

func TestDoc13ServeConsoleAuthConfigValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	base := "node_id: hq\ncluster_secret: local-sandbox\nnodes:\n  - id: hq\n    role: group\n"
	for _, tc := range []struct {
		name, extra string
		wantError   bool
		wantSubstr  string
	}{
		{"data plane only", "", false, ""},
		{"default account auth without static token", "console_addr: ':8080'\n", false, ""},
		{"legacy token ignored cleanly", "console_addr: ':8080'\nconsole_token: legacy-token\n", false, ""},
		{"invalid admin username", "console_addr: ':8080'\nconsole_admin_username: 'bad user!'\n", true, "console_admin_username"},
		{"weak admin password", "console_addr: ':8080'\nconsole_admin_password: '123'\n", true, "console_admin_password"},
		{"invalid session ttl", "console_addr: ':8080'\nconsole_session_ttl_hours: -1\n", true, "console_session_ttl_hours"},
		{"custom admin and metrics token", "console_addr: ':8080'\nconsole_admin_username: root_admin\nconsole_admin_password: 'StrongPassword@2026'\nconsole_metrics_token: prom-tok\n", false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(base+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			_, _, err := LoadNodeFileConfig(path)
			if tc.wantError {
				if err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
					t.Fatalf("wanted startup error containing %q, got %v", tc.wantSubstr, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDoc13DataPlaneAuthorizationPolicy(t *testing.T) {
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
		{ID: "station", Role: "station", ParentID: "east", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.NewNodeEngine(ctx, "east", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	agent := NewNodeAgent(eng, "local-policy-test", false, time.Second)
	defer agent.Stop()
	for _, tc := range []struct {
		name, caller, scope string
		admin, allowed      bool
	}{
		{"ancestor publishes", "hq", "", true, true},
		{"descendant cannot publish upward", "station", "", true, false},
		{"sibling cannot publish", "west", "", true, false},
		{"own scope", "station", "station", false, true},
		{"unregistered node cannot pull", "unknown", "unknown", false, false},
		{"caller cannot acknowledge another scope", "station", "west", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header.Set(transport.HeaderNodeID, tc.caller)
			w := httptest.NewRecorder()
			if got := agent.authorizeInbound(w, r, tc.scope, tc.admin); got != tc.allowed {
				t.Fatalf("authorization allowed=%t, wanted %t (HTTP %d)", got, tc.allowed, w.Code)
			}
		})
	}
}
