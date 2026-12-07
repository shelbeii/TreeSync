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

func TestDoc13ServeConsoleRequiresConfiguredToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	base := "node_id: hq\ncluster_secret: local-sandbox\nnodes:\n  - id: hq\n    role: group\n"
	for _, tc := range []struct {
		name, extra string
		wantError   bool
	}{
		{"data plane only", "", false},
		{"missing console token", "console_addr: ':8080'\n", true},
		{"whitespace token", "console_addr: ':8080'\nconsole_token: '  '\n", true},
		{"administrator", "console_addr: ':8080'\nconsole_token: local-admin\n", false},
		{"read only", "console_addr: ':8080'\nconsole_readonly_token: local-viewer\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(base+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			_, _, err := LoadNodeFileConfig(path)
			if tc.wantError {
				if err == nil || !strings.Contains(err.Error(), "console_addr requires") {
					t.Fatalf("wanted a startup error for missing console authorization, got %v", err)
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
