package console

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/rules"
)

func TestRulePreviewCoverageAndVersionedPublish(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "rule-preview-secret", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mgr.Close() })
	ctx := context.Background()
	root := mgr.RootAgent().Engine
	for _, ddl := range []string{
		"CREATE TABLE preview_new (id INTEGER PRIMARY KEY)",
		"CREATE TABLE preview_explicit (id INTEGER PRIMARY KEY)",
		"CREATE TABLE preview_excluded (id INTEGER PRIMARY KEY)",
		"CREATE TABLE preview_no_pk (value TEXT)",
	} {
		if err := root.DB().ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	handler := NewServerWithOptions(mgr, ServerOptions{
		DefaultAdminUsername:           "admin",
		DefaultAdminPassword:           "PreviewAdmin#2026",
		DefaultAdminMustChangePassword: boolPtr(false),
	}).Handler()
	admin, _ := testLogin(t, handler, "admin", "PreviewAdmin#2026")
	reader, _ := testCreateAndLoginUser(t, handler, admin, "preview_reader", "PreviewReadInit#1", "PreviewRead#2026", "viewer")
	post := func(path, token string, rule rules.SyncRule, status int) []byte {
		t.Helper()
		body, err := json.Marshal(rule)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("POST %s = %d, want %d: %s", path, rec.Code, status, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
	const rulePath = "/api/v1/rules"
	const previewPath = rulePath + "/preview"
	explicit := rules.SyncRule{ID: "preview-explicit", TableName: "preview_explicit", PrimaryKey: "id", Enabled: true}
	post(rulePath, admin, explicit, http.StatusOK)
	before := mgr.Config().Version
	draft := rules.SyncRule{
		ID: "preview-wildcard", TableName: "preview_*", ExcludeTables: []string{"preview_excluded"},
		Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionDownOnly,
	}
	post(previewPath, reader, draft, http.StatusForbidden)
	var preview cluster.RuleImpactPreview
	if err := json.Unmarshal(post(previewPath, admin, draft, http.StatusOK), &preview); err != nil {
		t.Fatal(err)
	}
	if preview.ConfigVersion != before || preview.CatalogNodeID != root.NodeID() {
		t.Fatalf("unexpected preview version or source: %+v", preview)
	}
	if len(preview.Tables) != 1 || preview.Tables[0].TableName != "preview_new" || preview.Tables[0].NextRuleID != draft.ID || preview.Tables[0].PreviousRuleID != "" {
		t.Fatalf("explicit precedence, exclusions or PK detection failed: %+v", preview.Tables)
	}
	if !reflect.DeepEqual(preview.SkippedTables, []string{"preview_no_pk"}) {
		t.Fatalf("unexpected skipped tables: %v", preview.SkippedTables)
	}
	if len(preview.ReceiverIDs) != len(mgr.Config().Topology.Nodes)-1 || slices.Contains(preview.ReceiverIDs, root.NodeID()) {
		t.Fatalf("unexpected downstream recipients: %v", preview.ReceiverIDs)
	}
	if _, active := root.GetRule("preview_new"); active || mgr.Config().Version != before {
		t.Fatal("preview published configuration or activated a rule")
	}
	post(rulePath, admin, explicit, http.StatusOK) // A concurrent administrator publishes a new version.
	versionedPath := func(version int64) string { return fmt.Sprintf("%s?expected_config_version=%d", rulePath, version) }
	post(versionedPath(before), admin, draft, http.StatusConflict)
	post(versionedPath(0), admin, draft, http.StatusBadRequest)
	if _, active := root.GetRule("preview_new"); active || mgr.Config().Version != before+1 {
		t.Fatal("rejected publication had side effects")
	}
	post(versionedPath(before+1), admin, draft, http.StatusOK)
	if applied, ok := root.GetRule("preview_new"); !ok || applied.DeclaredRuleID != draft.ID {
		t.Fatalf("versioned draft was not published: %+v", applied)
	}
	draft.Enabled = false
	preview = cluster.RuleImpactPreview{}
	if err := json.Unmarshal(post(previewPath, admin, draft, http.StatusOK), &preview); err != nil {
		t.Fatal(err)
	}
	if preview.ReplacesRuleID != draft.ID || len(preview.ReceiverIDs) != 0 || len(preview.Tables) != 1 ||
		preview.Tables[0].PreviousRuleID != draft.ID || preview.Tables[0].NextRuleID != "" {
		t.Fatalf("unexpected disable impact: %+v", preview)
	}
}
