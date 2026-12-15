package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/transport"
)

func TestLegacyAuditDivergentBucketsRetryWithinResponseLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	source, target, base := snapshotAgents(t)
	sourceURL, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	target.RegisterDataPlaneRoutes(mux)
	legacy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == transport.AuditRowsPath {
			http.NotFound(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(legacy.Close)
	cfg := activateSnapshotEndpoints(t, source, target, base, sourceURL, legacy.URL)
	east := cfg.Topology.Nodes["east"]
	const limit = 7 << 10
	source.Client.SetMaxBodyBytes(limit)
	keys := make(map[int]string)
	for i := 0; len(keys) < reconcile.DefaultBucketCount && i < 10000; i++ {
		k := fmt.Sprintf("record-%d", i)
		keys[reconcile.BucketOf(k, reconcile.DefaultBucketCount)] = k
	}
	if len(keys) != reconcile.DefaultBucketCount {
		t.Fatal("fixture must place one divergent row in each bucket")
	}
	for _, key := range keys {
		putSnapshotRow(t, source.Engine.DB(), key, strings.Repeat("s", 800))
		putSnapshotRow(t, target.Engine.DB(), key, strings.Repeat("r", 800))
	}
	report, err := source.CompareWithTarget(ctx, "orders", east)
	if err != nil || report == nil || report.Consistent || len(report.MismatchedRows) != len(keys) {
		t.Fatalf("expected all row details across split responses: %+v %v", report, err)
	}
	for _, d := range report.MismatchedRows {
		if d.SourceRow["value"] != strings.Repeat("s", 800) || d.TargetRow["value"] != strings.Repeat("r", 800) {
			t.Fatalf("split audit lost row contents for %s", d.PKValue)
		}
	}
	details, err := OpenAuditDetails(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer details.Close()
	compact, err := source.CompareNodesWithDetails(ctx, "orders", cfg.Topology.Nodes["hq"], east, details)
	if err != nil || compact == nil || compact.DifferenceCounts == nil || compact.DifferenceCounts.Mismatch != len(keys) || len(compact.MismatchedRows) != 0 {
		t.Fatalf("legacy peer should still yield a paginated report: %+v %v", compact, err)
	}
	if _, err := details.Seal(); err != nil {
		t.Fatal(err)
	}
	page, err := details.Page(ctx, "orders", AuditMismatch, "", 1, 100)
	if err != nil || page.Total != len(keys) || len(page.Items) != len(keys) || !strings.Contains(string(page.Items[0].TargetRow), strings.Repeat("r", 800)) {
		t.Fatalf("legacy report lost details: %+v %v", page, err)
	}
	consistent := context.WithValue(ctx, recoveryAuditKey{}, true)
	if _, err := source.CompareWithTarget(consistent, "orders", east); !transport.IsPayloadTooLargeError(err) {
		t.Fatalf("recovery audit must retain a single consistent database view: %v", err)
	}
	putSnapshotRow(t, target.Engine.DB(), keys[0], strings.Repeat("x", 2*limit))
	if _, err := source.CompareWithTarget(ctx, "orders", east); !transport.IsPayloadTooLargeError(err) || !strings.Contains(err.Error(), "audit bucket group [0]") {
		t.Fatalf("a single oversized bucket must terminate with its identity: %v", err)
	}
}

func TestAuditStreamLargeBucketAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	spoolDir := t.TempDir()
	t.Setenv("TMPDIR", spoolDir)
	t.Setenv("TMP", spoolDir)
	source, target, base := snapshotAgents(t)
	sourceURL, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	targetURL, err := target.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := activateSnapshotEndpoints(t, source, target, base, sourceURL, targetURL)
	hq, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	const limit = 7 << 10
	source.Client.SetMaxBodyBytes(limit)
	keys := auditTestBucketKeys(0, 42)
	value := strings.Repeat("a", 1200)
	for _, agent := range []*NodeAgent{source, target} {
		if err := agent.Engine.DB().ExecDDL(ctx, "ALTER TABLE orders ADD COLUMN revision INTEGER"); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range keys {
		if key != keys[41] {
			putSnapshotRow(t, source.Engine.DB(), key, value)
		}
		if key != keys[40] {
			putSnapshotRow(t, target.Engine.DB(), key, value)
		}
	}
	const sourceRevision, targetRevision = int64(9007199254740993), int64(9007199254740995)
	if err := source.Engine.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": keys[0], "value": value, "revision": sourceRevision}); err != nil {
		t.Fatal(err)
	}
	if err := target.Engine.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": keys[0], "value": "changed", "revision": targetRevision}); err != nil {
		t.Fatal(err)
	}

	for _, compare := range []func() (*model.AuditReport, error){
		func() (*model.AuditReport, error) { return source.CompareWithTarget(ctx, "orders", east) },
		func() (*model.AuditReport, error) { return source.CompareRecoveryNodes(ctx, "orders", hq, east) },
	} {
		report, err := compare()
		if err != nil || report == nil || report.Consistent || report.MatchedCount != 39 ||
			report.SourceRowCount != 41 || report.TargetRowCount != 41 ||
			len(report.MissingOnTarget) != 1 || len(report.ExtraOnTarget) != 1 || len(report.MismatchedRows) != 1 {
			t.Fatalf("large bucket did not yield complete differences: %+v %v", report, err)
		}
		if report.MismatchedRows[0].SourceRow["value"] != value || report.MismatchedRows[0].TargetRow["value"] != "changed" ||
			report.MismatchedRows[0].SourceRow["revision"] != sourceRevision || report.MismatchedRows[0].TargetRow["revision"] != targetRevision ||
			report.MissingOnTarget[0].PKValue != keys[40] || report.ExtraOnTarget[0].PKValue != keys[41] {
			t.Fatalf("stream corrupted audit row details: %+v", report)
		}
	}
	// Pausing replication still allows an operator to inspect drift.
	paused := *cfg
	pausedRule := cfg.Rules[0].DeepCopy()
	pausedRule.Enabled = false
	paused.Rules = []*rules.SyncRule{pausedRule}
	activateSnapshotEndpoints(t, source, target, &paused, sourceURL, targetURL)
	pausedReport, err := source.CompareWithTarget(ctx, "orders", east)
	if err != nil || pausedReport == nil || pausedReport.Consistent || pausedReport.MatchedCount != 39 {
		t.Fatalf("paused replication should still support audit: %+v %v", pausedReport, err)
	}
	// A single row retains the frame limit, even when the bucket is streamed.
	putSnapshotRow(t, target.Engine.DB(), keys[0], strings.Repeat("x", 2*limit))
	if _, err := source.CompareWithTarget(ctx, "orders", east); !transport.IsPayloadTooLargeError(err) || !strings.Contains(err.Error(), keys[0]) {
		t.Fatalf("expected a row-scoped frame error: %v", err)
	}
	if files, err := filepath.Glob(filepath.Join(spoolDir, "treesync-audit-*.sqlite")); err != nil || len(files) != 0 {
		t.Fatalf("audit left its temporary files after completion or failure: %v %v", files, err)
	}
}

func TestAuditStreamRechecksBucketChangedBetweenPhases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	source, target, base := snapshotAgents(t)
	first := auditTestBucketKeys(0, 1)[0]
	later := auditTestBucketKeys(1, 1)[0]
	for _, a := range []*NodeAgent{source, target} {
		putSnapshotRow(t, a.Engine.DB(), first, "first")
		putSnapshotRow(t, a.Engine.DB(), later, "later")
	}
	putSnapshotRow(t, target.Engine.DB(), first, "initial difference")
	mux := http.NewServeMux()
	target.RegisterDataPlaneRoutes(mux)
	var attempts atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == transport.AuditRowsPath && attempts.Add(1) == 1 {
			if err := target.Engine.DB().DirectUpsertRow(r.Context(), "orders", "id", map[string]any{"id": later, "value": "new difference"}); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(remote.Close)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := activateSnapshotEndpoints(t, source, target, base, addr, remote.URL)
	details, err := OpenAuditDetails(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer details.Close()
	report, err := source.CompareNodesWithDetails(ctx, "orders", cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"], details)
	if err != nil || report == nil || report.Consistent || report.DifferenceCounts == nil || report.DifferenceCounts.Mismatch != 2 ||
		len(report.MismatchedRows) != 0 || report.MatchedCount != 0 || attempts.Load() != 2 {
		t.Fatalf("audit missed a change outside its original selection: attempts=%d report=%+v err=%v", attempts.Load(), report, err)
	}
	if _, err := details.Seal(); err != nil {
		t.Fatal(err)
	}
	page, err := details.Page(ctx, "orders", AuditMismatch, "", 1, 10)
	if err != nil || page.Total != 2 || len(page.Items) != 2 || page.Items[0].PK == page.Items[1].PK {
		t.Fatalf("audit retry left incomplete or duplicated details: %+v %v", page, err)
	}
}

func auditTestBucketKeys(bucket, count int) []string {
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count; i++ {
		pk := fmt.Sprintf("row-%d", i)
		if reconcile.BucketOf(pk, reconcile.DefaultBucketCount) == bucket {
			keys = append(keys, pk)
		}
	}
	return keys
}
