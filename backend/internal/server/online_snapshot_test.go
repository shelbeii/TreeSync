package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

const snapshotSecret = "snapshot-test-secret"

func snapshotAgents(t *testing.T) (*NodeAgent, *NodeAgent, *model.ClusterConfig) {
	t.Helper()
	return snapshotAgentsAt(t, t.TempDir())
}

func snapshotAgentsAt(t *testing.T, dir string) (*NodeAgent, *NodeAgent, *model.ClusterConfig) {
	t.Helper()
	ctx := context.Background()
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportDirectPushPull},
		{ID: "west", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportDirectPushPull},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{
		{ID: "orders", TableName: "orders", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast,
			Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW},
	}}
	newAgent := func(nodeID string) *NodeAgent {
		db, err := storage.NewSQLiteAdapter(filepath.Join(dir, nodeID+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := db.ExecDDL(ctx, "CREATE TABLE orders (id TEXT PRIMARY KEY, value TEXT)"); err != nil {
			t.Fatal(err)
		}
		e, err := engine.NewNodeEngine(ctx, nodeID, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		a := NewNodeAgent(e, snapshotSecret, false, time.Second)
		t.Cleanup(a.Stop)
		return a
	}
	return newAgent("hq"), newAgent("east"), cfg
}

func activateSnapshotEndpoints(t *testing.T, source, target *NodeAgent, base *model.ClusterConfig, sourceURL, targetURL string) *model.ClusterConfig {
	t.Helper()
	topo := base.Topology.Clone()
	topo.Version++
	topo.Nodes["hq"].Endpoint, topo.Nodes["east"].Endpoint = sourceURL, targetURL
	cfg := &model.ClusterConfig{Version: topo.Version, Topology: topo, Rules: base.Rules}
	for _, a := range []*NodeAgent{source, target} {
		if err := a.Engine.HotReloadConfig(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

func putSnapshotRow(t *testing.T, db storage.DBAdapter, id, value string) {
	t.Helper()
	if err := db.DirectUpsertRow(context.Background(), "orders", "id", map[string]any{"id": id, "value": value}); err != nil {
		t.Fatal(err)
	}
}

func TestOnlineSnapshotThenIncrementalSync(t *testing.T) {
	ctx := context.Background()
	source, target, cfg := snapshotAgents(t)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg = activateSnapshotEndpoints(t, source, target, cfg, addr, "")
	src, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	sourceDB, targetDB := source.Engine.DB(), target.Engine.DB()
	for _, id := range []string{"a", "b", "c", "d"} {
		putSnapshotRow(t, sourceDB, id, "before-"+id)
	}
	if _, err := source.Engine.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}
	before, err := sourceDB.GetRowMeta(ctx, "orders", "c")
	if err != nil || before == nil {
		t.Fatalf("source row metadata: %+v %v", before, err)
	}
	targetClient := target.Client
	p1, err := targetClient.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", "", "", 2)
	if err != nil || p1.Boundary == nil || p1.Boundary.OutboxSeq != 4 || len(p1.Rows) != 2 || !p1.HasMore {
		t.Fatalf("first page = %+v, %v", p1, err)
	}
	if n, err := target.Engine.ApplySnapshotPage(ctx, p1, "hq", 0); n != 2 || err != nil {
		t.Fatalf("apply first page = %d, %v", n, err)
	}
	// A relay can legitimately arrive after the read boundary yet carry a
	// timestamp smaller than the source clock that announced the snapshot.
	remote := p1.SnapshotHLC
	remote.Logical--
	if p1.SnapshotHLC.Logical == 0 {
		remote.PhysicalMS--
		remote.Logical = hlc.MaxLogical
	}
	remote.NodeID = "west"
	if hlc.Compare(remote, before.LastHLC) <= 0 {
		t.Fatalf("fixture requires a relayed HLC between the new read and old row version: %s, %s", remote, before.LastHLC)
	}
	event := model.SyncEvent{EventID: "west-update-c", TableName: "orders", PKColumn: "id", PKValue: "c", OriginNodeID: "west",
		OriginLevel: 1, Op: model.OpUpdate, ConfigVersion: cfg.Version, HLC: remote, BaseHLC: before.LastHLC,
		AfterData: map[string]any{"id": "c", "value": "later-from-west"}}
	if result, err := source.Engine.ApplyBatch(ctx, "west", []model.SyncEvent{event}); err != nil || result.Applied != 1 {
		t.Fatalf("relay event = %+v, %v", result, err)
	}
	putSnapshotRow(t, sourceDB, "ab", "later-insert")
	if err := sourceDB.DirectDeleteRow(ctx, "orders", "id", "d"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Engine.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		page, err := targetClient.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", p1.NextPK, p1.Boundary.ID, 2)
		if err != nil || page.Boundary == nil || *page.Boundary != *p1.Boundary || page.SnapshotHLC != p1.SnapshotHLC ||
			len(page.Rows) != 2 || page.Rows[0]["value"] != "before-c" || page.Rows[1]["value"] != "before-d" ||
			page.RowVersions["c"].HLC != before.LastHLC {
			t.Fatalf("same cursor lost its read boundary: %+v, %v", page, err)
		}
		if _, err := target.Engine.ApplySnapshotPage(ctx, page, "hq", 0); err != nil {
			t.Fatal(err)
		}
	}
	if cp, err := targetDB.GetCheckpoint(ctx, "hq", "pull"); cp != 0 || err != nil {
		t.Fatalf("snapshot advanced the incremental cursor: seq=%d err=%v", cp, err)
	}
	if err := targetClient.CloseSnapshot(ctx, cfg.Topology, src, east, "orders", p1.Boundary.ID); err != nil {
		t.Fatal(err)
	}
	if err := target.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"c": "later-from-west", "ab": "later-insert"} {
		row, err := targetDB.GetRowByPK(ctx, "orders", "id", id)
		if err != nil || row["value"] != want {
			t.Fatalf("incremental row %s: %+v, %v", id, row, err)
		}
	}
	if row, err := targetDB.GetRowByPK(ctx, "orders", "id", "d"); err != nil || row != nil {
		t.Fatalf("incremental delete: %+v, %v", row, err)
	}
}

func TestOnlineSnapshotPushUsesOneView(t *testing.T) {
	ctx := context.Background()
	source, target, cfg := snapshotAgents(t)
	targetMux := http.NewServeMux()
	target.RegisterDataPlaneRoutes(targetMux)
	var pages atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == transport.OnlineSnapshotApplyPath && pages.Add(1) == 2 {
			if err := source.Engine.DB().DirectUpsertRow(r.Context(), "orders", "id", map[string]any{"id": "201", "value": "after"}); err != nil {
				t.Error(err)
			}
		}
		targetMux.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cfg = activateSnapshotEndpoints(t, source, target, cfg, "", ts.URL)
	for i := 1; i <= 201; i++ {
		putSnapshotRow(t, source.Engine.DB(), fmt.Sprintf("%03d", i), "before")
	}
	n, err := source.PushSnapshotToTarget(ctx, "orders", cfg.Topology.Nodes["east"])
	if err != nil || n != 201 || pages.Load() != 2 {
		t.Fatalf("pushed rows=%d pages=%d err=%v", n, pages.Load(), err)
	}
	if row, err := target.Engine.DB().GetRowByPK(ctx, "orders", "id", "201"); err != nil || row["value"] != "before" {
		t.Fatalf("push crossed the read boundary: row=%v err=%v", row, err)
	}
}

func TestOnlineSnapshotPushRetriesAfterTargetActivatesConfig(t *testing.T) {
	ctx := context.Background()
	source, target, cfg := snapshotAgents(t)
	targetMux := http.NewServeMux()
	target.RegisterDataPlaneRoutes(targetMux)
	var pageRequests, configRequests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case transport.OnlineSnapshotApplyPath:
			pageRequests.Add(1)
		case "/api/v1/sync/config/apply":
			configRequests.Add(1)
			if err := source.Engine.DB().DirectUpsertRow(r.Context(), "orders", "id", map[string]any{"id": "a", "value": "changed-while-activating"}); err != nil {
				t.Error(err)
			}
		}
		targetMux.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cfg = activateSnapshotEndpoints(t, source, target, cfg, "", ts.URL)
	newTopo := cfg.Topology.Clone()
	newTopo.Version++
	newCfg := &model.ClusterConfig{Version: newTopo.Version, Topology: newTopo, Rules: cfg.Rules}
	if err := source.Engine.HotReloadConfig(ctx, newCfg); err != nil {
		t.Fatal(err)
	}
	putSnapshotRow(t, source.Engine.DB(), "a", "before")
	n, err := source.PushSnapshotToTarget(ctx, "orders", newTopo.Nodes["east"])
	if err != nil || n != 1 || configRequests.Load() != 1 || pageRequests.Load() != 2 {
		t.Fatalf("applied=%d config requests=%d page requests=%d err=%v", n, configRequests.Load(), pageRequests.Load(), err)
	}
	if cfg := target.Engine.Config(); cfg.Version != newCfg.Version {
		t.Fatalf("target did not activate snapshot configuration, got v%d", cfg.Version)
	}
	row, err := target.Engine.DB().GetRowByPK(ctx, "orders", "id", "a")
	if err != nil || row["value"] != "before" {
		t.Fatalf("fallback did not retry the original page: %+v, %v", row, err)
	}
}

func TestOnlineSnapshotRejectsChangedConfigAndPinsOutbox(t *testing.T) {
	ctx := context.Background()
	source, target, cfg := snapshotAgents(t)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg = activateSnapshotEndpoints(t, source, target, cfg, addr, "")
	src, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	putSnapshotRow(t, source.Engine.DB(), "a", "first")
	putSnapshotRow(t, source.Engine.DB(), "b", "second")
	if _, err := source.Engine.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}
	p, err := target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", "", "", 1)
	if err != nil || p.Boundary == nil || !p.HasMore {
		t.Fatalf("open = %+v, %v", p, err)
	}
	source.SetTuning(RuntimeTuning{OutboxMaxRetentionDays: 1})
	if err := source.Engine.DB().ExecDDL(ctx, "UPDATE _sync_outbox SET created_at = '2000-01-01 00:00:00'"); err != nil {
		t.Fatal(err)
	}
	if report, err := source.RunSidecarGC(ctx); err != nil || report.OutboxDeleted != 0 {
		t.Fatalf("GC crossed the snapshot pin: %+v, %v", report, err)
	}
	cfg = activateSnapshotEndpoints(t, source, target, cfg, addr, "")
	if _, err := target.Engine.ApplySnapshotPage(ctx, p, "hq", 0); !errors.Is(err, engine.ErrSnapshotConfigChanged) {
		t.Fatalf("target accepted a stale snapshot: %v", err)
	}
	_, err = target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, cfg.Topology.Nodes["hq"], east, "orders", p.NextPK, p.Boundary.ID, 1)
	var peerErr *transport.PeerHTTPError
	if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusConflict || peerErr.ErrorCode != "SNAPSHOT_CONFIG_CHANGED" {
		t.Fatalf("source did not reject a changed configuration: %v", err)
	}
	if report, err := source.RunSidecarGC(ctx); err != nil || report.OutboxDeleted != 2 {
		t.Fatalf("GC did not resume after the session closed: %+v, %v", report, err)
	}
	_, err = target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, cfg.Topology.Nodes["hq"], east, "orders", p.NextPK, p.Boundary.ID, 1)
	if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusGone || peerErr.ErrorCode != "SNAPSHOT_EXPIRED" {
		t.Fatalf("closed read view was reopened from an old cursor: %v", err)
	}
}

func TestOnlineSnapshotResumesAfterTransientFailureAndRejectsAnotherPeer(t *testing.T) {
	ctx := context.Background()
	source, target, cfg := snapshotAgents(t)
	sourceMux := http.NewServeMux()
	source.RegisterDataPlaneRoutes(sourceMux)
	var eastContinuations atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("snapshot_id") != "" &&
			r.URL.Query().Get("for_node") == "east" && eastContinuations.Add(1) == 1 {
			http.Error(w, "transient link interruption", http.StatusServiceUnavailable)
			return
		}
		sourceMux.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cfg = activateSnapshotEndpoints(t, source, target, cfg, ts.URL, "")
	src, east, west := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"], cfg.Topology.Nodes["west"]
	putSnapshotRow(t, source.Engine.DB(), "a", "first")
	putSnapshotRow(t, source.Engine.DB(), "b", "before")
	p1, err := target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", "", "", 1)
	if err != nil || p1.Boundary == nil || !p1.HasMore {
		t.Fatalf("first page: %+v %v", p1, err)
	}
	putSnapshotRow(t, source.Engine.DB(), "b", "after")
	westClient := transport.NewPeerClient("west", snapshotSecret, false)
	_, err = westClient.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, west, "orders", p1.NextPK, p1.Boundary.ID, 1)
	var peerErr *transport.PeerHTTPError
	if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusGone {
		t.Fatalf("another peer used the snapshot token: %v", err)
	}
	p2, err := target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", p1.NextPK, p1.Boundary.ID, 1)
	if err != nil || eastContinuations.Load() != 2 || p2.Boundary == nil || *p2.Boundary != *p1.Boundary ||
		len(p2.Rows) != 1 || p2.Rows[0]["value"] != "before" {
		t.Fatalf("continuation did not retry the same read view: %+v, %v", p2, err)
	}
	source.SetOnline(false)
	source.SetOnline(true)
	_, err = target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", p2.NextPK, p1.Boundary.ID, 1)
	if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusGone {
		t.Fatalf("paused read session survived reconnect: %v", err)
	}
}

func TestOnlineSnapshotInvalidatesViewOnLeaseHandoff(t *testing.T) {
	ctx := context.Background()
	source, _, _ := snapshotAgents(t)
	old := source.EnableActiveStandbyLease("old", time.Minute)
	if leader, err := old.TryAcquireOrRenew(ctx); err != nil || !leader {
		t.Fatalf("initial lease: %v %v", leader, err)
	}
	putSnapshotRow(t, source.Engine.DB(), "a", "first")
	first, err := source.openOnlineSnapshot(ctx, "orders", "east")
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Release(ctx); err != nil {
		t.Fatal(err)
	}
	next := source.EnableActiveStandbyLease("new", time.Minute)
	if leader, err := next.TryAcquireOrRenew(ctx); err != nil || !leader {
		t.Fatalf("lease handoff: %v %v", leader, err)
	}
	if _, err := source.readOnlineSnapshot(ctx, first, "", 1); !errors.Is(err, errSnapshotExpired) {
		t.Fatalf("view survived its lease term: %v", err)
	}
	source.closeOnlineSnapshot(first)
	second, err := source.openOnlineSnapshot(ctx, "orders", "east")
	if err != nil || second.boundary.ID == first.boundary.ID || second.boundary.NodeEpoch != first.boundary.NodeEpoch {
		t.Fatalf("new leader view: %+v %v", second, err)
	}
	source.closeOnlineSnapshot(second)
}

func TestOnlineSnapshotLimitsSessionsAndPageBytes(t *testing.T) {
	ctx := context.Background()
	source, target, cfg := snapshotAgents(t)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg = activateSnapshotEndpoints(t, source, target, cfg, addr, "")
	src, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	for _, id := range []string{"a", "b"} {
		putSnapshotRow(t, source.Engine.DB(), id, strings.Repeat("x", 700))
	}
	putSnapshotRow(t, source.Engine.DB(), "c", strings.Repeat("x", 2500))
	target.Client.SetMaxBodyBytes(1500)
	open := func() (*model.SnapshotPage, error) {
		return target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", "", "", 3)
	}
	for range maxOnlineSnapshots {
		p, err := open()
		if err != nil || p.Boundary == nil || len(p.Rows) != 1 || p.NextPK != "a" || !p.HasMore {
			t.Fatalf("page did not shrink to its byte limit: %+v, %v", p, err)
		}
	}
	var peerErr *transport.PeerHTTPError
	if _, err := open(); !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusServiceUnavailable || peerErr.ErrorCode != "SNAPSHOT_BUSY" {
		t.Fatalf("session limit was not enforced: %v", err)
	}
	source.SetOnline(false)
	source.SetOnline(true)
	p, err := open()
	if err != nil || p.Boundary == nil {
		t.Fatalf("session slots did not recover after cancellation: %+v, %v", p, err)
	}
	p2, err := target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", p.NextPK, p.Boundary.ID, 3)
	if err != nil || p2.Boundary == nil || *p2.Boundary != *p.Boundary || len(p2.Rows) != 1 || p2.NextPK != "b" || !p2.HasMore {
		t.Fatalf("smaller page did not retain its boundary: %+v, %v", p2, err)
	}
	_, err = target.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, src, east, "orders", p2.NextPK, p.Boundary.ID, 3)
	if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusRequestEntityTooLarge || peerErr.ErrorCode != "SNAPSHOT_PAGE_TOO_LARGE" {
		t.Fatalf("single oversized row lacked its failure reason: %v", err)
	}
	if _, err := source.findOnlineSnapshot(p.Boundary.ID, "", "orders", "east"); !errors.Is(err, errSnapshotExpired) {
		t.Fatalf("oversized row left its read view active: %v", err)
	}
}
