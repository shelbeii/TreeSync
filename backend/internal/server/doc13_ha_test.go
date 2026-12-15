package server

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

type reviewSlowBusinessWrite struct {
	storage.DBAdapter
	started chan struct{}
	resume  chan struct{}
}

func (d reviewSlowBusinessWrite) AdminRequests() storage.AdminRequestStore {
	return storage.NewAdminRequestStore(d.DBAdapter)
}

func (d reviewSlowBusinessWrite) DirectUpsertRow(ctx context.Context, table, pk string, row map[string]any) error {
	close(d.started)
	select {
	case <-d.resume:
		return d.DBAdapter.DirectUpsertRow(ctx, table, pk, row)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestDoc13HATakeoverFencesInFlightMutation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ha.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.ExecDDL(ctx, "CREATE TABLE demo_orders (id TEXT PRIMARY KEY, status TEXT)"); err != nil {
		t.Fatal(err)
	}
	tc, err := topology.NewTopology(1, []*topology.Node{{ID: "hq", Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: tc, Rules: []*rules.SyncRule{{ID: "orders", TableName: "demo_orders", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast}}}
	delayed := reviewSlowBusinessWrite{DBAdapter: db, started: make(chan struct{}), resume: make(chan struct{})}
	resumeClosed := false
	defer func() {
		if !resumeClosed {
			close(delayed.resume)
		}
	}()
	makeAgent := func(store storage.DBAdapter) (*NodeAgent, *http.ServeMux) {
		eng, err := engine.NewNodeEngine(ctx, "hq", store, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { eng.Close() })
		agent := NewNodeAgent(eng, "local-ha-check", false, time.Second)
		t.Cleanup(agent.Stop)
		agent.SetLeaseDB(db)
		mux := http.NewServeMux()
		agent.RegisterDataPlaneRoutes(mux)
		return agent, mux
	}
	old, oldHandler := makeAgent(delayed)
	newAgent, newHandler := makeAgent(db)
	first := old.EnableActiveStandbyLease("old", 2*time.Second)
	next := newAgent.EnableActiveStandbyLease("new", 2*time.Second)
	firstTime := time.Now()
	first.nowFn = func() time.Time { return firstTime }
	next.nowFn = func() time.Time { return firstTime.Add(2 * first.TTL()) }
	if ok, err := first.TryAcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("old election ok=%t err=%v", ok, err)
	}
	doWork := func(handler http.Handler, value string) int {
		body := []byte("{\"id\":\"n1\",\"status\":\"" + value + "\"}")
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows?table=demo_orders", bytes.NewReader(body)).WithContext(ctx)
		transport.SignRequest(req, "local-ha-check", "hq", body)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	finished := make(chan int, 1)
	go func() { finished <- doWork(oldHandler, "old-before-promotion") }()
	select {
	case <-delayed.started:
	case <-ctx.Done():
		t.Fatal("old request did not enter business operation")
	}
	if ok, err := next.TryAcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("new election ok=%t err=%v", ok, err)
	}
	if ok, err := first.TryAcquireOrRenew(ctx); err != nil || ok {
		t.Fatalf("old node should be demoted ok=%t err=%v", ok, err)
	}
	newStatus := doWork(newHandler, "new-leader")
	resumeClosed = true
	close(delayed.resume)
	var previousStatus int
	select {
	case previousStatus = <-finished:
	case <-ctx.Done():
		t.Fatal("previous write did not finish")
	}
	row, err := db.GetRowByPK(ctx, "demo_orders", "id", "n1")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("term old=%d new=%d old_is_leader=%t new_status=%d old_status=%d final=%+v", first.FencingTerm(), next.FencingTerm(), old.IsLeader(), newStatus, previousStatus, row)
	if newStatus != http.StatusOK || previousStatus != http.StatusServiceUnavailable || row["status"] != "new-leader" {
		t.Fatal("former leader must not overwrite a mutation after takeover")
	}
}
