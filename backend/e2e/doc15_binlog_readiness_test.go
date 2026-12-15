//go:build dbmatrix

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/console"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/testutil"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestMatrix_Doc15BinlogReadinessAndRecovery(t *testing.T) {
	primaryDSN, replacementDSN := os.Getenv("MATRIX_MYSQL84_DSN"), os.Getenv("MATRIX_MYSQL80_DSN")
	if primaryDSN == "" || replacementDSN == "" {
		t.Skip("isolated MySQL 8.4 and 8.0 fixtures are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	suffix := fmt.Sprint(time.Now().UnixNano())
	meta, table := "doc15_cdc_ready_"+suffix, "doc15_orders_"+suffix
	ddl := "CREATE TABLE " + table + " (id VARCHAR(40) PRIMARY KEY, value VARCHAR(40))"
	primary := waitAdapter(t, "mysql", primaryDSN, "", meta).(*storage.MySQLAdapter)
	replacement := waitAdapter(t, "mysql", replacementDSN, "", meta).(*storage.MySQLAdapter)
	for _, db := range []*storage.MySQLAdapter{primary, replacement} {
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = db.ExecDDL(context.Background(), "DROP TABLE IF EXISTS "+table)
			_ = db.ExecDDL(context.Background(), "DROP DATABASE IF EXISTS "+meta)
		})
	}
	primaryConfig, err := mysqldriver.ParseDSN(primaryDSN)
	if err != nil {
		t.Fatal(err)
	}
	replacementConfig, err := mysqldriver.ParseDSN(replacementDSN)
	if err != nil {
		t.Fatal(err)
	}
	primaryAddr := primaryConfig.Addr
	proxy := testutil.StartSwitchingTCPProxy(t, primaryAddr)
	primaryConfig.Addr = proxy.Addr()

	var sourceMux atomic.Pointer[http.ServeMux]
	httpSource := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sourceMux.Load().ServeHTTP(w, r)
	}))
	defer httpSource.Close()
	const secret = "doc15-readiness-test"
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true, Endpoint: httpSource.URL, DB: topology.DBConfig{CaptureMode: topology.CaptureMySQLBinlog}},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportDirectPushPull},
	})
	if err != nil {
		t.Fatal(err)
	}
	config := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{{
		ID: "orders", TableName: table, PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}}
	bootSource := func() (*server.NodeAgent, http.Handler, func()) {
		t.Helper()
		db, err := storage.NewMySQLAdapterWithOptions(primaryConfig.FormatDSN(), meta)
		if err != nil {
			t.Fatal(err)
		}
		eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureMySQLBinlog, config)
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		a := server.NewNodeAgent(eng, secret, false, time.Hour)
		mux := http.NewServeMux()
		a.RegisterDataPlaneRoutes(mux)
		sourceMux.Store(mux)
		m := cluster.NewStandaloneManager(a, config)
		t.Cleanup(m.Close)
		return a, console.NewServer(m).Handler(), m.Close
	}
	branchDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "east.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer branchDB.Close()
	if err := branchDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	branch, err := engine.NewNodeEngine(ctx, "east", branchDB, topology.CaptureTriggerOutbox, config)
	if err != nil {
		t.Fatal(err)
	}
	target := server.NewNodeAgent(branch, secret, false, time.Hour)
	defer target.Stop()
	rootNode, east := topo.Nodes["hq"], topo.Nodes["east"]
	root, control, stopRoot := bootSource()

	probe := func(h http.Handler, path string) (int, server.NodeReadiness) {
		t.Helper()
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx))
		var result server.NodeReadiness
		if err := json.Unmarshal(r.Body.Bytes(), &result); err != nil {
			t.Fatalf("%s readiness payload: %s (%v)", path, r.Body.String(), err)
		}
		return r.Code, result
	}
	waitReady := func(desc string, code int, state, reason string, dbOK bool) {
		t.Helper()
		var result server.NodeReadiness
		var status int
		for range 120 {
			status, result = probe(sourceMux.Load(), "/api/v1/sync/readyz")
			if status == code && result.Ready == (code == http.StatusOK) && result.DBOK == dbOK && result.Capture.State == state && result.Capture.Code == reason {
				otherCode, other := probe(control, "/readyz")
				if otherCode == status && other == result {
					return
				}
			}
			time.Sleep(75 * time.Millisecond)
		}
		t.Fatalf("%s: readiness HTTP %d %+v", desc, status, result)
	}
	waitRow := func(id, value string) {
		t.Helper()
		for range 100 {
			if err := target.SyncOnce(ctx); err != nil {
				t.Fatal(err)
			}
			row, err := branchDB.GetRowByPK(ctx, table, "id", id)
			if err != nil {
				t.Fatal(err)
			}
			if row != nil && row["value"] == value {
				return
			}
			time.Sleep(75 * time.Millisecond)
		}
		t.Fatalf("target did not replicate %s = %s", id, value)
	}
	insert := func(db *storage.MySQLAdapter, id, val string) {
		t.Helper()
		if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": id, "value": val}); err != nil {
			t.Fatal(err)
		}
	}
	assertUnavailable := func(err error, operation string) {
		t.Helper()
		var peerErr *transport.PeerHTTPError
		if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusServiceUnavailable || peerErr.ErrorCode != transport.CaptureUnavailableCode {
			t.Fatalf("%s did not return CDC_UNAVAILABLE: %v", operation, err)
		}
		for range 4 {
			target.RecordPeerProbe("hq", err)
		}
		if target.IsPeerDetectedOffline("hq") {
			t.Fatalf("%s CDC fault was classified as a broken peer network", operation)
		}
	}
	triggerWithSameID := func() *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/sync/trigger", nil).WithContext(ctx)
		r.Header.Set(transport.HeaderRequestID, "readiness-admission-retry")
		transport.SignRequest(r, secret, "hq", nil)
		w := httptest.NewRecorder()
		sourceMux.Load().ServeHTTP(w, r)
		return w
	}

	waitReady("initial stream", http.StatusOK, "streaming", "", true)
	insert(primary, "initial", "delivered")
	waitRow("initial", "delivered")
	confirmed, err := branchDB.GetCheckpoint(ctx, "hq", "pull")
	if err != nil || confirmed <= 0 {
		t.Fatalf("target did not confirm initial event: %d %v", confirmed, err)
	}
	root.SetLeaseDB(replacement)
	waitReady("lease pool points at the replacement", http.StatusServiceUnavailable, "blocked", cdc.BinlogSourceChangedCode, true)
	_, err = target.Client.Pull(ctx, topo, rootNode, east, confirmed, 20)
	assertUnavailable(err, "pull with an inconsistent lease pool")
	if w := triggerWithSameID(); w.Code != http.StatusServiceUnavailable || w.Header().Get("X-TreeSync-Error") != transport.CaptureUnavailableCode {
		t.Fatalf("trigger admission did not reject the lease source: HTTP %d %s", w.Code, w.Body.String())
	}
	root.SetLeaseDB(nil)
	waitReady("lease pool corrected", http.StatusOK, "streaming", "", true)
	if w := triggerWithSameID(); w.Code != http.StatusOK || w.Header().Get("X-TreeSync-Idempotent-Replay") != "" {
		t.Fatalf("recovered trigger did not execute with the original request ID: HTTP %d %s", w.Code, w.Body.String())
	}

	proxy.SwitchTo("")
	waitReady("disconnected stream", http.StatusServiceUnavailable, "reconnecting", cdc.BinlogReconnectingCode, false)
	insert(primary, "while-disconnected", "same source")
	proxy.SwitchTo(primaryAddr)
	waitReady("reconnected to original source", http.StatusOK, "streaming", "", true)
	waitRow("while-disconnected", "same source")
	confirmed, err = branchDB.GetCheckpoint(ctx, "hq", "pull")
	if err != nil || confirmed <= 0 {
		t.Fatalf("target did not confirm the reconnect event: %d %v", confirmed, err)
	}
	ver, saved, found, err := primary.LoadConfig(ctx, "binlog_checkpoint")
	if err != nil || !found {
		t.Fatalf("original checkpoint missing: %v", err)
	}
	insert(primary, "after-cutover", "original source")
	proxy.SwitchTo(replacementConfig.Addr)
	waitReady("connected to the wrong source", http.StatusServiceUnavailable, "blocked", cdc.BinlogSourceChangedCode, true)
	status, err := target.Client.Health(ctx, topo, rootNode, east)
	if err != nil || status.Capture == nil || status.Capture.Ready || status.Capture.Code != cdc.BinlogSourceChangedCode {
		t.Fatalf("signed health did not report the capture fault: %+v %v", status, err)
	}
	_, err = target.Client.Pull(ctx, topo, rootNode, east, confirmed, 20)
	assertUnavailable(err, "pull from blocked source")
	_, err = target.Client.Push(ctx, topo, rootNode, east, []model.SyncEvent{{
		EventID: "directed-at-wrong-db", TableName: table, PKColumn: "id", PKValue: "must-not-apply", Op: model.OpInsert,
		AfterData: map[string]any{"id": "must-not-apply", "value": "blocked"}, HLC: branch.Clock().Now(), OriginNodeID: "east", ConfigVersion: 1,
	}})
	assertUnavailable(err, "push to blocked source")
	assertUnavailable(root.Client.TriggerRemoteSync(ctx, topo, rootNode, rootNode), "trigger of blocked source")
	fullTree := httptest.NewRecorder()
	control.ServeHTTP(fullTree, httptest.NewRequest(http.MethodPost, "/api/v1/sync/trigger", nil).WithContext(ctx))
	var syncResult struct {
		Status string            `json:"status"`
		Errors map[string]string `json:"errors"`
	}
	if fullTree.Code != http.StatusOK || json.Unmarshal(fullTree.Body.Bytes(), &syncResult) != nil || syncResult.Status != "incomplete" ||
		!strings.Contains(syncResult.Errors["hq"], cdc.BinlogSourceChangedCode) {
		t.Fatalf("console reported a successful full-tree sync while local capture was blocked: HTTP %d %+v", fullTree.Code, syncResult)
	}
	if _, err := root.Engine.PullForPeer(ctx, "east", confirmed, 20); err == nil {
		t.Fatal("engine pull reported success while its Binlog reader was blocked")
	}
	if p, err := branchDB.GetCheckpoint(ctx, "hq", "pull"); err != nil || p != confirmed {
		t.Fatalf("failed capture advanced the peer checkpoint: %d %v", p, err)
	}
	if v, raw, _, err := primary.LoadConfig(ctx, "binlog_checkpoint"); err != nil || v != ver || string(raw) != string(saved) {
		t.Fatalf("failed capture changed the durable source checkpoint: %d %v", v, err)
	}
	if row, err := replacement.GetRowByPK(ctx, table, "id", "must-not-apply"); err != nil || row != nil {
		t.Fatalf("blocked push wrote to the replacement: %+v %v", row, err)
	}

	stopRoot()
	proxy.SwitchTo(primaryAddr)
	_, control, _ = bootSource()
	waitReady("restarted on the original source", http.StatusOK, "streaming", "", true)
	waitRow("after-cutover", "original source")
}
