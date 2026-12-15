package server

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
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

// signWithoutRequestID crafts an HMAC-signed request that intentionally omits X-TreeSync-Request-ID
// (simulating an old/malicious client hitting a protected data-plane admin write endpoint).
func signWithoutRequestID(req *http.Request, secret, nodeID string, body []byte, at time.Time) {
	ts := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(nodeID + "|" + ts + "|" + req.Method + "|" + req.URL.RequestURI() + "|"))
	mac.Write(body)
	req.Header.Set(transport.HeaderNodeID, nodeID)
	req.Header.Set(transport.HeaderTimestamp, ts)
	req.Header.Set(transport.HeaderSignature, hex.EncodeToString(mac.Sum(nil)))
}

// TS-DOC-14 P2-4 & P1-2 HTTP Boundary:
//  1. Management write endpoints enforce a short validity window (5m) and return 401 + REQUEST_EXPIRED when stale.
//  2. Management write endpoints require X-TreeSync-Request-ID when HMAC auth is active (400 + MISSING_REQUEST_ID).
//  3. Replaying the exact same X-TreeSync-Request-ID + payload executes the side effect strictly ONCE and returns
//     the cached 2xx response with X-TreeSync-Idempotent-Replay: true.
//  4. Reusing X-TreeSync-Request-ID with a different body OR query string returns 409 + REQUEST_ID_CONFLICT.
//  5. Business replication endpoints (/push, /pull) retain the ±24h offline catch-up window.
//  6. /api/v1/sync/snapshot/apply rejects future-HLC snapshots with HTTP 400 + X-TreeSync-Error: SNAPSHOT_CLOCK_DRIFT.
func TestDoc14_P2_4_AdminWriteReplayWindowAndIdempotency(t *testing.T) {
	ctx := context.Background()
	const secret = "doc14-admin-replay-secret"

	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE biz_orders (id TEXT PRIMARY KEY, title TEXT, amount INTEGER)`); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Online: true},
		{ID: "branch-east", Name: "East", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:         "r-orders",
				TableName:  "biz_orders",
				PrimaryKey: "id",
				Enabled:    true,
				ScopeType:  rules.ScopeSubtreeRouted,
				OwnerMode:  rules.OwnerModeAutoOrigin,
				Direction:  rules.DirectionBidirectional,
			},
		},
	}

	eng, err := engine.NewNodeEngine(ctx, "branch-east", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, secret, false, time.Hour)
	defer agent.Stop()
	agent.SetAdminWriteMaxSkew(5 * time.Minute)

	mux := http.NewServeMux()
	agent.RegisterDataPlaneRoutes(mux)

	// The management routes accept only their declared methods.
	for _, path := range []string{"/api/v1/sync/trigger", "/api/v1/sync/schema/discover", "/api/v1/sync/config/apply", "/api/v1/sync/table/rows"} {
		invalid := httptest.NewRequest(http.MethodPut, path, nil)
		got := httptest.NewRecorder()
		mux.ServeHTTP(got, invalid)
		if got.Code != http.StatusMethodNotAllowed {
			t.Fatalf("PUT %s = %d, want 405", path, got.Code)
		}
	}

	// --- Case 1: Expired management write (>5m skew) -> 401 REQUEST_EXPIRED ---
	expiredBody := []byte(`{"id":"ORD-EXPIRED","title":"stale","amount":10}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows?table=biz_orders", bytes.NewReader(expiredBody))
	req.Header.Set(transport.HeaderRequestID, "req-expired-1")
	transport.SignRequestAt(req, secret, "group-hq", expiredBody, time.Now().Add(-6*time.Minute))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || rec.Header().Get("X-TreeSync-Error") != "REQUEST_EXPIRED" {
		t.Fatalf("expected 401 REQUEST_EXPIRED for 6m-old admin write, got %d hdr=%q body=%s",
			rec.Code, rec.Header().Get("X-TreeSync-Error"), rec.Body.String())
	}
	if row, _ := db.GetRowByPK(ctx, "biz_orders", "id", "ORD-EXPIRED"); row != nil {
		t.Fatalf("expired admin write must not mutate table, got %+v", row)
	}

	// --- Case 2: Missing X-TreeSync-Request-ID -> 400 MISSING_REQUEST_ID ---
	noIDBody := []byte(`{"id":"ORD-NOID","title":"missing-req-id","amount":20}`)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows?table=biz_orders", bytes.NewReader(noIDBody))
	signWithoutRequestID(req, secret, "group-hq", noIDBody, time.Now())
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || rec.Header().Get("X-TreeSync-Error") != "MISSING_REQUEST_ID" {
		t.Fatalf("expected 400 MISSING_REQUEST_ID, got %d hdr=%q body=%s",
			rec.Code, rec.Header().Get("X-TreeSync-Error"), rec.Body.String())
	}
	if row, _ := db.GetRowByPK(ctx, "biz_orders", "id", "ORD-NOID"); row != nil {
		t.Fatalf("request without X-TreeSync-Request-ID must not mutate table, got %+v", row)
	}

	// During a rolling upgrade, only the opt-in receiver accepts old management
	// requests. Their original signatures are still deduplicated.
	legacyTuning := agent.Tuning()
	legacyTuning.AdminWriteAllowLegacy = true
	agent.SetTuning(legacyTuning)
	legacyTime := time.Now()
	for i := range 2 {
		legacy := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows?table=biz_orders", bytes.NewReader(noIDBody))
		signWithoutRequestID(legacy, secret, "group-hq", noIDBody, legacyTime)
		got := httptest.NewRecorder()
		mux.ServeHTTP(got, legacy)
		if got.Code != http.StatusOK || (i == 1) != (got.Header().Get("X-TreeSync-Idempotent-Replay") == "true") {
			t.Fatalf("legacy request %d: status=%d body=%s", i, got.Code, got.Body.String())
		}
	}
	legacyTuning.AdminWriteAllowLegacy = false
	agent.SetTuning(legacyTuning)

	// New clients retain the same base HMAC understood by old receivers. The extra
	// signed request-ID proof does not change the historical authorization header.
	oldWire := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows?table=biz_orders", nil)
	signWithoutRequestID(oldWire, secret, "group-hq", noIDBody, legacyTime)
	newWire := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows?table=biz_orders", nil)
	transport.SignRequestAt(newWire, secret, "group-hq", noIDBody, legacyTime)
	if newWire.Header.Get(transport.HeaderSignature) != oldWire.Header.Get(transport.HeaderSignature) ||
		newWire.Header.Get(transport.HeaderRequestSignature) == "" {
		t.Fatal("new client must send both a legacy-compatible base HMAC and a request ID proof")
	}

	// --- Case 3: Exact replay of stateful admin write executes strictly ONCE and replays cached 2xx ---
	// Seed row first so ownership/assign emits a real sidecar ownership event into _sync_outbox!
	if err := db.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "ORD-1", "title": "first", "amount": 100}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "ORD-2", "title": "second", "amount": 200}); err != nil {
		t.Fatal(err)
	}
	outboxBefore := eng.RuntimeStats(ctx).OutboxSeq

	assignBody, _ := json.Marshal(transport.AssignOwnerRequest{
		TableName:   "biz_orders",
		PKValue:     "ORD-1",
		OwnerNodeID: "branch-east",
	})
	sendAssign := func(reqID string, body []byte, at time.Time) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/sync/ownership/assign", bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set(transport.HeaderRequestID, reqID)
		transport.SignRequestAt(r, secret, "group-hq", body, at)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}

	firstRec := sendAssign("req-assign-001", assignBody, time.Now())
	if firstRec.Code != http.StatusOK {
		t.Fatalf("first ownership/assign expected 200, got %d body=%s", firstRec.Code, firstRec.Body.String())
	}
	outboxAfterFirst := eng.RuntimeStats(ctx).OutboxSeq
	if outboxAfterFirst <= outboxBefore {
		t.Fatalf("expected ownership/assign to emit an outbox event (before=%d after=%d)", outboxBefore, outboxAfterFirst)
	}

	// Replay exact same request (even re-signed with a newer timestamp 5s later!) -> MUST NOT re-execute!
	replayRec := sendAssign("req-assign-001", assignBody, time.Now().Add(5*time.Second))
	if replayRec.Code != http.StatusOK || replayRec.Header().Get("X-TreeSync-Idempotent-Replay") != "true" {
		t.Fatalf("expected 200 idempotent replay, got %d replayHdr=%q body=%s",
			replayRec.Code, replayRec.Header().Get("X-TreeSync-Idempotent-Replay"), replayRec.Body.String())
	}
	if replayRec.Body.String() != firstRec.Body.String() {
		t.Fatalf("idempotent replay body mismatch: first=%s replay=%s", firstRec.Body.String(), replayRec.Body.String())
	}
	outboxAfterReplay := eng.RuntimeStats(ctx).OutboxSeq
	if outboxAfterReplay != outboxAfterFirst {
		t.Fatalf("DUPLICATE EXECUTION: outbox advanced on idempotent replay (%d -> %d)", outboxAfterFirst, outboxAfterReplay)
	}

	// A replacement agent with the same sidecar must still return the recorded
	// result. Swap back for the remaining checks on the original routing instance.
	originalMux := mux
	replacement := NewNodeAgent(eng, secret, false, time.Hour)
	defer replacement.Stop()
	mux = http.NewServeMux()
	replacement.RegisterDataPlaneRoutes(mux)
	restarted := sendAssign("req-assign-001", assignBody, time.Now())
	mux = originalMux
	if restarted.Code != http.StatusOK || restarted.Body.String() != firstRec.Body.String() ||
		restarted.Header().Get("X-TreeSync-Idempotent-Replay") != "true" ||
		eng.RuntimeStats(ctx).OutboxSeq != outboxAfterFirst {
		t.Fatalf("replacement agent lost the persisted receipt: status=%d body=%s", restarted.Code, restarted.Body.String())
	}

	// --- Case 4a: Same X-TreeSync-Request-ID with DIFFERENT body -> 409 REQUEST_ID_CONFLICT ---
	alteredBody, _ := json.Marshal(transport.AssignOwnerRequest{
		TableName:   "biz_orders",
		PKValue:     "ORD-2",
		OwnerNodeID: "group-hq",
	})
	conflictRec := sendAssign("req-assign-001", alteredBody, time.Now())
	if conflictRec.Code != http.StatusConflict || conflictRec.Header().Get("X-TreeSync-Error") != "REQUEST_ID_CONFLICT" {
		t.Fatalf("expected 409 REQUEST_ID_CONFLICT for altered body, got %d hdr=%q body=%s",
			conflictRec.Code, conflictRec.Header().Get("X-TreeSync-Error"), conflictRec.Body.String())
	}

	// --- Case 4b: Same X-TreeSync-Request-ID with DIFFERENT query params (DELETE row) -> 409 REQUEST_ID_CONFLICT ---
	del1 := httptest.NewRequest(http.MethodDelete, "/api/v1/sync/table/rows?table=biz_orders&pk=ORD-1", nil)
	del1.Header.Set(transport.HeaderRequestID, "req-del-001")
	transport.SignRequest(del1, secret, "group-hq", nil)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, del1)
	if rec.Code != http.StatusOK {
		t.Fatalf("first DELETE ORD-1 expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}

	del2 := httptest.NewRequest(http.MethodDelete, "/api/v1/sync/table/rows?table=biz_orders&pk=ORD-2", nil)
	del2.Header.Set(transport.HeaderRequestID, "req-del-001")
	transport.SignRequest(del2, secret, "group-hq", nil)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, del2)
	if rec.Code != http.StatusConflict || rec.Header().Get("X-TreeSync-Error") != "REQUEST_ID_CONFLICT" {
		t.Fatalf("expected 409 REQUEST_ID_CONFLICT for altered DELETE query, got %d hdr=%q body=%s",
			rec.Code, rec.Header().Get("X-TreeSync-Error"), rec.Body.String())
	}
	if row, _ := db.GetRowByPK(ctx, "biz_orders", "id", "ORD-2"); row == nil {
		t.Fatalf("ORD-2 must remain untouched after conflicting DELETE request-id reuse")
	}

	// --- Case 5: Business replication (/push & /pull) retains ±24h offline catch-up tolerance ---
	twoHoursAgo := time.Now().Add(-2 * time.Hour)
	pushBody, _ := json.Marshal(map[string]any{"from_node_id": "group-hq", "events": []model.SyncEvent{}})
	pushReq := httptest.NewRequest(http.MethodPost, "/api/v1/sync/push", bytes.NewReader(pushBody))
	pushReq.Header.Set("Content-Type", "application/json")
	transport.SignRequestAt(pushReq, secret, "group-hq", pushBody, twoHoursAgo)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, pushReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 2h-old /push to succeed within ±24h data-plane window, got %d body=%s", rec.Code, rec.Body.String())
	}

	pullReq := httptest.NewRequest(http.MethodGet, "/api/v1/sync/pull?for_node=group-hq&after_seq=0&limit=10", nil)
	transport.SignRequestAt(pullReq, secret, "group-hq", nil, twoHoursAgo)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, pullReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 2h-old /pull to succeed within ±24h data-plane window, got %d body=%s", rec.Code, rec.Body.String())
	}

	// --- Case 6 (P1-2 HTTP boundary): /api/v1/sync/snapshot/apply rejects future-HLC with HTTP 400 SNAPSHOT_CLOCK_DRIFT ---
	futureHLC := hlc.Timestamp{
		PhysicalMS: time.Now().Add(48 * time.Hour).UnixMilli(),
		Logical:    0,
		NodeID:     "group-hq",
	}
	snapBody, _ := json.Marshal(map[string]any{
		"origin_node_id": "group-hq",
		"origin_level":   0,
		"page": model.SnapshotPage{
			TableName:   "biz_orders",
			PKColumn:    "id",
			SnapshotHLC: futureHLC,
			Rows:        []map[string]any{{"id": "ORD-FUTURE", "title": "poison", "amount": 999}},
		},
	})
	snapReq := httptest.NewRequest(http.MethodPost, "/api/v1/sync/snapshot/apply", bytes.NewReader(snapBody))
	snapReq.Header.Set("Content-Type", "application/json")
	transport.SignRequest(snapReq, secret, "group-hq", snapBody)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, snapReq)
	if rec.Code != http.StatusBadRequest || rec.Header().Get("X-TreeSync-Error") != "SNAPSHOT_CLOCK_DRIFT" {
		t.Fatalf("expected 400 SNAPSHOT_CLOCK_DRIFT for future snapshot, got %d hdr=%q body=%s",
			rec.Code, rec.Header().Get("X-TreeSync-Error"), rec.Body.String())
	}
	if row, _ := db.GetRowByPK(ctx, "biz_orders", "id", "ORD-FUTURE"); row != nil {
		t.Fatalf("rejected future snapshot must not insert row: %+v", row)
	}

	// --- Case 7: PeerClient end-to-end auto-stamps X-TreeSync-Request-ID and circuit-breaker classification ---
	ts := httptest.NewServer(mux)
	defer ts.Close()
	topoLive := topo.Clone()
	topoLive.Nodes["branch-east"].Endpoint = ts.URL
	pc := transport.NewPeerClient("group-hq", secret, false)
	defer pc.Close()
	if err := pc.UpsertRemoteTableRow(ctx, topoLive, topoLive.Nodes["branch-east"], topoLive.Nodes["group-hq"], "biz_orders", map[string]any{
		"id": "ORD-CLIENT", "title": "via-peer-client", "amount": 77,
	}); err != nil {
		t.Fatalf("PeerClient.UpsertRemoteTableRow failed against replay-guarded server: %v", err)
	}
	if !transport.IsAuthOrConfigError(&transport.RequestExpiredError{DeltaSec: 360, MaxSkew: 5 * time.Minute, AdminPath: true}) {
		t.Fatal("RequestExpiredError must be exempted from peer circuit breaker")
	}
	if !transport.IsAuthOrConfigError(&transport.PeerHTTPError{PeerID: "branch-east", StatusCode: http.StatusConflict, Body: "request_id already used with different payload"}) {
		t.Fatal("409 request_id conflict must be exempted from peer circuit breaker")
	}
	if !transport.IsAuthOrConfigError(&transport.PolicyBlockedError{FromNodeID: "station-e1", ToNodeID: "group-hq", Reason: "firewall blocked"}) {
		t.Fatal("PolicyBlockedError must be exempted from peer circuit breaker")
	}
	if strings.TrimSpace((&transport.PolicyBlockedError{FromNodeID: "a", ToNodeID: "b", Reason: "denied"}).Error()) == "" {
		t.Fatal("PolicyBlockedError.Error() must be non-empty")
	}
}
