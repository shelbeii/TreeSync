package cluster

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestStage2_ReverseWSTunnel_SetOnAckBatchEliminatesDuplicateHTTP verifies that in reverse_ws_tunnel mode,
// real-time pushed events confirmed via WS ACK (AckSeqs + connGen) are NOT re-transmitted over HTTP
// during the subsequent periodic SyncOnce cycle — in BOTH parent->child and child->parent directions —
// while still guaranteeing 100% convergence!
func TestStage2_ReverseWSTunnel_SetOnAckBatchEliminatesDuplicateHTTP(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	hqDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "hq.db"))
	if err != nil {
		t.Fatalf("hq db: %v", err)
	}
	defer hqDB.Close()
	brDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "br.db"))
	if err != nil {
		t.Fatalf("br db: %v", err)
	}
	defer brDB.Close()

	ddl := `CREATE TABLE biz_ws (id TEXT PRIMARY KEY, msg TEXT)`
	if err := hqDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatalf("hq ddl: %v", err)
	}
	if err := brDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatalf("br ddl: %v", err)
	}

	rule := &rules.SyncRule{
		ID:               "r-ws",
		TableName:        "biz_ws",
		PrimaryKey:       "id",
		ScopeType:        rules.ScopeBroadcast,
		Direction:        rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
		Enabled:          true,
	}

	hqEng, err := engine.NewNodeEngine(ctx, "hq", hqDB, topology.CaptureTriggerOutbox, nil)
	if err != nil {
		t.Fatalf("hq eng: %v", err)
	}
	defer hqEng.Close()
	brEng, err := engine.NewNodeEngine(ctx, "br", brDB, topology.CaptureTriggerOutbox, nil)
	if err != nil {
		t.Fatalf("br eng: %v", err)
	}
	defer brEng.Close()

	hqAgent := server.NewNodeAgent(hqEng, "ws-dedup-secret", false, 5*time.Second)
	brAgent := server.NewNodeAgent(brEng, "ws-dedup-secret", false, 5*time.Second)

	hqAddr, err := hqAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatalf("hq listen: %v", err)
	}
	defer hqAgent.Stop()
	brAddr, err := brAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatalf("br listen: %v", err)
	}
	defer brAgent.Stop()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Endpoint: hqAddr, Online: true},
		{ID: "br", Name: "Branch", Role: "branch", ParentID: "hq", Endpoint: brAddr, TransportMode: topology.TransportReverseWSTunnel, Online: true},
	})
	if err != nil {
		t.Fatalf("topo: %v", err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}
	if err := hqEng.HotReloadConfig(ctx, cfg); err != nil {
		t.Fatalf("hq reload: %v", err)
	}
	if err := brEng.HotReloadConfig(ctx, cfg); err != nil {
		t.Fatalf("br reload: %v", err)
	}

	// Establish Reverse WS Tunnel from parent (hq) -> child (br)
	if err := hqAgent.Tunnel.DialChild(ctx, "br", brAddr); err != nil {
		t.Fatalf("DialChild: %v", err)
	}

	// Write 5 rows on HQ and 5 rows on BR, capture locally -> triggers real-time WS push in BOTH directions!
	for i := 1; i <= 5; i++ {
		if err := hqDB.DirectUpsertRow(ctx, "biz_ws", "id", map[string]any{"id": fmt.Sprintf("HQ-%d", i), "msg": "from-hq"}); err != nil {
			t.Fatalf("hq insert %d: %v", i, err)
		}
		if err := brDB.DirectUpsertRow(ctx, "biz_ws", "id", map[string]any{"id": fmt.Sprintf("BR-%d", i), "msg": "from-br"}); err != nil {
			t.Fatalf("br insert %d: %v", i, err)
		}
	}
	if _, err := hqEng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("hq capture: %v", err)
	}
	if _, err := brEng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("br capture: %v", err)
	}

	// Wait for both WS hubs to receive ACKs for the real-time pushed micro-batches.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if hqAgent.Tunnel.AcksReceived() >= 1 && brAgent.Tunnel.AcksReceived() >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if hqAgent.Tunnel.AcksReceived() < 1 || brAgent.Tunnel.AcksReceived() < 1 {
		t.Fatalf("expected WS ACKs on both sides, got hq=%d br=%d", hqAgent.Tunnel.AcksReceived(), brAgent.Tunnel.AcksReceived())
	}

	// Now run periodic SyncOnce on HQ: WS-confirmed events in BOTH push & pull MUST be skipped from HTTP re-send!
	hqAgent.SyncOnce(ctx)

	if hqAgent.WSDedupSkippedTotal() < 5 {
		t.Fatalf("expected HQ Push HTTP dedup skipped >= 5 WS-acked events, got %d", hqAgent.WSDedupSkippedTotal())
	}
	if brAgent.WSDedupSkippedTotal() < 5 {
		t.Fatalf("expected BR Pull HTTP dedup skipped >= 5 WS-acked events, got %d", brAgent.WSDedupSkippedTotal())
	}

	// Verify both databases converged to all 10 rows!
	hqRows, err := hqDB.QueryRows(ctx, "biz_ws", "id", "", 50)
	if err != nil || len(hqRows) != 10 {
		t.Fatalf("expected 10 converged rows on HQ, got %d (err=%v)", len(hqRows), err)
	}
	brRows, err := brDB.QueryRows(ctx, "biz_ws", "id", "", 50)
	if err != nil || len(brRows) != 10 {
		t.Fatalf("expected 10 converged rows on BR, got %d (err=%v)", len(brRows), err)
	}
}
