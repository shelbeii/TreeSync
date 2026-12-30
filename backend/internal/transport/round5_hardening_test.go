package transport

import (
	"net/http"
	"testing"
)

func TestRound5_IsIdempotentRequestExcludesSnapshotOpen(t *testing.T) {
	// Opening a new online snapshot session is stateful and MUST NOT be retried as idempotent!
	if isIdempotentRequest(http.MethodGet, "/api/v1/sync/snapshot?table=orders&target=east&limit=200") {
		t.Fatalf("expected stateful snapshot open (no snapshot_id/snapshot_hlc) to NOT be idempotent")
	}
	// Continuation pages with snapshot_id or legacy snapshot_hlc remain idempotent
	if !isIdempotentRequest(http.MethodGet, "/api/v1/sync/snapshot?table=orders&target=east&snapshot_id=snap-1&after_pk=100") {
		t.Fatalf("expected snapshot continuation page with snapshot_id to be idempotent")
	}
	if !isIdempotentRequest(http.MethodGet, "/api/v1/sync/snapshot?table=orders&target=east&snapshot_hlc=1000:1:hq") {
		t.Fatalf("expected legacy snapshot page with snapshot_hlc to be idempotent")
	}
	if !isIdempotentRequest(http.MethodGet, "/api/v1/sync/health") {
		t.Fatalf("expected plain GET /health to remain idempotent")
	}
}
