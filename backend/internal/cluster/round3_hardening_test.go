package cluster

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/storage"
)

func TestRound3_NormalizeClusterPage_NoOverflowOrOutOfWindowPanic(t *testing.T) {
	// Extreme page values must clamp without signed-integer overflow or negative offset
	page, size := normalizeClusterPage(math.MaxInt/2, 200, storage.DefaultAuditPageSize, storage.MaxAuditPageSize)
	offset := (page - 1) * size
	if page <= 0 || size != 200 || offset < 0 || offset > storage.MaxAuditOffset {
		t.Fatalf("unexpected normalizeClusterPage overflow result: page=%d size=%d offset=%d", page, size, offset)
	}

	// Normal page within MaxAuditOffset must stay uncapped
	p2, s2 := normalizeClusterPage(3, 50, storage.DefaultAuditPageSize, storage.MaxAuditPageSize)
	if p2 != 3 || s2 != 50 {
		t.Fatalf("unexpected normal page result: page=%d size=%d", p2, s2)
	}

	// End-to-end paged cluster queries with absurd page numbers must return empty cleanly without panicking
	dir := t.TempDir()
	mgr, err := NewDemoClusterManager(dir, "round3-page-secret", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if res := mgr.QueryConflictsPaged(ctx, "", "", "", math.MaxInt/2, 100); len(res.Conflicts) != 0 {
		t.Fatalf("expected 0 conflict items out-of-window, got %d", len(res.Conflicts))
	}
	if res := mgr.QueryDLQPaged(ctx, "", "", "", math.MaxInt/2, 100, false); len(res.Items) != 0 {
		t.Fatalf("expected 0 DLQ items out-of-window, got %d", len(res.Items))
	}
	if res := mgr.QueryEventsPaged(ctx, "", "", "", math.MaxInt/2, 100, false); len(res.Events) != 0 {
		t.Fatalf("expected 0 event items out-of-window, got %d", len(res.Events))
	}
}
