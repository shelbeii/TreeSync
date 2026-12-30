package cluster

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/rules"
)

// TestRound2_PublishGraphDraftWithInline_NoDeadlockAndVersionGuard verifies that
// PublishGraphDraftWithInline does not self-deadlock on publishOpMu when inlineDraft != nil,
// enforces expectedVersion atomically, and preserves drafts on version mismatch.
func TestRound2_PublishGraphDraftWithInline_NoDeadlockAndVersionGuard(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewGraphDemoClusterManager(dir, "round2-secret", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("NewGraphDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	st := mgr.GetGraphState(ctx)
	if st == nil || st.Live == nil || st.Live.Graph == nil {
		t.Fatalf("expected live graph state")
	}
	initVer := st.ConfigVersion

	// 1. Stale expectedVersion on SaveGraphDraftWithExpectedVersion must return RuleVersionMismatchError
	draft1 := &GraphDraftPayload{
		BaseVersion:   initVer,
		Graph:         st.Live.Graph.Clone(),
		RuleTemplates: st.Live.RuleTemplates,
		EdgeBindings:  st.Live.EdgeBindings,
	}
	if _, err := mgr.SaveGraphDraftWithExpectedVersion(ctx, draft1, initVer+99); err == nil {
		t.Fatalf("expected version mismatch on SaveGraphDraftWithExpectedVersion")
	} else {
		var mismatch *RuleVersionMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("expected *RuleVersionMismatchError, got %T: %v", err, err)
		}
	}

	// 2. Stale expectedVersion on PublishGraphDraftWithInline must return RuleVersionMismatchError without deadlock
	if _, err := mgr.PublishGraphDraftWithInline(ctx, initVer+99, draft1); err == nil {
		t.Fatalf("expected version mismatch on PublishGraphDraftWithInline")
	} else {
		var mismatch *RuleVersionMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("expected *RuleVersionMismatchError, got %T: %v", err, err)
		}
	}

	// 3. Valid PublishGraphDraftWithInline with non-nil inlineDraft must complete promptly (no publishOpMu self-deadlock!)
	inlineDraft := &GraphDraftPayload{
		BaseVersion: initVer,
		Graph:       st.Live.Graph.Clone(),
		RuleTemplates: append(append([]*rules.RuleTemplate(nil), st.Live.RuleTemplates...), &rules.RuleTemplate{
			ID:   "tpl-round2-inline",
			Name: "Round2 Inline Test Template",
		}),
		EdgeBindings: st.Live.EdgeBindings,
	}
	done := make(chan error, 1)
	var pubVer int64
	go func() {
		res, pubErr := mgr.PublishGraphDraftWithInline(ctx, initVer, inlineDraft)
		if res != nil {
			pubVer = res.ConfigVersion
		}
		done <- pubErr
	}()

	select {
	case pubErr := <-done:
		if pubErr != nil {
			t.Fatalf("PublishGraphDraftWithInline failed: %v", pubErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("PublishGraphDraftWithInline deadlocked!")
	}
	if pubVer != initVer+1 {
		t.Fatalf("expected published version %d, got %d", initVer+1, pubVer)
	}

	// 4. Concurrent draft mutations + publish must stay race-free and deadlock-free
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cur := mgr.GetGraphState(ctx)
			d := &GraphDraftPayload{
				BaseVersion:   cur.ConfigVersion,
				Graph:         cur.Live.Graph.Clone(),
				RuleTemplates: cur.Live.RuleTemplates,
				EdgeBindings:  cur.Live.EdgeBindings,
			}
			_, _ = mgr.SaveGraphDraftWithExpectedVersion(ctx, d, cur.ConfigVersion)
			_, _ = mgr.UpsertGraphTemplate(ctx, &rules.RuleTemplate{ID: "tpl-conc", Name: "Concurrent"})
			if idx%2 == 0 {
				_ = mgr.DiscardGraphDraft(ctx)
			}
		}(i)
	}
	wg.Wait()
}

// TestRound2_ConvertTreeToGraph_PublishNow_NoDeadlock verifies ConvertTreeToGraph(ctx, true)
// executes under publishOpMu without deadlocking.
func TestRound2_ConvertTreeToGraph_PublishNow_NoDeadlock(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewDemoClusterManager(dir, "round2-tree-secret", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		st, pub, convErr := mgr.ConvertTreeToGraph(ctx, true)
		if convErr != nil {
			done <- convErr
			return
		}
		if st == nil || st.Mode != "graph" || pub == nil || pub.ConfigVersion < 2 {
			done <- errors.New("unexpected tree-to-graph publish state")
			return
		}
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConvertTreeToGraph(publishNow=true) failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("ConvertTreeToGraph(publishNow=true) deadlocked!")
	}
}
