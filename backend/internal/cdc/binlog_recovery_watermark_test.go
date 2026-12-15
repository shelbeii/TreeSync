package cdc

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestBinlogRecoveryWatermarkRequiresProvisionedExclusiveFile(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "recovery #1.sqlite")
	if _, err := OpenBinlogRecoveryWatermark(ctx, path, "hq"); !errors.Is(err, errBinlogWatermark) {
		t.Fatalf("missing file should fail: %v", err)
	}
	if err := InitializeBinlogRecoveryWatermark(ctx, path, "hq"); err != nil {
		t.Fatal(err)
	}
	if err := InitializeBinlogRecoveryWatermark(ctx, path, "hq"); !errors.Is(err, errBinlogWatermark) {
		t.Fatalf("initialization replaced the existing file: %v", err)
	}
	if _, err := OpenBinlogRecoveryWatermark(ctx, path, "branch"); !errors.Is(err, errBinlogWatermarkMismatch) {
		t.Fatalf("accepted the wrong named node: %v", err)
	}
	w, err := OpenBinlogRecoveryWatermark(ctx, path, "hq")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if other, err := OpenBinlogRecoveryWatermark(ctx, path, "hq"); !errors.Is(err, errBinlogWatermark) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("a second writer acquired the same file: %v", err)
	}
}

func TestBinlogRecoveryWatermarkReconcilesInterruptedAdvance(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "node.sqlite")
	if err := InitializeBinlogRecoveryWatermark(ctx, path, "hq"); err != nil {
		t.Fatal(err)
	}
	open := func() *BinlogRecoveryWatermark {
		t.Helper()
		w, err := OpenBinlogRecoveryWatermark(ctx, path, "hq")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		return w
	}
	read := func(w *BinlogRecoveryWatermark) watermarkState {
		t.Helper()
		state, err := w.read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return state
	}
	source := watermarkSource{Source: "mysql:original", Epoch: "epoch1", MetaDB: "sidecar"}
	old := identifyWatermarkCheckpoint(7, []byte(`{"pos":520}`))
	next := identifyWatermarkCheckpoint(8, []byte(`{"pos":540}`))
	w := open()
	if err := w.reconcile(ctx, read(w), source, old); err != nil {
		t.Fatal(err)
	}
	interrupted := errors.New("source write interrupted")
	if err := w.advance(ctx, next, func(previous watermarkCheckpoint) error {
		if previous != old {
			t.Fatalf("wrong comparator: %+v", previous)
		}
		return interrupted
	}); !errors.Is(err, interrupted) {
		t.Fatalf("expected source write failure, got %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	state := read(w)
	if state.Pending == nil || *state.Pending != next || state.Confirmed != old || state.check(source, old) != nil {
		t.Fatalf("uncommitted proposal did not preserve the old position: %+v", state)
	}
	if err := w.reconcile(ctx, state, source, old); err != nil {
		t.Fatal(err)
	}
	commitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := w.advance(commitCtx, next, func(watermarkCheckpoint) error {
		// The source durably committed next before the process lost its context.
		cancel()
		return nil
	}); !errors.Is(err, errBinlogWatermark) {
		t.Fatalf("expected interrupted finalization, got %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	state = read(w)
	if state.Pending == nil || *state.Pending != next || state.check(source, next) != nil {
		t.Fatalf("lost the matching proposal after interruption: %+v", state)
	}
	if err := w.reconcile(ctx, state, source, next); err != nil {
		t.Fatal(err)
	}
	state = read(w)
	if state.Pending != nil || state.Confirmed != next {
		t.Fatalf("expected a durable finalized record: %+v", state)
	}
	for _, local := range []watermarkCheckpoint{
		{}, old, identifyWatermarkCheckpoint(8, []byte(`{"pos":841}`)), identifyWatermarkCheckpoint(9, []byte(`{"pos":541}`)),
	} {
		if err := state.check(source, local); !errors.Is(err, errBinlogWatermarkMismatch) {
			t.Fatalf("accepted a missing, older, conflicting or unknown newer checkpoint %+v: %v", local, err)
		}
	}
	changed := source
	changed.Epoch = "epoch2"
	if err := state.check(changed, next); !errors.Is(err, errBinlogWatermarkMismatch) {
		t.Fatalf("accepted a different database epoch: %v", err)
	}
}
