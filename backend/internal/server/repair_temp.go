package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/storage"
)

type repairTempKey struct{}

type repairTemp struct {
	root, dir string
	lock      *os.File
	bytes     int64
	sealed    int64
}

func (a *NodeAgent) repairTempRoot(t RuntimeTuning) string {
	dir := t.RepairTempDir
	if dir == "" {
		dir = os.TempDir()
	}
	id := sha256.Sum256([]byte(a.Engine.NodeID()))
	return filepath.Join(dir, fmt.Sprintf("treesync-repair-%x", id[:8]))
}

func (a *NodeAgent) beginRepairTemp(ctx context.Context) (context.Context, func(), error) {
	t := a.Tuning()
	root := a.repairTempRoot(t)
	if err := os.MkdirAll(root, 0700); err != nil {
		return ctx, nil, fmt.Errorf("create repair workspace: %w", err)
	}
	gate, err := lockRepairTempRoot(ctx, root)
	if err != nil {
		return ctx, nil, err
	}
	defer gate.Close()
	used, err := sweepRepairTemp(root)
	if err != nil {
		return ctx, nil, err
	}
	nodeLimit := int64(t.RepairTempNodeMaxMB) << 20
	reservation := min(int64(t.RepairTempJobMaxMB)<<20, nodeLimit)
	if reservation > nodeLimit-used {
		return ctx, nil, fmt.Errorf("%w: temporary workspaces reserve %d bytes, need %d, limit %d",
			storage.ErrRepairQuota, used, reservation, nodeLimit)
	}
	dir, err := os.MkdirTemp(root, "work-")
	if err != nil {
		return ctx, nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err == nil {
		var locked bool
		locked, err = tryRepairFileLock(lock)
		if err == nil && !locked {
			err = fmt.Errorf("new repair workspace unexpectedly locked")
		}
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "bytes"), []byte(strconv.FormatInt(reservation, 10)), 0600)
	}
	if err != nil {
		if lock != nil {
			_ = lock.Close()
		}
		_ = os.RemoveAll(dir)
		return ctx, nil, err
	}
	work := &repairTemp{root: root, dir: dir, lock: lock, bytes: reservation}
	return context.WithValue(ctx, repairTempKey{}, work), work.close, nil
}

func lockRepairTempRoot(ctx context.Context, root string) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gate, err := os.OpenFile(filepath.Join(root, "gate"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		locked, err := tryRepairFileLock(gate)
		if locked {
			return gate, nil
		}
		if err != nil {
			_ = gate.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = gate.Close()
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
}

// The caller holds the root gate. Kernel locks distinguish live workspaces
// from orphans after termination, including other local processes.
func sweepRepairTemp(root string) (int64, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return 0, err
	}
	var used int64
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "work-") {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return 0, err
		}
		free, err := tryRepairFileLock(lock)
		_ = lock.Close()
		if err != nil {
			return 0, err
		}
		if free {
			// Best-effort orphan cleanup: a single transient Windows/AV lock on one stale directory
			// must NOT abort cleanup of remaining orphans or permanently block all future repairs.
			if err := os.RemoveAll(dir); err != nil {
				continue
			}
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, "bytes"))
		if err != nil {
			return 0, err
		}
		bytes, err := strconv.ParseInt(string(data), 10, 64)
		if err != nil || bytes <= 0 || bytes > 1<<50 || used > (1<<61)-bytes {
			return 0, fmt.Errorf("invalid repair workspace reservation in %s", dir)
		}
		used += bytes
	}
	// Best-effort sweep of crashed/abandoned per-process interactive-audit dirs (unlocked `proc-*`)
	// and legacy flat orphan sqlite files older than 1 hour so crashes never permanently leak GiBs!
	interactiveDir := filepath.Join(root, "interactive-audit")
	if iEntries, iErr := os.ReadDir(interactiveDir); iErr == nil {
		for _, ie := range iEntries {
			full := filepath.Join(interactiveDir, ie.Name())
			if ie.IsDir() && strings.HasPrefix(ie.Name(), "proc-") {
				lock, lErr := os.OpenFile(filepath.Join(full, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
				if lErr != nil {
					continue
				}
				free, fErr := tryRepairFileLock(lock)
				_ = lock.Close()
				if fErr == nil && free {
					_ = os.RemoveAll(full)
				}
				continue
			}
			if !ie.IsDir() && (strings.HasPrefix(ie.Name(), "treesync-report-details-") || strings.HasPrefix(ie.Name(), "treesync-audit-")) {
				if info, sErr := ie.Info(); sErr == nil && time.Since(info.ModTime()) > time.Hour {
					_ = os.Remove(full)
				}
			}
		}
	}
	return used, nil
}

func (work *repairTemp) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	gate, err := lockRepairTempRoot(ctx, work.root)
	_ = work.lock.Close()
	if err == nil {
		defer gate.Close()
		// A later sweep retries cleanup if a file remains open on Windows.
		_ = os.RemoveAll(work.dir)
	}
}

func (a *NodeAgent) reclaimRepairTemp(ctx context.Context) error {
	root := a.repairTempRoot(a.Tuning())
	if _, err := os.Stat(root); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	gate, err := lockRepairTempRoot(ctx, root)
	if err != nil {
		return err
	}
	defer gate.Close()
	_, err = sweepRepairTemp(root)
	return err
}

func repairWorkspace(ctx context.Context) *repairTemp {
	work, _ := ctx.Value(repairTempKey{}).(*repairTemp)
	return work
}

type limitedRepairWriter struct {
	io.Writer
	remaining int64
}

func (w *limitedRepairWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.remaining {
		return 0, fmt.Errorf("%w: repair staging file reached its temporary byte limit", storage.ErrRepairQuota)
	}
	n, err := w.Writer.Write(p)
	w.remaining -= int64(n)
	return n, err
}

func repairTempError(err error) error {
	if !errors.Is(err, storage.ErrRepairQuota) && storage.IsCapacityError(err) {
		return fmt.Errorf("%w: repair temporary storage: %v", storage.ErrRepairQuota, err)
	}
	return err
}
