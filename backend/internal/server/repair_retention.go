package server

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/treesync/treesync/internal/storage"
)

var ErrRepairReceiptExpired = errors.New("repair details expired; this repair_id is already completed")

func (a *NodeAgent) retainRepairReceipt(ctx context.Context, key string) error {
	return storage.RetainRepairReceipt(ctx, a.Engine.DB(), key, a.Tuning().RepairReceiptKeepSec)
}

func (a *NodeAgent) pruneRepairReceipts(ctx context.Context) error {
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return nil
	}
	db := a.Engine.DB()
	var failures []error
	// Loop bounded batches (up to 16 × 16 = 256 receipts per GC cycle) with keyset pagination
	// so locked/failing keys at the head of ORDER BY config_key never starve subsequent expired receipts!
	const maxBatches = 16
	afterKey := ""
	for batch := 0; batch < maxBatches; batch++ {
		if ctx.Err() != nil {
			break
		}
		keys, lastRawKey, err := storage.ExpiredRepairReceiptsAfter(ctx, db, afterKey)
		if err != nil {
			failures = append(failures, err)
			break
		}
		if len(keys) == 0 {
			break
		}
		for _, key := range keys {
			if strings.HasPrefix(key, "repair_whole:") || strings.HasPrefix(key, "whole_db_noop:") {
				if err := a.compactWholeRepairReceipt(ctx, key); err != nil {
					failures = append(failures, err)
				}
				continue
			}
			hash, err := hex.DecodeString(strings.TrimPrefix(key, storage.RepairJobKeyPrefix))
			if err != nil || len(hash) != 32 {
				_ = storage.DeleteExpiredRepairMarker(ctx, db, key)
				failures = append(failures, fmt.Errorf("invalid expired repair key %q", key))
				continue
			}
			mu := &a.repairJobs[int(hash[0])%len(a.repairJobs)]
			if !mu.TryLock() {
				continue
			}
			err = a.compactRepairReceipt(ctx, key)
			mu.Unlock()
			if err != nil {
				failures = append(failures, err)
			}
		}
		if len(keys) < 16 || lastRawKey == "" || lastRawKey <= afterKey {
			break
		}
		afterKey = lastRawKey
	}
	return errors.Join(failures...)
}

func (a *NodeAgent) compactWholeRepairReceipt(ctx context.Context, key string) error {
	db := a.Engine.DB()
	if strings.HasPrefix(key, "whole_db_noop:") {
		version, raw, found, err := db.LoadConfig(ctx, key)
		if err != nil {
			return err
		}
		var terminal *storage.RepairConfigRecord
		if found {
			var saved map[string]any
			if json.Unmarshal(raw, &saved) == nil && saved != nil {
				// Strip bulky per-table report array while preserving idempotency metadata (direction/mode/repair_id).
				delete(saved, "reports")
				if compactRaw, mErr := json.Marshal(saved); mErr == nil {
					terminal = &storage.RepairConfigRecord{Key: key, Version: version, Payload: compactRaw}
				}
			}
		}
		return storage.CompactWholeRepairReceipt(ctx, db, key, terminal)
	}
	return storage.CompactWholeRepairReceipt(ctx, db, key, nil)
}

func (a *NodeAgent) compactRepairReceipt(ctx context.Context, key string) error {
	db := a.Engine.DB()
	version, raw, found, err := db.LoadConfig(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		// Orphaned expiry marker without a manifest: remove marker so it never starves GC.
		return storage.DeleteExpiredRepairMarker(ctx, db, key)
	}
	var job repairManifest
	if err := json.Unmarshal(raw, &job); err != nil {
		return err
	}
	if job.Format == repairExpiredFormat {
		// Already compacted earlier (e.g. crash right after CompactRepairReceipt); drop stale marker.
		return storage.DeleteExpiredRepairMarker(ctx, db, key)
	}
	curCfg := a.Engine.Config()
	superseded := curCfg != nil && job.Version > 0 && job.Version < curCfg.Version
	incomplete := job.Next != job.PageCount || job.Summary.PendingCount != 0
	if job.Format != repairPlanFormat || job.Version != version || job.ID == "" || (incomplete && !superseded) {
		return fmt.Errorf("repair %q has no completed receipt to compact", job.ID)
	}
	if incomplete && superseded && job.Summary.VerifyStatus == "" {
		job.Summary.VerifyStatus = "SUPERSEDED"
	}
	job.Format = repairExpiredFormat
	job.Paged = false
	job.PageCount, job.Next = [2]int{}, [2]int{}
	job.NoopReport = nil
	job.Summary.Rows = nil
	job.Summary.RowsTruncated = job.Summary.PlannedCount > 0
	job.Summary.PagesProcessed = 0
	if job.Phase == "" && job.Summary.VerifyStatus == "" {
		// Only synthesize NOOP when zero rows were planned; never forge CONSISTENT/Verified=true
		// for legacy manifests whose real post-repair verification status was not persisted.
		if job.Summary.PlannedCount == 0 {
			job.Summary.Verified = true
			job.Summary.VerifiedCount = 0
			job.Summary.VerifyStatus = "NOOP"
		}
	}
	raw, err = json.Marshal(job)
	if err != nil {
		return err
	}
	return storage.CompactRepairReceipt(ctx, db, storage.RepairConfigRecord{Key: key, Version: version, Payload: raw})
}
