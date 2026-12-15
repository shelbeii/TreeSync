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
	keys, err := storage.ExpiredRepairReceipts(ctx, db)
	if err != nil {
		return err
	}
	var failures []error
	for _, key := range keys {
		hash, err := hex.DecodeString(strings.TrimPrefix(key, storage.RepairJobKeyPrefix))
		if err != nil || len(hash) != 32 {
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
	return errors.Join(failures...)
}

func (a *NodeAgent) compactRepairReceipt(ctx context.Context, key string) error {
	db := a.Engine.DB()
	version, raw, found, err := db.LoadConfig(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("expired receipt %q has no repair manifest", key)
	}
	var job repairManifest
	if err := json.Unmarshal(raw, &job); err != nil {
		return err
	}
	if job.Format != repairPlanFormat || job.Version != version || job.Next != job.PageCount ||
		job.Summary.PendingCount != 0 || job.ID == "" {
		return fmt.Errorf("repair %q has no completed receipt to compact", job.ID)
	}
	job.Format = repairExpiredFormat
	job.Paged = false
	job.PageCount, job.Next = [2]int{}, [2]int{}
	job.NoopReport = nil
	job.Summary.Rows = nil
	job.Summary.RowsTruncated = job.Summary.PlannedCount > 0
	job.Summary.PagesProcessed = 0
	if job.Phase == "" {
		job.Summary.Verified = true
		job.Summary.VerifiedCount = job.Summary.AppliedCount
		job.Summary.VerifyStatus = "CONSISTENT"
		if job.Summary.PlannedCount == 0 {
			job.Summary.VerifyStatus = "NOOP"
		}
	}
	raw, err = json.Marshal(job)
	if err != nil {
		return err
	}
	return storage.CompactRepairReceipt(ctx, db, storage.RepairConfigRecord{Key: key, Version: version, Payload: raw})
}
