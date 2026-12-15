package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

const (
	repairPlanFormat    = 1
	repairExpiredFormat = 2
	repairPlanPageBytes = 1 << 20
	repairStatusBytes   = 64
)

type repairDirection int

const (
	repairToTarget repairDirection = iota
	repairToSource
)

type repairManifest struct {
	Format int
	// Older coordinators expect ToTarget to be an array. This marker makes
	// them reject a paged job rather than run it as an empty inline plan.
	Paged       bool `json:"ToTarget"`
	ID          string
	Table       string
	Source      string
	Target      string
	Mode        model.ReconcileRepairMode
	Version     int64
	Phase       string
	GapRecovery bool
	PageCount   [2]int
	Next        [2]int
	Summary     model.RepairBreakdown
	NoopReport  *model.AuditReport `json:",omitempty"`
}

type repairPlanPage struct {
	Operations []repairOperation        `json:",omitempty"`
	Outcomes   []model.RepairRowOutcome `json:",omitempty"`
}

type stagedRepairPage struct {
	Direction repairDirection
	Index     int
	Payload   json.RawMessage
}

type repairPageBuffer struct {
	rows         []json.RawMessage
	bytes        int
	receiptBytes int64
}

type repairPlanStaging struct {
	job          *repairManifest
	file         *os.File
	writer       *json.Encoder
	buffers      [2]repairPageBuffer
	plannedBytes int64
	jobLimit     int64
}

func openRepairPlanStaging(ctx context.Context, job *repairManifest, jobLimit int64) (*repairPlanStaging, error) {
	var dir string
	work := repairWorkspace(ctx)
	if work != nil {
		dir = work.dir
	}
	file, err := os.CreateTemp(dir, "treesync-repair-plan-*.ndjson")
	if err != nil {
		return nil, err
	}
	var writer io.Writer = file
	if work != nil {
		writer = &limitedRepairWriter{Writer: file, remaining: work.bytes - work.sealed}
	}
	return &repairPlanStaging{job: job, file: file, writer: json.NewEncoder(writer), jobLimit: jobLimit}, nil
}

func (s *repairPlanStaging) Close() {
	_ = s.file.Close()
	_ = os.Remove(s.file.Name())
}

func (s *repairPlanStaging) add(dir repairDirection, op repairOperation) error {
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	buffer := &s.buffers[dir]
	if len(buffer.rows) != 0 && (len(buffer.rows) == repairPageSize || buffer.bytes+len(raw)+1 > repairPlanPageBytes) {
		if err := s.flush(dir); err != nil {
			return err
		}
	}
	buffer.rows = append(buffer.rows, raw)
	buffer.bytes += len(raw) + 1
	dest := s.job.Target
	if dir == repairToSource {
		dest = s.job.Source
	}
	receipt := operationOutcome(dest, op)
	receipt.Status = strings.Repeat("x", repairStatusBytes)
	receipt.Verified = true
	rawReceipt, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	buffer.receiptBytes += int64(len(rawReceipt)) + 1
	s.job.Summary.PlannedCount++
	s.job.Summary.PendingCount++
	if op.Event.Op != model.OpRevokeDelete {
		if dir == repairToTarget {
			s.job.Summary.ToTargetRows++
		} else {
			s.job.Summary.ToSourceRows++
		}
	}
	return nil
}

func (s *repairPlanStaging) flush(dir repairDirection) error {
	buffer := &s.buffers[dir]
	if len(buffer.rows) == 0 {
		return nil
	}
	raw, err := json.Marshal(struct{ Operations []json.RawMessage }{Operations: buffer.rows})
	if err != nil {
		return err
	}
	// Reserve the larger of the page during application and its compact
	// outcomes so an admitted job can finish even at the node limit.
	s.plannedBytes += max(int64(len(raw)+len(buffer.rows)*repairStatusBytes), buffer.receiptBytes+32)
	if s.jobLimit > 0 && s.plannedBytes > s.jobLimit {
		return fmt.Errorf("%w: repair plan exceeds the %d-byte job budget", storage.ErrRepairQuota, s.jobLimit)
	}
	if err := s.writer.Encode(stagedRepairPage{Direction: dir, Index: s.job.PageCount[dir], Payload: raw}); err != nil {
		return err
	}
	s.job.PageCount[dir]++
	*buffer = repairPageBuffer{}
	return nil
}

func (s *repairPlanStaging) publish(ctx context.Context, db storage.DBAdapter, key, group string, fresh bool, nodeLimit int64) error {
	for dir := repairToTarget; dir <= repairToSource; dir++ {
		if err := s.flush(dir); err != nil {
			return repairTempError(err)
		}
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	manifest, err := json.Marshal(s.job)
	if err != nil {
		return err
	}
	return storage.SaveRepairConfigBatch(ctx, db, func(yield func(storage.RepairConfigRecord, error) bool) {
		if !yield(storage.RepairConfigRecord{Key: key, Version: s.job.Version, Payload: manifest, InsertOnly: fresh}, nil) {
			return
		}
		reader := json.NewDecoder(bufio.NewReader(s.file))
		var counts [2]int
		for {
			var page stagedRepairPage
			err := reader.Decode(&page)
			if err == io.EOF && counts == s.job.PageCount {
				return
			}
			if err != nil || page.Direction < repairToTarget || page.Direction > repairToSource || page.Index != counts[page.Direction] {
				yield(storage.RepairConfigRecord{}, fmt.Errorf("invalid staged repair page after %v: %v", counts, err))
				return
			}
			counts[page.Direction]++
			record := storage.RepairConfigRecord{Key: repairPageKey(key, page.Direction, page.Index), Version: s.job.Version, Payload: page.Payload, InsertOnly: fresh}
			if !yield(record, nil) {
				return
			}
		}
	}, storage.RepairPlanBudget{
		Key: key, Group: group, ReservedBytes: s.plannedBytes + int64(len(manifest)) + 1024,
		JobLimitBytes: s.jobLimit, NodeLimitBytes: nodeLimit, Existing: !fresh,
	})
}

func repairPageKey(jobKey string, dir repairDirection, index int) string {
	return fmt.Sprintf("%s:%d:%d", jobKey, dir, index)
}

func loadRepairPlanPage(ctx context.Context, db storage.DBAdapter, key string, job *repairManifest) (repairPlanPage, error) {
	var page repairPlanPage
	version, raw, found, err := db.LoadConfig(ctx, key)
	if err != nil {
		return page, err
	}
	if !found || version != job.Version {
		return page, fmt.Errorf("repair %s has a missing or invalid plan page", job.ID)
	}
	if err := model.DecodeJSONPreserveNumbers(raw, &page); err != nil {
		return page, err
	}
	if (len(page.Operations) == 0) == (len(page.Outcomes) == 0) || len(page.Operations)+len(page.Outcomes) > repairPageSize {
		return page, fmt.Errorf("invalid contents of repair plan page %s", key)
	}
	for i := range page.Operations {
		model.NormalizeJSONMap(page.Operations[i].Event.AfterData)
		model.NormalizeJSONMap(page.Operations[i].Event.BeforeData)
	}
	return page, nil
}

func saveRepairCheckpoint(ctx context.Context, db storage.DBAdapter, key, pageKey string, job *repairManifest, outcomes []model.RepairRowOutcome) error {
	manifest, err := json.Marshal(job)
	if err != nil {
		return err
	}
	receipt, err := json.Marshal(repairPlanPage{Outcomes: outcomes})
	if err != nil {
		return err
	}
	return storage.SaveRepairConfigBatch(ctx, db, func(yield func(storage.RepairConfigRecord, error) bool) {
		if yield(storage.RepairConfigRecord{Key: pageKey, Version: job.Version, Payload: receipt}, nil) {
			yield(storage.RepairConfigRecord{Key: key, Version: job.Version, Payload: manifest}, nil)
		}
	})
}
