package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/model"
)

const (
	historyGapsConfigKey     = "history_gaps"
	gapRecoveryJobsConfigKey = "gap_recovery_jobs"
	maxStoredHistoryGaps     = 200
	maxStoredGapRecoveryJobs = 100
)

var (
	historyGapStoreMu     sync.Mutex
	gapRecoveryJobStoreMu sync.Mutex
)

// LoadHistoryGaps loads all durable history gap records stored in _sync_config_store.
func LoadHistoryGaps(ctx context.Context, db DBAdapter) ([]model.HistoryGapRecord, error) {
	if db == nil {
		return nil, nil
	}
	_, payload, found, err := db.LoadConfig(ctx, historyGapsConfigKey)
	if err != nil {
		return nil, err
	}
	if !found || len(payload) == 0 {
		return nil, nil
	}
	var gaps []model.HistoryGapRecord
	if err := json.Unmarshal(payload, &gaps); err != nil {
		return nil, err
	}
	return gaps, nil
}

// RecordHistoryGap durably persists an OPEN history gap record in _sync_config_store (deduplicating identical open entries).
func RecordHistoryGap(ctx context.Context, db DBAdapter, rec model.HistoryGapRecord) error {
	if db == nil {
		return nil
	}
	historyGapStoreMu.Lock()
	defer historyGapStoreMu.Unlock()
	ver, payload, found, err := db.LoadConfig(ctx, historyGapsConfigKey)
	if err != nil {
		return err
	}
	var gaps []model.HistoryGapRecord
	if found && len(payload) > 0 {
		if err := json.Unmarshal(payload, &gaps); err != nil {
			return err
		}
	}
	if rec.Kind == model.GapKindOutboxReplay {
		for _, gap := range gaps {
			if gap.Status == model.GapStatusOpen && gap.Kind == rec.Kind && gap.NodeID == rec.NodeID &&
				gap.PeerID == rec.PeerID && gap.EdgeID == rec.EdgeID && gap.SourceEpoch == rec.SourceEpoch &&
				gap.ExpectedPos == rec.ExpectedPos && gap.RemovedThroughSeq >= rec.RemovedThroughSeq {
				return nil
			}
		}
	}
	raw, err := json.Marshal(mergeHistoryGap(gaps, rec))
	if err != nil {
		return err
	}
	return db.SaveConfig(ctx, historyGapsConfigKey, ver+1, raw)
}

func mergeHistoryGap(gaps []model.HistoryGapRecord, rec model.HistoryGapRecord) []model.HistoryGapRecord {
	if rec.GapID == "" {
		rec.GapID = uuid.NewString()
	}
	if rec.Status == "" {
		rec.Status = model.GapStatusOpen
	}
	if rec.DetectedAt.IsZero() {
		rec.DetectedAt = time.Now()
	}
	for i := range gaps {
		g := &gaps[i]
		if g.Status != model.GapStatusOpen || g.Kind != rec.Kind || g.NodeID != rec.NodeID ||
			g.PeerID != rec.PeerID || g.EdgeID != rec.EdgeID || g.SourceEpoch != rec.SourceEpoch ||
			g.ExpectedPos != rec.ExpectedPos {
			continue
		}
		g.Revision++
		if rec.RemovedThroughSeq >= g.RemovedThroughSeq {
			g.ActualPos, g.Message = rec.ActualPos, rec.Message
			g.RemovedThroughSeq = rec.RemovedThroughSeq
		}
		if g.RemovedFromSeq == 0 || rec.RemovedFromSeq != 0 && rec.RemovedFromSeq < g.RemovedFromSeq {
			g.RemovedFromSeq = rec.RemovedFromSeq
		}
		for _, table := range rec.AffectedTables {
			if !slices.Contains(g.AffectedTables, table) {
				g.AffectedTables = append(g.AffectedTables, table)
			}
		}
		sort.Strings(g.AffectedTables)
		return gaps
	}

	gaps = append(gaps, rec)
	// Keep all OPEN gaps plus the most recent RESOLVED gaps up to maxStoredHistoryGaps
	if len(gaps) > maxStoredHistoryGaps {
		var openGaps, resolvedGaps []model.HistoryGapRecord
		for _, g := range gaps {
			if g.Status == model.GapStatusOpen {
				openGaps = append(openGaps, g)
			} else {
				resolvedGaps = append(resolvedGaps, g)
			}
		}
		sort.Slice(resolvedGaps, func(i, j int) bool {
			return resolvedGaps[i].DetectedAt.After(resolvedGaps[j].DetectedAt)
		})
		keepResolved := maxStoredHistoryGaps - len(openGaps)
		if keepResolved < 0 {
			keepResolved = 0
		}
		if len(resolvedGaps) > keepResolved {
			resolvedGaps = resolvedGaps[:keepResolved]
		}
		gaps = append(openGaps, resolvedGaps...)
	}

	return gaps
}

// ResolveHistoryGap marks gapID as RESOLVED in _sync_config_store.
func ResolveHistoryGap(ctx context.Context, db DBAdapter, gapID string) (bool, error) {
	return ResolveHistoryGapWithNote(ctx, db, gapID, "", nil)
}

// ResolveHistoryGapWithNote marks gapID as RESOLVED with an optional audit note and history completeness conclusion.
func ResolveHistoryGapWithNote(ctx context.Context, db DBAdapter, gapID, note string, historyComplete *bool, expectedRevision ...*int64) (bool, error) {
	if db == nil || gapID == "" {
		return false, nil
	}
	historyGapStoreMu.Lock()
	defer historyGapStoreMu.Unlock()

	ver, payload, found, err := db.LoadConfig(ctx, historyGapsConfigKey)
	if err != nil {
		return false, err
	}
	if !found || len(payload) == 0 {
		return false, nil
	}
	var gaps []model.HistoryGapRecord
	if err := json.Unmarshal(payload, &gaps); err != nil {
		return false, err
	}
	now := time.Now()
	matched := false
	for i := range gaps {
		if gaps[i].GapID == gapID {
			if gaps[i].Kind == model.GapKindOutboxReplay &&
				(strings.TrimSpace(note) == "" || historyComplete == nil || *historyComplete ||
					len(expectedRevision) == 0 || expectedRevision[0] == nil) {
				return false, fmt.Errorf("Outbox replay gap %s requires a recovery note, history_complete=false and the verified revision", gapID)
			}
			if len(expectedRevision) > 0 && expectedRevision[0] != nil && gaps[i].Revision != *expectedRevision[0] {
				return false, fmt.Errorf("history gap %s changed during recovery", gapID)
			}
			gaps[i].Status = model.GapStatusResolved
			gaps[i].ResolvedAt = &now
			if note != "" {
				gaps[i].ResolutionNote = note
			}
			if historyComplete != nil {
				hc := *historyComplete
				gaps[i].HistoryComplete = &hc
			}
			matched = true
			break
		}
	}
	if !matched {
		return false, nil
	}
	raw, err := json.Marshal(gaps)
	if err != nil {
		return false, err
	}
	if err := db.SaveConfig(ctx, historyGapsConfigKey, ver+1, raw); err != nil {
		return false, err
	}
	return true, nil
}

// LoadGapRecoveryJobs returns all persisted resumable history-gap recovery jobs from _sync_config_store.
func LoadGapRecoveryJobs(ctx context.Context, db DBAdapter) ([]model.GapRecoveryJob, error) {
	if db == nil {
		return nil, nil
	}
	_, payload, found, err := db.LoadConfig(ctx, gapRecoveryJobsConfigKey)
	if err != nil {
		return nil, err
	}
	if !found || len(payload) == 0 {
		return nil, nil
	}
	var jobs []model.GapRecoveryJob
	if err := json.Unmarshal(payload, &jobs); err != nil {
		return nil, err
	}
	sort.Slice(jobs, func(i, j int) bool {
		if !jobs[i].UpdatedAt.Equal(jobs[j].UpdatedAt) {
			return jobs[i].UpdatedAt.After(jobs[j].UpdatedAt)
		}
		return jobs[i].JobID > jobs[j].JobID
	})
	return jobs, nil
}

// GetGapRecoveryJobByGapID loads the latest recovery job for (nodeID, gapID), if any.
func GetGapRecoveryJobByGapID(ctx context.Context, db DBAdapter, nodeID, gapID string) (*model.GapRecoveryJob, error) {
	jobs, err := LoadGapRecoveryJobs(ctx, db)
	if err != nil {
		return nil, err
	}
	for i := range jobs {
		if jobs[i].GapID == gapID && (nodeID == "" || jobs[i].NodeID == nodeID) {
			cp := jobs[i]
			return &cp, nil
		}
	}
	return nil, nil
}

// SaveGapRecoveryJob upserts a resumable history-gap recovery job checkpoint into _sync_config_store.
func SaveGapRecoveryJob(ctx context.Context, db DBAdapter, job model.GapRecoveryJob) error {
	if db == nil {
		return nil
	}
	if job.JobID == "" {
		job.JobID = uuid.NewString()
	}
	now := time.Now()
	if job.StartedAt.IsZero() {
		job.StartedAt = now
	}
	job.UpdatedAt = now

	gapRecoveryJobStoreMu.Lock()
	defer gapRecoveryJobStoreMu.Unlock()

	ver, payload, found, err := db.LoadConfig(ctx, gapRecoveryJobsConfigKey)
	if err != nil {
		return err
	}
	var jobs []model.GapRecoveryJob
	if found && len(payload) > 0 {
		_ = json.Unmarshal(payload, &jobs)
	}
	replaced := false
	for i := range jobs {
		if jobs[i].JobID == job.JobID || (job.GapID != "" && jobs[i].GapID == job.GapID && jobs[i].NodeID == job.NodeID) {
			jobs[i] = job
			replaced = true
			break
		}
	}
	if !replaced {
		jobs = append(jobs, job)
	}
	if len(jobs) > maxStoredGapRecoveryJobs {
		var active, done []model.GapRecoveryJob
		for _, j := range jobs {
			if j.Status == model.GapJobVerified {
				done = append(done, j)
			} else {
				active = append(active, j)
			}
		}
		sort.Slice(done, func(i, j int) bool {
			return done[i].UpdatedAt.After(done[j].UpdatedAt)
		})
		keepDone := maxStoredGapRecoveryJobs - len(active)
		if keepDone < 0 {
			keepDone = 0
		}
		if len(done) > keepDone {
			done = done[:keepDone]
		}
		jobs = append(active, done...)
	}
	raw, err := json.Marshal(jobs)
	if err != nil {
		return err
	}
	return db.SaveConfig(ctx, gapRecoveryJobsConfigKey, ver+1, raw)
}

// CountOpenHistoryGaps counts OPEN history gaps stored in _sync_config_store.
func CountOpenHistoryGaps(ctx context.Context, db DBAdapter) int {
	gaps, err := LoadHistoryGaps(ctx, db)
	if err != nil {
		return 0
	}
	cnt := 0
	for _, g := range gaps {
		if g.Status == model.GapStatusOpen {
			cnt++
		}
	}
	return cnt
}
