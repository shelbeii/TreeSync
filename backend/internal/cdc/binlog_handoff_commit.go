package cdc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"

	"github.com/treesync/treesync/internal/storage"
)

type binlogHandoffTransfer struct {
	Checkpoint json.RawMessage          `json:"checkpoint"`
	TailSHA256 string                   `json:"tail_sha256"`
	Applying   bool                     `json:"applying"`
	HA         *storage.MySQLHATransfer `json:"ha,omitempty"`
	Finalizing bool                     `json:"finalizing,omitempty"`
}

func (t *binlogHandoffTransfer) valid(source, cutoff string) bool {
	if t == nil {
		return false
	}
	if t.Finalizing && (t.HA == nil || !t.Applying) {
		return false
	}
	if t.HA != nil && (!t.HA.Valid() || t.HA.To != source ||
		identifyWatermarkCheckpoint(t.HA.CheckpointVersion, t.Checkpoint).SHA256 != t.HA.CheckpointSHA256) {
		return false
	}
	digest, err := hex.DecodeString(t.TailSHA256)
	if err != nil || len(digest) != 32 {
		return false
	}
	var checkpoint binlogCheckpoint
	if json.Unmarshal(t.Checkpoint, &checkpoint) != nil || checkpoint.Source != source || checkpoint.File == "" ||
		checkpoint.Anchor == nil || checkpoint.Anchor.validate(checkpoint.Pos) != nil ||
		checkpoint.GTIDKeysAfter == nil || *checkpoint.GTIDKeysAfter != (binlogGTIDKeyBoundary{File: checkpoint.File, Pos: checkpoint.Pos}) ||
		checkpoint.MySQLGTIDs == nil {
		return false
	}
	known, err := parseCheckpointGTIDs(*checkpoint.MySQLGTIDs)
	if err != nil {
		return false
	}
	frozen, err := parseCheckpointGTIDs(cutoff)
	return err == nil && frozen.Contain(known)
}

func (w *BinlogRecoveryWatermark) StageMySQLHandoff(ctx context.Context, original, replacement BinlogHandoffPools, replacementUUID, file string) (BinlogHandoffReport, error) {
	var report BinlogHandoffReport
	state, target, err := w.readHandoffTarget(ctx, replacementUUID)
	if err != nil {
		return report, err
	}
	if state.Handoff == nil || !state.Handoff.Verified || state.Confirmed.Version == math.MaxInt64 {
		return report, fmt.Errorf("%w: verify the offline preparation before staging a replacement log", errBinlogHandoff)
	}
	if transfer := state.Handoff.Transfer; transfer != nil {
		if transfer.Applying {
			return report, fmt.Errorf("%w: replacement write already started; resume --commit", errBinlogHandoff)
		}
		var staged binlogCheckpoint
		_ = json.Unmarshal(transfer.Checkpoint, &staged)
		if file != staged.File {
			return report, fmt.Errorf("%w: already staged at replacement log %q", errBinlogHandoff, staged.File)
		}
	}
	if original.Business == nil {
		return report, fmt.Errorf("%w: original source database is required unless the replacement HA handoff is already published", errBinlogHandoff)
	}
	old, oldFence, schema, err := verifyHandoffOriginal(ctx, state, original)
	if err != nil {
		return report, err
	}
	if oldFence.Executed != state.Handoff.Cutoff {
		return report, fmt.Errorf("%w: original source GTIDs changed since the recorded fence", errBinlogHandoff)
	}
	conn, newFence, local, err := inspectHandoffReplacement(ctx, state, replacement, *old.MySQLGTIDs, schema, false)
	if err != nil {
		return report, err
	}
	defer conn.Close()
	if local != state.Confirmed {
		return report, fmt.Errorf("%w: replacement checkpoint does not match the original", errBinlogHandoff)
	}
	leaseKey := "leader_lease_" + state.NodeID
	oldLease, err := readOriginalHandoffLease(ctx, original.Business, old.Source, leaseKey)
	if err != nil {
		return report, err
	}
	targetLease, err := replacement.Business.InspectMySQLHandoffLease(ctx, conn, target, old.Source, leaseKey, false)
	if err != nil {
		return report, fmt.Errorf("verify copied lease authority: %w", err)
	}
	if !sameHandoffLease(oldLease, targetLease) {
		return report, fmt.Errorf("%w: replacement lease authority does not match the frozen original", errBinlogHandoff)
	}
	_ = conn.Close()
	next, err := findHandoffPosition(ctx, replacement.Business, target, schema, file, newFence, old)
	if err != nil {
		return report, err
	}
	digest, err := verifyHandoffHistory(ctx, original, replacement, schema, old, next, oldFence, newFence)
	if err != nil {
		return report, err
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return report, err
	}
	proposal := &binlogHandoffTransfer{Checkpoint: raw, TailSHA256: digest}
	if oldLease != nil {
		expected := identifyWatermarkCheckpoint(state.Confirmed.Version+1, raw)
		proposal.HA = &storage.MySQLHATransfer{
			From: old.Source, To: target, LeaseKey: leaseKey, Previous: *oldLease,
			CheckpointVersion: expected.Version, CheckpointSHA256: expected.SHA256,
		}
		if !proposal.HA.Valid() {
			return report, fmt.Errorf("%w: lease term or authority version cannot advance safely", errBinlogHandoff)
		}
	}
	if staged := state.Handoff.Transfer; staged != nil && (string(staged.Checkpoint) != string(raw) || staged.TailSHA256 != digest ||
		(staged.HA == nil) != (proposal.HA == nil) || (staged.HA != nil && *staged.HA != *proposal.HA)) {
		return report, fmt.Errorf("%w: replacement position or pending history changed after staging", errBinlogHandoff)
	}
	if err := verifyHandoffFenceAgain(ctx, original.Business, old.Source, oldFence, false); err != nil {
		return report, err
	}
	if err := verifyHandoffFenceAgain(ctx, replacement.Business, target, newFence, false); err != nil {
		return report, err
	}
	state.Format = 3
	if proposal.HA != nil {
		state.Format = 4
	}
	state.Handoff.Transfer = proposal
	if err := w.write(ctx, state); err != nil {
		return report, err
	}
	return makeHandoffReport(state, next, "staged"), nil
}

func (w *BinlogRecoveryWatermark) CommitMySQLHandoff(ctx context.Context, original, replacement BinlogHandoffPools, replacementUUID string) (BinlogHandoffReport, error) {
	var report BinlogHandoffReport
	state, target, err := w.readHandoffTarget(ctx, replacementUUID)
	if err != nil {
		return report, err
	}
	if state.Handoff == nil {
		if receipt := state.LastHandoff; receipt != nil && receipt.Replacement == target {
			return *receipt, nil
		}
		return report, fmt.Errorf("%w: no staged replacement checkpoint", errBinlogHandoff)
	}
	transfer := state.Handoff.Transfer
	if transfer == nil {
		return report, fmt.Errorf("%w: stage the replacement log before committing", errBinlogHandoff)
	}
	var next binlogCheckpoint
	if err := json.Unmarshal(transfer.Checkpoint, &next); err != nil {
		return report, err
	}
	expected := identifyWatermarkCheckpoint(state.Confirmed.Version+1, transfer.Checkpoint)
	if transfer.Finalizing {
		published, err := checkPublishedHandoff(ctx, state, replacement)
		if err != nil {
			return report, err
		}
		if published {
			// An HA agent can have advanced the live checkpoint since
			// publication. The exact MySQL receipt is the recovery evidence.
			return w.finishMySQLHandoff(ctx, state, next, expected)
		}
	}
	if original.Business == nil {
		return report, fmt.Errorf("%w: original source database is required unless the replacement HA handoff is already published", errBinlogHandoff)
	}
	old, oldFence, schema, err := verifyHandoffOriginal(ctx, state, original)
	if err != nil {
		return report, err
	}
	if oldFence.Executed != state.Handoff.Cutoff || *old.MySQLGTIDs != *next.MySQLGTIDs {
		return report, fmt.Errorf("%w: original source GTIDs changed since staging", errBinlogHandoff)
	}
	if err := verifyOriginalHandoffLease(ctx, state, original.Business); err != nil {
		return report, err
	}
	conn, newFence, local, err := inspectHandoffReplacement(ctx, state, replacement, *old.MySQLGTIDs, schema, true)
	if err != nil {
		return report, err
	}
	defer conn.Close()
	switch {
	case local == state.Confirmed:
		copied, err := replacement.Business.InspectMySQLHandoffLease(ctx, conn, target, old.Source, "leader_lease_"+state.NodeID, false)
		if err != nil {
			return report, err
		}
		if !sameHandoffLease(copied, previousHandoffLease(transfer)) {
			return report, fmt.Errorf("%w: replacement lease authority disagrees with the staged transfer", errBinlogHandoff)
		}
		if newFence.SuperReadOnly {
			return report, fmt.Errorf("%w: replacement is still super_read_only; use the controlled checkpoint write window", errBinlogHandoff)
		}
		if !newFence.DurableCommit {
			return report, fmt.Errorf("%w: replacement checkpoint requires innodb_flush_log_at_trx_commit=1", errBinlogHandoff)
		}
	case local == expected && transfer.Applying:
		if transfer.HA != nil {
			published, err := replacement.Business.MySQLHandoffPublished(ctx, conn, *transfer.HA)
			if err != nil {
				return report, err
			}
			if published {
				return report, fmt.Errorf("%w: HA permission was published without the recorded publication intent", errBinlogHandoff)
			}
			if newFence.SuperReadOnly {
				return report, fmt.Errorf("%w: replacement is still super_read_only; use the controlled checkpoint write window", errBinlogHandoff)
			}
			if !newFence.DurableCommit {
				return report, fmt.Errorf("%w: replacement checkpoint requires innodb_flush_log_at_trx_commit=1", errBinlogHandoff)
			}
		}
	default:
		return report, fmt.Errorf("%w: replacement checkpoint matches neither side of the recorded write", errBinlogHandoff)
	}
	digest, err := verifyHandoffHistory(ctx, original, replacement, schema, old, next, oldFence, newFence)
	if err != nil {
		return report, err
	}
	if digest != transfer.TailSHA256 {
		return report, fmt.Errorf("%w: pending row transactions changed since staging", errBinlogHandoff)
	}
	if err := verifyHandoffFenceAgain(ctx, original.Business, old.Source, oldFence, false); err != nil {
		return report, err
	}
	observed, err := readHandoffFence(ctx, conn, target, true)
	if err != nil {
		return report, err
	}
	if observed != newFence {
		return report, fmt.Errorf("%w: replacement fence or log end changed during verification", errBinlogHandoff)
	}
	if local == state.Confirmed {
		if !transfer.Applying {
			transfer.Applying = true
			if err := w.write(ctx, state); err != nil {
				return report, err
			}
		}
		if err := replacement.Business.InstallHandoffCheckpoint(ctx, conn, target, state.Confirmed.Version,
			state.Confirmed.SHA256, expected.Version, transfer.Checkpoint, transfer.HA); err != nil {
			return report, err
		}
		// The local checkpoint update must leave the frozen GTID set intact.
		checkConn, _, stored, err := inspectHandoffReplacement(ctx, state, replacement, *old.MySQLGTIDs, schema, true)
		if err != nil {
			return report, err
		}
		_ = checkConn.Close()
		if stored != expected {
			return report, fmt.Errorf("%w: replacement did not retain the staged checkpoint", errBinlogHandoff)
		}
	}
	if err := verifyHandoffFenceAgain(ctx, original.Business, old.Source, oldFence, false); err != nil {
		return report, err
	}
	if transfer.HA != nil {
		if err := verifyOriginalHandoffLease(ctx, state, original.Business); err != nil {
			return report, err
		}
		// Persist the authorization to publish before the SQL transaction
		// that allows HA processes without this local file to start.
		if !transfer.Finalizing {
			transfer.Finalizing = true
			if err := w.write(ctx, state); err != nil {
				return report, err
			}
		}
		_ = conn.Close()
		publishConn, fence, local, err := inspectHandoffReplacement(ctx, state, replacement, *old.MySQLGTIDs, schema, true)
		if err != nil {
			return report, err
		}
		defer publishConn.Close()
		if local != expected || fence != newFence {
			return report, fmt.Errorf("%w: replacement changed before HA publication", errBinlogHandoff)
		}
		if fence.SuperReadOnly || !fence.DurableCommit {
			return report, fmt.Errorf("%w: HA publication requires the controlled checkpoint write window", errBinlogHandoff)
		}
		if err := replacement.Business.PublishMySQLHandoff(ctx, publishConn, *transfer.HA); err != nil {
			return report, err
		}
	}
	return w.finishMySQLHandoff(ctx, state, next, expected)
}

func (w *BinlogRecoveryWatermark) finishMySQLHandoff(ctx context.Context, state watermarkState, next binlogCheckpoint, expected watermarkCheckpoint) (BinlogHandoffReport, error) {
	report := makeHandoffReport(state, next, "committed")
	state.Source.Source = next.Source
	state.Format, state.Confirmed, state.Handoff, state.LastHandoff = 1, expected, nil, &report
	if err := w.write(ctx, state); err != nil {
		return BinlogHandoffReport{}, err
	}
	return report, nil
}

func previousHandoffLease(transfer *binlogHandoffTransfer) *storage.MySQLHALeaseSnapshot {
	if transfer.HA == nil {
		return nil
	}
	return &transfer.HA.Previous
}

func sameHandoffLease(a, b *storage.MySQLHALeaseSnapshot) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func readOriginalHandoffLease(ctx context.Context, original *storage.MySQLAdapter, source, key string) (*storage.MySQLHALeaseSnapshot, error) {
	conn, err := original.DB().Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return original.InspectMySQLHandoffLease(ctx, conn, source, source, key, true)
}

func verifyOriginalHandoffLease(ctx context.Context, state watermarkState, original *storage.MySQLAdapter) error {
	lease, err := readOriginalHandoffLease(ctx, original, state.Source.Source, "leader_lease_"+state.NodeID)
	if err != nil {
		return err
	}
	if !sameHandoffLease(lease, previousHandoffLease(state.Handoff.Transfer)) {
		return fmt.Errorf("%w: original lease authority changed after staging", errBinlogHandoff)
	}
	return nil
}

func checkPublishedHandoff(ctx context.Context, state watermarkState, replacement BinlogHandoffPools) (bool, error) {
	plan := state.Handoff.Transfer.HA
	if _, err := checkHandoffPools(ctx, replacement, plan.To, state.Source.MetaDB); err != nil {
		return false, err
	}
	conn, err := replacement.Business.DB().Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	return replacement.Business.MySQLHandoffPublished(ctx, conn, *plan)
}

func (w *BinlogRecoveryWatermark) readHandoffTarget(ctx context.Context, replacementUUID string) (watermarkState, string, error) {
	target, err := storage.MySQLBinlogSourceIdentity(map[string]string{"server_uuid": replacementUUID})
	if err != nil {
		return watermarkState{}, "", fmt.Errorf("%w: invalid replacement UUID", errBinlogHandoff)
	}
	state, err := w.read(ctx)
	if err != nil {
		return state, "", err
	}
	if state.Handoff != nil && state.Handoff.Replacement != target {
		return state, "", fmt.Errorf("%w: already pinned to replacement %s", errBinlogHandoff, state.Handoff.Replacement)
	}
	return state, target, nil
}

func makeHandoffReport(state watermarkState, next binlogCheckpoint, status string) BinlogHandoffReport {
	report := BinlogHandoffReport{
		Status: status, Original: state.Source.Source, Replacement: next.Source,
		CheckpointVersion: state.Confirmed.Version + 1, Cutoff: state.Handoff.Cutoff, File: next.File, Pos: next.Pos,
	}
	if state.Handoff.Transfer.HA != nil {
		report.LeaseTermFloor = state.Handoff.Transfer.HA.Previous.Term + 1
	}
	return report
}

func verifyHandoffFenceAgain(ctx context.Context, db *storage.MySQLAdapter, source string, expected handoffFence, allowCommit bool) error {
	conn, err := db.DB().Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	fence, err := readHandoffFence(ctx, conn, source, allowCommit)
	if err != nil {
		return err
	}
	if fence != expected {
		return fmt.Errorf("%w: fence or log end changed during verification on %s", errBinlogHandoff, source)
	}
	return nil
}
