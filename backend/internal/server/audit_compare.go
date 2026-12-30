package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

var errUnstreamedAuditBucket = errors.New("a previously matching bucket changed during the audit")

type auditReportOutput struct {
	compact bool
	details *AuditDetails
}

func (a *NodeAgent) compareAuditStreams(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule,
	local, source, target *topology.Node, scope string, version int, ids []int, output auditReportOutput,
) (*model.AuditReport, error) {
	if a.auditJobs.Add(1) > maxConcurrentAuditStreams {
		a.auditJobs.Add(-1)
		return nil, fmt.Errorf("concurrent audit limit reached")
	}
	defer a.auditJobs.Add(-1)
	req := transport.AuditRowsRequest{TableName: rule.TableName, ScopeNodeID: scope, BucketIDs: ids, HashVersion: version}
	report, err := a.compareAuditStreamAttempt(ctx, cfg, local, source, target, req, output)
	if !errors.Is(err, errUnstreamedAuditBucket) {
		return report, err
	}
	if output.details != nil {
		if err := output.details.resetTable(ctx, req.TableName); err != nil {
			return nil, err
		}
	}
	// Both scans now cover every bucket; a write between phases can no
	// longer hide rows in a bucket omitted by the earlier comparison.
	req.BucketIDs = make([]int, reconcile.DefaultBucketCount)
	for i := range req.BucketIDs {
		req.BucketIDs[i] = i
	}
	return a.compareAuditStreamAttempt(ctx, cfg, local, source, target, req, output)
}

func (a *NodeAgent) compareAuditStreamAttempt(ctx context.Context, cfg *model.ClusterConfig,
	local, source, target *topology.Node, req transport.AuditRowsRequest, output auditReportOutput,
) (*model.AuditReport, error) {
	db, cleanup, err := a.openAuditSpool(ctx)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	insert, err := tx.PrepareContext(ctx, "INSERT INTO rows_by_pk VALUES (?, ?, ?)")
	if err != nil {
		return nil, err
	}
	defer insert.Close()
	keepPayload := !output.compact || output.details != nil
	src, err := a.consumeAuditStream(ctx, cfg, local, source, req, func(row transport.AuditStreamRow) error {
		payload := []byte{}
		if keepPayload {
			payload = []byte(row.Data)
		}
		_, err := insert.ExecContext(ctx, row.PK, row.Hash, payload)
		return err
	})
	if err != nil {
		return nil, err
	}

	// The key is the canonical wire PK. Database sort orders and collations
	// can differ between nodes, so join on the indexed bytes in this spool.
	take, err := tx.PrepareContext(ctx, "DELETE FROM rows_by_pk WHERE pk=? RETURNING hash, CASE WHEN ? AND hash<>? THEN payload END")
	if err != nil {
		return nil, err
	}
	defer take.Close()
	diffs := streamedAuditDifferences{output: output, table: req.TableName}
	dst, err := a.consumeAuditStream(ctx, cfg, local, target, req, func(row transport.AuditStreamRow) error {
		var hash string
		var payload []byte
		err := take.QueryRowContext(ctx, row.PK, !output.compact || output.details != nil, row.Hash).Scan(&hash, &payload)
		if err == sql.ErrNoRows {
			return diffs.add(ctx, AuditExtra, row.PK, "", row.Hash, nil, row.Data)
		}
		if err != nil || hash == row.Hash {
			return err
		}
		return diffs.add(ctx, AuditMismatch, row.PK, hash, row.Hash, payload, row.Data)
	})
	if err != nil {
		return nil, err
	}
	if a.Engine.Config() != cfg || a.Engine.PersistedConfigVersion() > cfg.Version {
		return nil, fmt.Errorf("configuration changed during audit")
	}
	report := reconcile.CompareBuckets(source.ID, target.ID, req.TableName, src.Buckets, nil, dst.Buckets, nil)
	report.HashVersion = req.HashVersion
	for _, bucket := range report.Buckets {
		if bucket.Divergent && !slices.Contains(req.BucketIDs, bucket.BucketID) {
			return nil, errUnstreamedAuditBucket
		}
	}
	if output.compact && output.details == nil {
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM rows_by_pk").Scan(&diffs.counts.Missing); err != nil {
			return nil, err
		}
	} else {
		if err := diffs.readMissing(ctx, tx); err != nil {
			return nil, err
		}
	}
	counts := diffs.counts
	differenceCount := counts.Missing + counts.Extra + counts.Mismatch
	report.MatchedCount = report.SourceRowCount - counts.Missing - counts.Mismatch
	if report.Consistent != (differenceCount == 0) || report.MatchedCount < 0 ||
		report.MatchedCount != report.TargetRowCount-counts.Extra-counts.Mismatch {
		return nil, fmt.Errorf("audit streams do not agree with their bucket summaries")
	}
	if output.compact {
		report.DifferenceCounts = &counts
	} else {
		byPK := func(a, b model.AuditRowDiff) int { return strings.Compare(a.PKValue, b.PKValue) }
		for _, pair := range []struct {
			values []model.AuditRowDiff
			field  *[]model.AuditRowDiff
		}{{diffs.missing, &report.MissingOnTarget}, {diffs.mismatch, &report.MismatchedRows}, {diffs.extra, &report.ExtraOnTarget}} {
			if len(pair.values) > 0 {
				slices.SortFunc(pair.values, byPK)
				*pair.field = pair.values
			}
		}
	}
	return report, nil
}

type streamedAuditDifferences struct {
	output                   auditReportOutput
	table                    string
	counts                   model.AuditDifferenceCounts
	missing, mismatch, extra []model.AuditRowDiff
}

func (d *streamedAuditDifferences) add(ctx context.Context, kind AuditDifferenceKind, pk, sourceHash, targetHash string, source, target []byte) error {
	var dest *[]model.AuditRowDiff
	switch kind {
	case AuditMissing:
		d.counts.Missing++
		dest = &d.missing
	case AuditMismatch:
		d.counts.Mismatch++
		dest = &d.mismatch
	case AuditExtra:
		d.counts.Extra++
		dest = &d.extra
	}
	if d.output.details != nil {
		return d.output.details.append(ctx, d.table, kind, pk, sourceHash, targetHash, source, target)
	}
	if d.output.compact {
		return nil
	}
	item := model.AuditRowDiff{PKValue: pk, SourceHash: sourceHash, TargetHash: targetHash}
	var err error
	if source != nil {
		item.SourceRow, err = decodeAuditRow(source)
		if err != nil {
			return err
		}
	}
	if target != nil {
		item.TargetRow, err = decodeAuditRow(target)
		if err != nil {
			return err
		}
	}
	*dest = append(*dest, item)
	return nil
}

func (d *streamedAuditDifferences) readMissing(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, "SELECT pk, hash, payload FROM rows_by_pk")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var pk, hash string
		var payload []byte
		if err := rows.Scan(&pk, &hash, &payload); err != nil {
			return err
		}
		if err := d.add(ctx, AuditMissing, pk, hash, "", payload, nil); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (a *NodeAgent) consumeAuditStream(ctx context.Context, cfg *model.ClusterConfig, local, node *topology.Node,
	req transport.AuditRowsRequest, visit func(transport.AuditStreamRow) error,
) (*transport.AuditRowsSummary, error) {
	var selected [reconcile.DefaultBucketCount]bool
	var count [reconcile.DefaultBucketCount]int
	for _, id := range req.BucketIDs {
		selected[id] = true
	}
	counted := func(row transport.AuditStreamRow) error {
		id := reconcile.BucketOf(row.PK, reconcile.DefaultBucketCount)
		if !selected[id] {
			return fmt.Errorf("unexpected row bucket %d", id)
		}
		count[id]++
		return visit(row)
	}
	var summary *transport.AuditRowsSummary
	var err error
	if node.ID == a.Engine.NodeID() {
		summary, err = a.readAuditStream(ctx, req, counted)
	} else {
		summary, err = a.Client.StreamAuditRows(ctx, cfg.Topology, node, local, req, counted)
	}
	if err != nil {
		return nil, fmt.Errorf("stream audit rows from %s: %w", node.ID, err)
	}
	if summary.NodeID != node.ID || summary.HashVersion != req.HashVersion || len(summary.Buckets) != len(selected) {
		return nil, fmt.Errorf("invalid audit stream summary from %s", node.ID)
	}
	for i, bucket := range summary.Buckets {
		if bucket.BucketID != i || bucket.Hash == "" || bucket.RowCount < 0 ||
			(selected[i] && count[i] != bucket.RowCount) {
			return nil, fmt.Errorf("incomplete audit bucket %d from %s", i, node.ID)
		}
	}
	return summary, nil
}

func decodeAuditRow(data []byte) (map[string]any, error) {
	var row map[string]any
	if err := model.DecodeJSONPreserveNumbers(data, &row); err != nil {
		return nil, err
	}
	model.NormalizeJSONMap(row)
	return row, nil
}

func (a *NodeAgent) openAuditSpool(ctx context.Context) (*sql.DB, func(), error) {
	var dir string
	schema := "CREATE TABLE rows_by_pk (pk TEXT PRIMARY KEY COLLATE BINARY, hash TEXT NOT NULL, payload BLOB NOT NULL)"
	queries := []string{
		"PRAGMA page_size=4096",
		"PRAGMA journal_mode=OFF",
		"PRAGMA cache_size=-4096",
		"PRAGMA synchronous=OFF",
	}
	if work := repairWorkspace(ctx); work != nil {
		dir = work.dir
		queries = append(queries, fmt.Sprintf("PRAGMA max_page_count=%d", work.bytes/2/4096))
	} else {
		// Scope interactive compare spools into RepairTempDir when configured so small container /tmp tmpfs
		// is never exhausted during large table comparisons.
		dir = a.InteractiveAuditTempDir()
		// Bound interactive/non-repair spool size to 512 MiB (131072 × 4 KiB) to prevent /tmp exhaustion.
		queries = append(queries, "PRAGMA max_page_count=131072")
	}
	db, path, err := createAuditTempDB(dir, "treesync-audit-*.sqlite")
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() {
		_ = db.Close()
		_ = os.Remove(path)
	}
	// The spool is disposable. Keep a small page cache and use a single
	// private file without a disk journal or WAL (rowid table avoids 4 KiB overflow thrashing on >1 KiB rows).
	for _, sql := range append(queries, schema) {
		if _, err := db.ExecContext(ctx, sql); err != nil {
			cleanup()
			return nil, nil, err
		}
	}
	return db, cleanup, nil
}

func createAuditTempDB(dir, pattern string) (*sql.DB, string, error) {
	file, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, "", err
	}
	path := file.Name()
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return nil, "", err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		_ = os.Remove(path)
		return nil, "", err
	}
	db.SetMaxOpenConns(1)
	return db, path, nil
}
