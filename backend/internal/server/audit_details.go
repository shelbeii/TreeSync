package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/treesync/treesync/internal/model"
)

type AuditDifferenceKind int

const (
	AuditMissing AuditDifferenceKind = iota + 1
	AuditMismatch
	AuditExtra
)

const auditPreviewBytes = 8 << 10

// AuditDetailRow keeps the exact JSON numbers sent by the peer. Page queries
// may omit large previews. The row endpoint reads the full saved payload.
type AuditDetailRow struct {
	ID             int64               `json:"id"`
	Kind           AuditDifferenceKind `json:"kind"`
	PK             string              `json:"pk_value"`
	SourceHash     string              `json:"source_hash,omitempty"`
	TargetHash     string              `json:"target_hash,omitempty"`
	SourceRow      json.RawMessage     `json:"source_row,omitempty"`
	TargetRow      json.RawMessage     `json:"target_row,omitempty"`
	PreviewOmitted bool                `json:"preview_omitted,omitempty"`
}

type AuditDetailPage struct {
	Items []AuditDetailRow `json:"items"`
	Total int              `json:"total"`
	Page  int              `json:"page"`
}

// AuditDetails writes one disposable file per report, including reports that
// span multiple tables. Readers only see the file after Seal commits the scan.
type AuditDetails struct {
	db     *sql.DB
	path   string
	tx     *sql.Tx
	insert *sql.Stmt
}

func OpenAuditDetails(ctx context.Context) (*AuditDetails, error) {
	return openAuditDetailsInDir(ctx, "", true)
}

// InteractiveAuditTempDir returns a kernel-locked per-process subdirectory under
// `<RepairTempDir>/treesync-repair-<hash>/interactive-audit/proc-*` when RepairTempDir is configured
// (falling back to "" / os.TempDir() when unset) so interactive audit reports and compare spools
// respect operator-mounted temp storage volumes AND orphan crash files are reclaimed by sweepRepairTemp!
func (a *NodeAgent) InteractiveAuditTempDir() string {
	if a == nil {
		return ""
	}
	t := a.Tuning()
	if strings.TrimSpace(t.RepairTempDir) == "" {
		return ""
	}
	root := a.repairTempRoot(t)
	a.interactiveTempMu.Lock()
	defer a.interactiveTempMu.Unlock()
	if a.interactiveTempDir != "" && a.interactiveTempRoot == root {
		if _, err := os.Stat(a.interactiveTempDir); err == nil {
			return a.interactiveTempDir
		}
	}
	if a.interactiveTempLock != nil {
		_ = a.interactiveTempLock.Close()
		a.interactiveTempLock = nil
		a.interactiveTempDir = ""
		a.interactiveTempRoot = ""
	}
	parent := filepath.Join(root, "interactive-audit")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return ""
	}
	dir, err := os.MkdirTemp(parent, "proc-")
	if err != nil {
		return ""
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		_ = os.RemoveAll(dir)
		return ""
	}
	locked, err := tryRepairFileLock(lock)
	if err != nil || !locked {
		_ = lock.Close()
		_ = os.RemoveAll(dir)
		return ""
	}
	a.interactiveTempDir = dir
	a.interactiveTempRoot = root
	a.interactiveTempLock = lock
	return dir
}

func (a *NodeAgent) closeInteractiveAuditTempDir() {
	if a == nil {
		return
	}
	a.interactiveTempMu.Lock()
	dir := a.interactiveTempDir
	lock := a.interactiveTempLock
	a.interactiveTempDir = ""
	a.interactiveTempRoot = ""
	a.interactiveTempLock = nil
	a.interactiveTempMu.Unlock()
	if lock != nil {
		_ = lock.Close()
	}
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}

// OpenAuditDetails opens an interactive paged audit details SQLite store scoped to the node's
// configured RepairTempDir (when set).
func (a *NodeAgent) OpenAuditDetails(ctx context.Context) (*AuditDetails, error) {
	return openAuditDetailsInDir(ctx, a.InteractiveAuditTempDir(), true)
}

func openAuditDetails(ctx context.Context, retained bool) (*AuditDetails, error) {
	return openAuditDetailsInDir(ctx, "", retained)
}

func openAuditDetailsInDir(ctx context.Context, fallbackDir string, retained bool) (*AuditDetails, error) {
	dir := fallbackDir
	work := repairWorkspace(ctx)
	if work != nil {
		dir = work.dir
	}
	db, path, err := createAuditTempDB(dir, "treesync-report-details-*.sqlite")
	if err != nil {
		return nil, err
	}
	details := &AuditDetails{db: db, path: path}
	queries := []string{
		"PRAGMA page_size=4096",
		"PRAGMA journal_mode=OFF",
		"PRAGMA synchronous=OFF",
		"PRAGMA cache_size=-2048",
	}
	if work != nil {
		queries = append(queries, fmt.Sprintf("PRAGMA max_page_count=%d", (work.bytes-work.bytes/2)/4096))
	} else if retained {
		// 1 GiB budget for an interactive report, including its indexes.
		queries = append(queries, "PRAGMA max_page_count=262144")
	}
	queries = append(queries,
		`CREATE TABLE differences (
			id INTEGER PRIMARY KEY, table_name TEXT NOT NULL, kind INTEGER NOT NULL,
			pk TEXT NOT NULL, search_pk TEXT NOT NULL, source_hash TEXT NOT NULL, target_hash TEXT NOT NULL,
			source_row BLOB, target_row BLOB, preview_bytes INTEGER NOT NULL
		)`,
		"CREATE UNIQUE INDEX differences_order ON differences(table_name, kind, pk)")
	for _, query := range queries {
		if _, err := db.ExecContext(ctx, query); err != nil {
			details.Close()
			return nil, err
		}
	}
	details.tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		details.Close()
		return nil, err
	}
	details.insert, err = details.tx.PrepareContext(ctx, `INSERT INTO differences
		(table_name, kind, pk, search_pk, source_hash, target_hash, source_row, target_row, preview_bytes)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		details.Close()
		return nil, err
	}
	return details, nil
}

func (d *AuditDetails) visitRepairRows(ctx context.Context, table string, kind AuditDifferenceKind, visit func(AuditDetailRow) error) error {
	rows, err := d.db.QueryContext(ctx, `SELECT pk, source_hash, target_hash, source_row, target_row
		FROM differences WHERE table_name=? AND kind=? ORDER BY pk`, table, kind)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		item := AuditDetailRow{Kind: kind}
		var source, target []byte
		if err := rows.Scan(&item.PK, &item.SourceHash, &item.TargetHash, &source, &target); err != nil {
			return err
		}
		item.SourceRow, item.TargetRow = source, target
		if err := visit(item); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (d *AuditDetails) repairDriftKeys(ctx context.Context, table string, keys []string) (map[string]bool, error) {
	affected := make(map[string]bool)
	if len(keys) == 0 {
		return affected, nil
	}
	args := make([]any, 1, len(keys)+1)
	args[0] = table
	for _, key := range keys {
		args = append(args, key)
	}
	binds := strings.Repeat(",?", len(keys))[1:]
	rows, err := d.db.QueryContext(ctx, `SELECT pk FROM differences WHERE table_name=? AND kind IN (1,2,3) AND pk IN (`+binds+")", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		affected[key] = true
	}
	return affected, rows.Err()
}

func (d *AuditDetails) append(ctx context.Context, table string, kind AuditDifferenceKind, pk, sourceHash, targetHash string, source, target []byte) error {
	_, err := d.insert.ExecContext(ctx, table, kind, pk, strings.ToLower(pk), sourceHash, targetHash,
		source, target, len(source)+len(target)+len(pk))
	return err
}

func (d *AuditDetails) resetTable(ctx context.Context, table string) error {
	_, err := d.tx.ExecContext(ctx, "DELETE FROM differences WHERE table_name=?", table)
	return err
}

func compactLegacyAuditReport(ctx context.Context, report *model.AuditReport, details *AuditDetails) error {
	report.DifferenceCounts = &model.AuditDifferenceCounts{
		Missing: len(report.MissingOnTarget), Mismatch: len(report.MismatchedRows), Extra: len(report.ExtraOnTarget),
	}
	if details != nil {
		for _, group := range []struct {
			kind AuditDifferenceKind
			rows []model.AuditRowDiff
		}{{AuditMissing, report.MissingOnTarget}, {AuditMismatch, report.MismatchedRows}, {AuditExtra, report.ExtraOnTarget}} {
			for _, row := range group.rows {
				var source, target []byte
				var err error
				if row.SourceRow != nil {
					source, err = json.Marshal(row.SourceRow)
					if err != nil {
						return err
					}
				}
				if row.TargetRow != nil {
					target, err = json.Marshal(row.TargetRow)
					if err != nil {
						return err
					}
				}
				if err := details.append(ctx, report.TableName, group.kind, row.PKValue, row.SourceHash, row.TargetHash, source, target); err != nil {
					return err
				}
			}
		}
	}
	report.MissingOnTarget, report.MismatchedRows, report.ExtraOnTarget = []model.AuditRowDiff{}, []model.AuditRowDiff{}, []model.AuditRowDiff{}
	return nil
}

func (d *AuditDetails) Seal() (int64, error) {
	if err := d.insert.Close(); err != nil {
		return 0, err
	}
	if err := d.tx.Commit(); err != nil {
		return 0, err
	}
	d.insert, d.tx = nil, nil
	info, err := os.Stat(d.path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (d *AuditDetails) Close() {
	if d.insert != nil {
		_ = d.insert.Close()
		d.insert = nil
	}
	if d.tx != nil {
		_ = d.tx.Rollback()
		d.tx = nil
	}
	_ = d.db.Close()
	_ = os.Remove(d.path)
}

func (d *AuditDetails) Page(ctx context.Context, table string, kind AuditDifferenceKind, search string, page, size int) (AuditDetailPage, error) {
	result := AuditDetailPage{Items: []AuditDetailRow{}}
	if page < 1 || size < 1 || size > 100 || kind < 0 || kind > AuditExtra {
		return result, fmt.Errorf("invalid audit page")
	}
	where, args := " WHERE table_name=?", []any{table}
	if kind != 0 {
		where += " AND kind=?"
		args = append(args, kind)
	}
	if search != "" {
		where += " AND instr(search_pk,?)>0"
		args = append(args, strings.ToLower(search))
	}
	if err := d.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM differences"+where, args...).Scan(&result.Total); err != nil {
		return result, err
	}
	result.Page = min(page, max(1, (result.Total+size-1)/size))
	args = append([]any{auditPreviewBytes, auditPreviewBytes, auditPreviewBytes}, args...)
	args = append(args, size, (result.Page-1)*size)
	rows, err := d.db.QueryContext(ctx, `SELECT id, kind, substr(pk,1,1024), source_hash, target_hash,
		CASE WHEN preview_bytes<=? THEN source_row END, CASE WHEN preview_bytes<=? THEN target_row END,
		preview_bytes>? OR length(pk)>1024 FROM differences`+where+" ORDER BY kind, pk LIMIT ? OFFSET ?", args...)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var row AuditDetailRow
		var source, target []byte
		if err := rows.Scan(&row.ID, &row.Kind, &row.PK, &row.SourceHash, &row.TargetHash,
			&source, &target, &row.PreviewOmitted); err != nil {
			return result, err
		}
		row.SourceRow, row.TargetRow = source, target
		result.Items = append(result.Items, row)
	}
	return result, rows.Err()
}

func (d *AuditDetails) Row(ctx context.Context, table string, id int64) (AuditDetailRow, error) {
	var row AuditDetailRow
	var source, target []byte
	err := d.db.QueryRowContext(ctx, `SELECT id, kind, pk, source_hash, target_hash, source_row, target_row
		FROM differences WHERE id=? AND table_name=?`, id, table).Scan(&row.ID, &row.Kind, &row.PK,
		&row.SourceHash, &row.TargetHash, &source, &target)
	row.SourceRow, row.TargetRow = source, target
	return row, err
}
