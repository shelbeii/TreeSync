package cdc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/treesync/treesync/internal/storage"
)

var errBinlogWatermark = errors.New("binlog recovery watermark unavailable")
var errBinlogWatermarkMismatch = errors.New("binlog checkpoint disagrees with recovery watermark")

type watermarkSource struct {
	Source string `json:"source"`
	Epoch  string `json:"node_epoch"`
	MetaDB string `json:"meta_db"`
}

type watermarkCheckpoint struct {
	Version int64  `json:"version"`
	SHA256  string `json:"sha256"`
}

func identifyWatermarkCheckpoint(version int64, payload []byte) watermarkCheckpoint {
	if version == 0 {
		return watermarkCheckpoint{}
	}
	sum := sha256.Sum256(payload)
	return watermarkCheckpoint{Version: version, SHA256: hex.EncodeToString(sum[:])}
}

type watermarkState struct {
	Format      int                  `json:"format"`
	NodeID      string               `json:"node_id"`
	Source      *watermarkSource     `json:"source,omitempty"`
	Confirmed   watermarkCheckpoint  `json:"confirmed"`
	Pending     *watermarkCheckpoint `json:"pending,omitempty"`
	Handoff     *binlogHandoff       `json:"handoff,omitempty"`
	LastHandoff *BinlogHandoffReport `json:"last_handoff,omitempty"`
}

// BinlogRecoveryWatermark holds an exclusive SQLite connection to a file on
// storage independent of the source database and its backups.
type BinlogRecoveryWatermark struct {
	mu   sync.Mutex
	db   *sql.DB
	conn *sql.Conn
}

const watermarkTable = `CREATE TABLE recovery_watermark (id INTEGER PRIMARY KEY CHECK (id = 1), state TEXT NOT NULL)`

// InitializeBinlogRecoveryWatermark provisions an empty file once. A regular
// startup always opens the existing file and never replaces lost state.
func InitializeBinlogRecoveryWatermark(ctx context.Context, path, nodeID string) error {
	if !filepath.IsAbs(path) || strings.TrimSpace(nodeID) == "" {
		return fmt.Errorf("%w: initialization requires an absolute path and node ID", errBinlogWatermark)
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("%w: create %s: %w", errBinlogWatermark, path, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(path)
		}
	}()
	if err := file.Close(); err != nil {
		return fmt.Errorf("%w: close new file: %w", errBinlogWatermark, err)
	}
	w, err := openWatermarkDB(ctx, path)
	if err != nil {
		return err
	}
	defer w.Close()
	tx, err := w.conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: initialize: %w", errBinlogWatermark, err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, watermarkTable); err != nil {
		return fmt.Errorf("%w: create schema: %w", errBinlogWatermark, err)
	}
	data, err := json.Marshal(watermarkState{Format: 1, NodeID: nodeID})
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO recovery_watermark(id, state) VALUES (1, ?)`, string(data)); err != nil {
		return fmt.Errorf("%w: initialize record: %w", errBinlogWatermark, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%w: commit initialization: %w", errBinlogWatermark, err)
	}
	committed = true
	return nil
}

func OpenBinlogRecoveryWatermark(ctx context.Context, path, nodeID string) (*BinlogRecoveryWatermark, error) {
	w, err := openWatermarkDB(ctx, path)
	if err != nil {
		return nil, err
	}
	state, err := w.read(ctx)
	if err == nil && state.NodeID != nodeID {
		err = fmt.Errorf("%w: file belongs to node %q, expected %q", errBinlogWatermarkMismatch, state.NodeID, nodeID)
	}
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	return w, nil
}

func openWatermarkDB(ctx context.Context, path string) (*BinlogRecoveryWatermark, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("%w: an absolute file path is required", errBinlogWatermark)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("%w: stat %s: %w", errBinlogWatermark, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s is not a regular file", errBinlogWatermark, path)
	}
	slashPath := filepath.ToSlash(path)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	uri := url.URL{Scheme: "file", Path: slashPath, RawQuery: "mode=rw"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %w", errBinlogWatermark, path, err)
	}
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: open %s: %w", errBinlogWatermark, path, err)
	}
	w := &BinlogRecoveryWatermark{db: db, conn: conn}
	var journal string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil || journal != "delete" {
		_ = w.Close()
		return nil, fmt.Errorf("%w: expected SQLite DELETE journal mode for %s, got %q (%v)", errBinlogWatermark, path, journal, err)
	}
	for _, stmt := range []string{"PRAGMA locking_mode=EXCLUSIVE", "PRAGMA synchronous=EXTRA", "BEGIN EXCLUSIVE", "COMMIT"} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			_ = w.Close()
			return nil, fmt.Errorf("%w: %s on %s: %w", errBinlogWatermark, stmt, path, err)
		}
	}
	return w, nil
}

func (w *BinlogRecoveryWatermark) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return errors.Join(w.conn.Close(), w.db.Close())
}

func (w *BinlogRecoveryWatermark) read(ctx context.Context) (watermarkState, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.readLocked(ctx)
}

func (w *BinlogRecoveryWatermark) readLocked(ctx context.Context) (watermarkState, error) {
	var data string
	var state watermarkState
	if err := w.conn.QueryRowContext(ctx, `SELECT state FROM recovery_watermark WHERE id=1`).Scan(&data); err != nil {
		return state, fmt.Errorf("%w: read record: %w", errBinlogWatermark, err)
	}
	if err := json.Unmarshal([]byte(data), &state); err != nil || !state.valid() {
		return state, fmt.Errorf("%w: invalid record", errBinlogWatermark)
	}
	return state, nil
}

func (s watermarkState) valid() bool {
	if s.NodeID == "" || !s.Confirmed.valid() {
		return false
	}
	switch s.Format {
	case 1:
		if s.Handoff != nil {
			return false
		}
	case 2:
		if s.Source == nil || s.Confirmed.Version <= 0 || s.Pending != nil || !s.Handoff.valid(s.Source.Source) || s.Handoff.Transfer != nil {
			return false
		}
	case 3, 4:
		if s.Source == nil || s.Confirmed.Version <= 0 || s.Pending != nil || !s.Handoff.valid(s.Source.Source) ||
			!s.Handoff.Verified || !s.Handoff.Transfer.valid(s.Handoff.Replacement, s.Handoff.Cutoff) {
			return false
		}
		transfer := s.Handoff.Transfer
		if (s.Format == 4) != (transfer.HA != nil) ||
			(transfer.HA != nil && (transfer.HA.From != s.Source.Source || transfer.HA.LeaseKey != "leader_lease_"+s.NodeID ||
				transfer.HA.CheckpointVersion-1 != s.Confirmed.Version)) {
			return false
		}
	default:
		return false
	}
	if s.Source == nil {
		return s.Confirmed == (watermarkCheckpoint{}) && s.Pending == nil && s.LastHandoff == nil
	}
	if s.LastHandoff != nil && (s.LastHandoff.Status != "committed" || s.LastHandoff.Replacement != s.Source.Source ||
		s.LastHandoff.CheckpointVersion <= 0 || s.LastHandoff.CheckpointVersion > s.Confirmed.Version) {
		return false
	}
	return s.Source.Source != "" && s.Source.Epoch != "" && s.Source.MetaDB != "" &&
		(s.Pending == nil || s.Pending.valid() && s.Pending.Version > 0 && s.Pending.Version-1 == s.Confirmed.Version)
}

func (p watermarkCheckpoint) valid() bool {
	if p.Version == 0 {
		return p.SHA256 == ""
	}
	sum, err := hex.DecodeString(p.SHA256)
	return p.Version > 0 && err == nil && len(sum) == sha256.Size
}

func (w *BinlogRecoveryWatermark) write(ctx context.Context, state watermarkState) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeLocked(ctx, state)
}

func (w *BinlogRecoveryWatermark) writeLocked(ctx context.Context, state watermarkState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	result, err := w.conn.ExecContext(ctx, `UPDATE recovery_watermark SET state=? WHERE id=1`, string(data))
	if err != nil {
		return fmt.Errorf("%w: write record: %w", errBinlogWatermark, err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("%w: expected one updated record, got %d (%v)", errBinlogWatermark, n, err)
	}
	return nil
}

func (s watermarkState) check(source watermarkSource, local watermarkCheckpoint) error {
	if err := s.checkCaptureAllowed(); err != nil {
		return err
	}
	if s.Source == nil || *s.Source == source && (s.Confirmed == local || s.Pending != nil && *s.Pending == local) {
		return nil
	}
	if *s.Source != source {
		return fmt.Errorf("%w: source identity, node epoch or metadata schema changed", errBinlogWatermarkMismatch)
	}
	return fmt.Errorf("%w: database version %d, confirmed version %d", errBinlogWatermarkMismatch, local.Version, s.Confirmed.Version)
}

// reconcile is called after verifying the source stream. It resolves a crash
// between the SQLite proposal, the MySQL write, and finalization in SQLite.
func (w *BinlogRecoveryWatermark) reconcile(ctx context.Context, s watermarkState, source watermarkSource, local watermarkCheckpoint) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if s.Source != nil && s.Pending == nil {
		return nil
	}
	s.Source, s.Confirmed, s.Pending = &source, local, nil
	return w.writeLocked(ctx, s)
}

func (w *BinlogRecoveryWatermark) advance(ctx context.Context, next watermarkCheckpoint, persist func(watermarkCheckpoint) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	state, err := w.readLocked(ctx)
	if err != nil {
		return err
	}
	if err := state.checkCaptureAllowed(); err != nil {
		return err
	}
	if state.Source == nil || state.Pending != nil || next.Version <= 0 || next.Version-1 != state.Confirmed.Version {
		return fmt.Errorf("%w: cannot advance from version %d to %d", errBinlogWatermarkMismatch, state.Confirmed.Version, next.Version)
	}
	state.Pending = &next
	if err := w.writeLocked(ctx, state); err != nil {
		return err
	}
	if err := persist(state.Confirmed); err != nil {
		return err
	}
	state.Confirmed, state.Pending = next, nil
	return w.writeLocked(ctx, state)
}

func (c *MySQLBinlogCapture) inspectWatermark(ctx context.Context, db *storage.MySQLAdapter, conn *sql.Conn, source string, version int64, raw []byte, found bool) (watermarkState, watermarkSource, watermarkCheckpoint, error) {
	var scope watermarkSource
	local := identifyWatermarkCheckpoint(version, raw)
	state, err := c.watermark.read(ctx)
	if err != nil {
		return state, scope, local, err
	}
	_, epoch, hasEpoch, err := db.LoadConfigFromConn(ctx, conn, "node_epoch")
	if err != nil {
		return state, scope, local, fmt.Errorf("%w: read node epoch: %w", errBinlogWatermark, err)
	}
	if !hasEpoch || len(epoch) == 0 || db.MetaDB() == "" || found && (version <= 0 || len(raw) == 0) {
		return state, scope, local, fmt.Errorf("%w: source sidecar has incomplete checkpoint identity", errBinlogWatermarkMismatch)
	}
	scope = watermarkSource{Source: source, Epoch: string(epoch), MetaDB: db.MetaDB()}
	return state, scope, local, state.check(scope, local)
}

func (c *MySQLBinlogCapture) checkWatermarkAfterReconnect(ctx context.Context, db *storage.MySQLAdapter, expected string) error {
	conn, err := db.DB().Conn(ctx)
	if err != nil {
		return fmt.Errorf("%w: reconnect source check: %w", errBinlogWatermark, err)
	}
	defer conn.Close()
	source, err := storage.ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return fmt.Errorf("%w: read reconnected source: %w", errBinlogWatermark, err)
	}
	if source != expected {
		return &storage.BinlogSourceMismatch{Expected: expected, Actual: source}
	}
	version, raw, found, err := db.LoadConfigFromConn(ctx, conn, binlogCheckpointConfigKey)
	if err != nil {
		return fmt.Errorf("%w: read checkpoint after reconnect: %w", errBinlogWatermark, err)
	}
	_, _, _, err = c.inspectWatermark(ctx, db, conn, source, version, raw, found)
	return err
}
