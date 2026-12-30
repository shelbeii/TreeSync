package cdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/storage"
)

var errBinlogHandoff = errors.New("offline MySQL binlog handoff")

type binlogHandoff struct {
	Replacement string                 `json:"replacement"`
	Cutoff      string                 `json:"cutoff_gtids"`
	Verified    bool                   `json:"verified"`
	Transfer    *binlogHandoffTransfer `json:"transfer,omitempty"`
}

func (h *binlogHandoff) valid(original string) bool {
	if h == nil || h.Replacement == original || h.Cutoff == "" {
		return false
	}
	id, err := storage.MySQLBinlogSourceIdentity(map[string]string{"server_uuid": strings.TrimPrefix(h.Replacement, "mysql:")})
	if err != nil || id != h.Replacement {
		return false
	}
	_, err = parseCheckpointGTIDs(h.Cutoff)
	return err == nil
}

// BinlogHandoffPools are independently opened pools for the business source
// and for the separate liveness/lease connection.
type BinlogHandoffPools struct {
	Business *storage.MySQLAdapter
	Probe    *storage.MySQLAdapter
}

type BinlogHandoffReport struct {
	Status            string `json:"status"`
	Original          string `json:"original_source"`
	Replacement       string `json:"replacement_source"`
	CheckpointVersion int64  `json:"checkpoint_version"`
	Cutoff            string `json:"cutoff_gtids"`
	File              string `json:"replacement_file,omitempty"`
	Pos               uint32 `json:"replacement_pos,omitempty"`
	LeaseTermFloor    int64  `json:"lease_term_floor,omitempty"`
}

func (s watermarkState) checkCaptureAllowed() error {
	if s.Handoff != nil {
		stage := "fenced"
		if s.Handoff.Verified {
			stage = "verified"
		}
		if s.Handoff.Transfer != nil {
			stage = "staged"
			if s.Handoff.Transfer.Applying {
				stage = "committing"
			}
			if s.Handoff.Transfer.Finalizing {
				stage = "publishing HA authority"
			}
		}
		return fmt.Errorf("%w: %s original=%s replacement=%s; capture is suspended", errBinlogHandoff, stage, s.Source.Source, s.Handoff.Replacement)
	}
	return nil
}

// CheckCaptureAllowed gates startup before it opens the business pools.
func (w *BinlogRecoveryWatermark) CheckCaptureAllowed(ctx context.Context) error {
	state, err := w.read(ctx)
	if err != nil {
		return err
	}
	return state.checkCaptureAllowed()
}

// CheckCaptureDatabase checks the independently bound pool before engine
// startup can initialize sidecar tables on it.
func (w *BinlogRecoveryWatermark) CheckCaptureDatabase(ctx context.Context, db storage.DBAdapter) error {
	state, err := w.read(ctx)
	if err != nil {
		return err
	}
	if err := state.checkCaptureAllowed(); err != nil || state.Source == nil {
		return err
	}
	pool, ok := db.(*storage.MySQLAdapter)
	if !ok || pool.MetaDB() != state.Source.MetaDB {
		return fmt.Errorf("%w: capture database does not match the bound metadata schema", errBinlogWatermarkMismatch)
	}
	return pool.CheckBinlogSource(ctx, state.Source.Source)
}

// PrepareMySQLHandoff records the verified source fence before inspecting the
// replacement. A repeat verifies the same frozen cutoff with current connections.
func (w *BinlogRecoveryWatermark) PrepareMySQLHandoff(ctx context.Context, original, replacement BinlogHandoffPools, replacementUUID string) (BinlogHandoffReport, error) {
	var report BinlogHandoffReport
	target, err := storage.MySQLBinlogSourceIdentity(map[string]string{"server_uuid": replacementUUID})
	if err != nil {
		return report, fmt.Errorf("%w: invalid replacement UUID", errBinlogHandoff)
	}
	state, err := w.read(ctx)
	if err != nil {
		return report, err
	}
	if state.Source == nil || state.Confirmed.Version <= 0 || state.Pending != nil || state.Source.Source == target {
		return report, fmt.Errorf("%w: requires a fully confirmed source and a distinct replacement", errBinlogHandoff)
	}
	if state.Handoff != nil && state.Handoff.Replacement != target {
		return report, fmt.Errorf("%w: already pinned to replacement %s", errBinlogHandoff, state.Handoff.Replacement)
	}
	if state.Handoff != nil && state.Handoff.Transfer != nil {
		return report, fmt.Errorf("%w: a replacement position is already staged", errBinlogHandoff)
	}
	checkpoint, fence, bizDB, err := verifyHandoffOriginal(ctx, state, original)
	if err != nil {
		return report, err
	}
	cutoff := fence.Executed
	if state.Handoff != nil && state.Handoff.Cutoff != cutoff {
		return report, fmt.Errorf("%w: original source GTIDs changed since the recorded fence", errBinlogHandoff)
	}
	state.Format = 2
	state.Handoff = &binlogHandoff{Replacement: target, Cutoff: cutoff}
	if err := w.write(ctx, state); err != nil {
		return report, err
	}
	conn, _, local, err := inspectHandoffReplacement(ctx, state, replacement, *checkpoint.MySQLGTIDs, bizDB, false)
	if err != nil {
		return report, err
	}
	_ = conn.Close()
	if local != state.Confirmed {
		return report, fmt.Errorf("%w: replacement checkpoint does not match the original", errBinlogHandoff)
	}
	// Recheck the original after the replacement probe to detect changes
	// during the observation interval.
	_, observed, _, err := verifyHandoffOriginal(ctx, state, original)
	if err != nil {
		return report, err
	}
	if observed.Executed != cutoff {
		return report, fmt.Errorf("%w: original source GTIDs changed during verification", errBinlogHandoff)
	}
	state.Handoff.Verified = true
	if err := w.write(ctx, state); err != nil {
		return report, err
	}
	return BinlogHandoffReport{Status: "verified", Original: state.Source.Source, Replacement: target, CheckpointVersion: state.Confirmed.Version, Cutoff: cutoff}, nil
}

// AbortMySQLHandoff removes only the local startup interlock. It rechecks
// the original frozen source and leaves both databases and the checkpoint intact.
func (w *BinlogRecoveryWatermark) AbortMySQLHandoff(ctx context.Context, original BinlogHandoffPools) (BinlogHandoffReport, error) {
	var report BinlogHandoffReport
	state, err := w.read(ctx)
	if err != nil {
		return report, err
	}
	if state.Handoff == nil {
		return BinlogHandoffReport{Status: "no_handoff"}, nil
	}
	if state.Handoff.Transfer != nil && state.Handoff.Transfer.Applying {
		return report, fmt.Errorf("%w: the replacement checkpoint write may have committed; resume --commit", errBinlogHandoff)
	}
	_, fence, _, err := verifyHandoffOriginal(ctx, state, original)
	if err != nil {
		return report, err
	}
	cutoff := fence.Executed
	if cutoff != state.Handoff.Cutoff {
		return report, fmt.Errorf("%w: original source GTIDs changed since the recorded fence", errBinlogHandoff)
	}
	report = BinlogHandoffReport{Status: "aborted", Original: state.Source.Source, Replacement: state.Handoff.Replacement, CheckpointVersion: state.Confirmed.Version, Cutoff: cutoff}
	state.Format, state.Handoff = 1, nil
	if err := w.write(ctx, state); err != nil {
		return BinlogHandoffReport{}, err
	}
	return report, nil
}

func verifyHandoffOriginal(ctx context.Context, state watermarkState, pools BinlogHandoffPools) (binlogCheckpoint, handoffFence, string, error) {
	var checkpoint binlogCheckpoint
	bizDB, err := checkHandoffPools(ctx, pools, state.Source.Source, state.Source.MetaDB)
	if err != nil {
		return checkpoint, handoffFence{}, "", fmt.Errorf("original: %w", err)
	}
	conn, err := pools.Business.DB().Conn(ctx)
	if err != nil {
		return checkpoint, handoffFence{}, "", err
	}
	defer conn.Close()
	fence, err := readHandoffFence(ctx, conn, state.Source.Source, false)
	if err != nil {
		return checkpoint, fence, "", fmt.Errorf("original: %w", err)
	}
	raw, local, err := readHandoffSidecar(ctx, pools.Business, conn, state)
	if err != nil {
		return checkpoint, fence, "", fmt.Errorf("original: %w", err)
	}
	if local != state.Confirmed {
		return checkpoint, fence, "", fmt.Errorf("%w: original checkpoint does not match the independent watermark", errBinlogHandoff)
	}
	if err := json.Unmarshal(raw, &checkpoint); err != nil {
		return checkpoint, fence, "", fmt.Errorf("%w: decode checkpoint: %w", errBinlogHandoff, err)
	}
	if checkpoint.Source != state.Source.Source || checkpoint.Anchor == nil || checkpoint.MySQLGTIDs == nil || checkpoint.GTIDKeysAfter == nil {
		return checkpoint, fence, "", fmt.Errorf("%w: original requires an anchored checkpoint with active GTID event keys", errBinlogHandoff)
	}
	pos := mysql.Position{Name: checkpoint.File, Pos: checkpoint.Pos}
	if err := checkpoint.GTIDKeysAfter.validate(pos); err != nil {
		return checkpoint, fence, "", err
	}
	if err := checkpoint.Anchor.validate(checkpoint.Pos); err != nil {
		return checkpoint, fence, "", err
	}
	known, err := parseCheckpointGTIDs(*checkpoint.MySQLGTIDs)
	if err != nil {
		return checkpoint, fence, "", err
	}
	frozen, err := parseCheckpointGTIDs(fence.Executed)
	if err != nil || !frozen.Contain(known) {
		return checkpoint, fence, "", fmt.Errorf("%w: original cutoff does not contain the checkpoint GTIDs", errBinlogHandoff)
	}
	stream, err := openHandoffLog(ctx, pools.Business, state.Source.Source, bizDB, fence, pos, checkpoint.Anchor)
	if err != nil {
		return checkpoint, fence, "", fmt.Errorf("verify original transaction anchor: %w", err)
	}
	defer stream.close()
	return checkpoint, fence, bizDB, nil
}

func openHandoffLog(ctx context.Context, db *storage.MySQLAdapter, source, bizDB string, fence handoffFence, pos mysql.Position, anchor *binlogAnchor) (*binlogStream, error) {
	dsn, err := mysqldriver.ParseDSN(db.DSN())
	if err != nil {
		return nil, err
	}
	syncerCfg, err := makeBinlogSyncerConfig(db, dsn, fence.ServerID, bizDB)
	if err != nil {
		return nil, err
	}
	stream, err := openBinlogStream(ctx, syncerCfg, source, pos, anchor)
	if err != nil {
		return nil, err
	}
	if !stream.mysqlGTID {
		stream.close()
		return nil, fmt.Errorf("%w: replication connection requires GTID_MODE=ON", errBinlogHandoff)
	}
	return stream, nil
}

func checkHandoffPools(ctx context.Context, pools BinlogHandoffPools, source, metaDB string) (string, error) {
	if pools.Business == nil || pools.Probe == nil || pools.Business == pools.Probe {
		return "", fmt.Errorf("%w: requires two independent MySQL pools", errBinlogHandoff)
	}
	businessSchema := ""
	for _, pool := range []struct {
		name string
		db   *storage.MySQLAdapter
	}{{"business", pools.Business}, {"liveness/lease", pools.Probe}} {
		if pool.db.ServerInfo().Flavor != storage.FlavorMySQL || pool.db.MetaDB() != metaDB {
			return "", fmt.Errorf("%w: %s pool must use native MySQL and metadata schema %q", errBinlogHandoff, pool.name, metaDB)
		}
		dsn, err := mysqldriver.ParseDSN(pool.db.DSN())
		if err != nil || dsn.Net != "tcp" || dsn.DBName == "" || businessSchema != "" && dsn.DBName != businessSchema {
			return "", fmt.Errorf("%w: %s pool has a different or unspecified business schema", errBinlogHandoff, pool.name)
		}
		businessSchema = dsn.DBName
		if err := pool.db.CheckBinlogSource(ctx, source); err != nil {
			return "", fmt.Errorf("%s pool: %w", pool.name, err)
		}
	}
	return businessSchema, nil
}

type handoffFence struct {
	Executed      string
	ServerID      uint32
	End           mysql.Position
	SuperReadOnly bool
	DurableCommit bool
}

func readHandoffFence(ctx context.Context, conn *sql.Conn, source string, allowCommit bool) (handoffFence, error) {
	var result handoffFence
	actual, err := storage.ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return result, err
	}
	if actual != source {
		return result, &storage.BinlogSourceMismatch{Expected: source, Actual: actual}
	}
	var rawVer string
	_ = conn.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&rawVer)
	verInfo := storage.ParseMySQLVersion(rawVer)
	// MySQL 8.0.26+ introduced skip_replica_start / log_replica_updates; older MySQL 8.0.x uses skip_slave_start / log_slave_updates.
	skipReplicaVar := "skip_replica_start"
	logReplicaVar := "log_replica_updates"
	if verInfo.Major > 0 && (verInfo.Major < 8 || (verInfo.Major == 8 && verInfo.Minor == 0 && verInfo.Patch < 26)) {
		skipReplicaVar = "skip_slave_start"
		logReplicaVar = "log_slave_updates"
	}
	var fence, channelsOff, restartSafe, unfiltered, gtidOn, binaryLog, fullRows, logReplicaUpdates bool
	err = conn.QueryRowContext(ctx, fmt.Sprintf(`SELECT @@GLOBAL.server_id, @@GLOBAL.gtid_executed, @@GLOBAL.super_read_only,
		@@GLOBAL.innodb_flush_log_at_trx_commit = 1,
		(@@GLOBAL.performance_schema AND @@GLOBAL.read_only AND @@GLOBAL.persisted_globals_load
			AND EXISTS (SELECT 1 FROM performance_schema.persisted_variables
			            WHERE VARIABLE_NAME = 'super_read_only' AND VARIABLE_VALUE IN ('ON', '1'))
			AND NOT EXISTS (SELECT 1 FROM performance_schema.persisted_variables
			                WHERE VARIABLE_NAME = 'read_only' AND VARIABLE_VALUE IN ('OFF', '0'))),
		NOT EXISTS (SELECT 1 FROM performance_schema.replication_connection_status WHERE SERVICE_STATE <> 'OFF')
			AND NOT EXISTS (SELECT 1 FROM performance_schema.replication_applier_status WHERE SERVICE_STATE <> 'OFF')
			AND NOT EXISTS (SELECT 1 FROM information_schema.plugins WHERE PLUGIN_NAME = 'group_replication'),
		(@@GLOBAL.%s OR NOT EXISTS (SELECT 1 FROM performance_schema.replication_connection_configuration)),
		NOT EXISTS (SELECT 1 FROM performance_schema.replication_applier_filters)
			AND NOT EXISTS (SELECT 1 FROM performance_schema.replication_applier_global_filters),
		@@GLOBAL.gtid_mode = 'ON', @@GLOBAL.log_bin,
		(@@GLOBAL.binlog_format = 'ROW' AND @@GLOBAL.binlog_row_image = 'FULL'), @@GLOBAL.%s`, skipReplicaVar, logReplicaVar)).
		Scan(&result.ServerID, &result.Executed, &result.SuperReadOnly, &result.DurableCommit,
			&fence, &channelsOff, &restartSafe, &unfiltered, &gtidOn, &binaryLog, &fullRows, &logReplicaUpdates)
	if err != nil {
		return result, fmt.Errorf("%w: read MySQL fence: %w", errBinlogHandoff, err)
	}
	if !fence || !channelsOff || !allowCommit && !result.SuperReadOnly {
		return result, fmt.Errorf("%w: %s requires persistent super_read_only, stopped replication channels and no Group Replication plugin", errBinlogHandoff, source)
	}
	if !restartSafe || !unfiltered {
		return result, fmt.Errorf("%w: %s requires skip_replica_start for configured channels and unfiltered replication", errBinlogHandoff, source)
	}
	if !gtidOn || !binaryLog || !fullRows || !logReplicaUpdates {
		return result, fmt.Errorf("%w: %s requires GTID, ROW/FULL binlogs and log_replica_updates", errBinlogHandoff, source)
	}
	var include, exclude, statusGTIDs string
	primaryQuery, fallbackQuery := "SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"
	if verInfo.UseShowBinaryLogStatus {
		primaryQuery, fallbackQuery = "SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"
	}
	if err := conn.QueryRowContext(ctx, primaryQuery).Scan(&result.End.Name, &result.End.Pos, &include, &exclude, &statusGTIDs); err != nil {
		if fbErr := conn.QueryRowContext(ctx, fallbackQuery).Scan(&result.End.Name, &result.End.Pos, &include, &exclude, &statusGTIDs); fbErr != nil {
			return result, fmt.Errorf("%w: read binary log filters: %w", errBinlogHandoff, errors.Join(err, fbErr))
		}
	}
	if result.End.Name == "" || result.End.Pos < 4 || include != "" || exclude != "" || statusGTIDs != result.Executed {
		return result, fmt.Errorf("%w: %s requires a stable, unfiltered binary log", errBinlogHandoff, source)
	}
	set, err := mysql.ParseMysqlGTIDSet(strings.Join(strings.Fields(result.Executed), ""))
	if err != nil {
		return result, fmt.Errorf("%w: read executed GTID set: %w", errBinlogHandoff, err)
	}
	result.Executed = set.String()
	if result.Executed == "" || len(result.Executed) > maxBinlogGTIDBytes {
		return result, fmt.Errorf("%w: executed GTID set is empty or exceeds %d bytes", errBinlogHandoff, maxBinlogGTIDBytes)
	}
	return result, nil
}

func readHandoffSidecar(ctx context.Context, db *storage.MySQLAdapter, conn *sql.Conn, state watermarkState) ([]byte, watermarkCheckpoint, error) {
	_, epoch, found, err := db.LoadConfigFromConn(ctx, conn, "node_epoch")
	if err != nil || !found || string(epoch) != state.Source.Epoch {
		return nil, watermarkCheckpoint{}, fmt.Errorf("%w: node epoch does not match the independent watermark (%v)", errBinlogHandoff, err)
	}
	version, raw, found, err := db.LoadConfigFromConn(ctx, conn, binlogCheckpointConfigKey)
	if err != nil || !found || version <= 0 || len(raw) == 0 {
		return nil, watermarkCheckpoint{}, fmt.Errorf("%w: missing checkpoint version or payload (%v)", errBinlogHandoff, err)
	}
	return raw, identifyWatermarkCheckpoint(version, raw), nil
}

func inspectHandoffReplacement(ctx context.Context, state watermarkState, pools BinlogHandoffPools, acknowledged, expectedSchema string, allowCommit bool) (_ *sql.Conn, fence handoffFence, local watermarkCheckpoint, resultErr error) {
	bizDB, err := checkHandoffPools(ctx, pools, state.Handoff.Replacement, state.Source.MetaDB)
	if err != nil {
		return nil, fence, local, fmt.Errorf("replacement: %w", err)
	}
	if bizDB != expectedSchema {
		return nil, fence, local, fmt.Errorf("%w: replacement business schema %q must match %q", errBinlogHandoff, bizDB, expectedSchema)
	}
	conn, err := pools.Business.DB().Conn(ctx)
	if err != nil {
		return nil, fence, local, err
	}
	defer func() {
		if resultErr != nil {
			_ = conn.Close()
		}
	}()
	fence, err = readHandoffFence(ctx, conn, state.Handoff.Replacement, allowCommit)
	if err != nil {
		return nil, fence, local, fmt.Errorf("replacement: %w", err)
	}
	var missing, extra, purged string
	if err := conn.QueryRowContext(ctx, `SELECT GTID_SUBTRACT(?, ?), GTID_SUBTRACT(?, ?), GTID_SUBTRACT(@@GLOBAL.gtid_purged, ?)`,
		state.Handoff.Cutoff, fence.Executed, fence.Executed, state.Handoff.Cutoff, acknowledged).Scan(&missing, &extra, &purged); err != nil {
		return nil, fence, local, fmt.Errorf("replacement GTID continuity: %w", err)
	}
	if missing != "" || extra != "" || purged != "" {
		return nil, fence, local, fmt.Errorf("%w: replacement GTID continuity failed (missing=%q extra=%q required_history_purged=%q)", errBinlogHandoff, missing, extra, purged)
	}
	_, local, err = readHandoffSidecar(ctx, pools.Business, conn, state)
	return conn, fence, local, err
}
