package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
)

const mysqlBinlogCheckpointKey = "binlog_checkpoint"

var ErrMySQLHATransferPending = errors.New("MySQL HA authority has not been published")

type MySQLHALeaseSnapshot struct {
	Version int64  `json:"version"`
	SHA256  string `json:"sha256"`
	Term    int64  `json:"term"`
	Holder  string `json:"holder"`
	Expires int64  `json:"expires_ms"`
}

type MySQLHATransfer struct {
	From              string               `json:"from"`
	To                string               `json:"to"`
	LeaseKey          string               `json:"lease_key"`
	Previous          MySQLHALeaseSnapshot `json:"previous"`
	CheckpointVersion int64                `json:"checkpoint_version"`
	CheckpointSHA256  string               `json:"checkpoint_sha256"`
}

type mysqlHATransferBinding struct {
	Transfer MySQLHATransfer `json:"transfer"`
	Active   bool            `json:"active"`
}

func mysqlAuthorityHash(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func (p MySQLHATransfer) Valid() bool {
	validSHA := func(value string) bool {
		b, err := hex.DecodeString(value)
		return err == nil && len(b) == sha256.Size
	}
	for _, source := range []string{p.From, p.To} {
		id, err := MySQLBinlogSourceIdentity(map[string]string{"server_uuid": strings.TrimPrefix(source, "mysql:")})
		if err != nil || id != source {
			return false
		}
	}
	return p.From != p.To && strings.HasPrefix(p.LeaseKey, "leader_lease_") && len(p.LeaseKey) > len("leader_lease_") &&
		p.Previous.Term > 0 && p.Previous.Term <= math.MaxInt64-2 && p.Previous.Version > 0 && p.Previous.Version <= math.MaxInt64-2 &&
		validSHA(p.Previous.SHA256) && p.CheckpointVersion > 1 && validSHA(p.CheckpointSHA256)
}

// InspectMySQLHandoffLease reads the one lease namespace supported by a
// dedicated handoff sidecar. A copied marker is checked against its original
// source, separately from the physical identity of the connection.
func (a *MySQLAdapter) InspectMySQLHandoffLease(ctx context.Context, conn *sql.Conn, physical, authority, key string, requireExpired bool) (*MySQLHALeaseSnapshot, error) {
	if err := checkMySQLBinlogSource(WithMySQLBinlogSource(ctx, physical), conn); err != nil {
		return nil, err
	}
	version, payload, found, err := a.loadConfig(ctx, conn, mysqlHASourceConfig)
	if err != nil {
		return nil, err
	}
	leaseTable := a.sysTable("_sync_leader_lease")
	if !found {
		var anyLease bool
		if err := conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+leaseTable+")").Scan(&anyLease); err != nil {
			return nil, err
		}
		if anyLease {
			return nil, fmt.Errorf("%w: existing MySQL leases have no source authority", ErrMySQLHASourceUnverified)
		}
		return nil, nil
	}
	if err := matchMySQLHABinding(payload, authority); err != nil {
		return nil, err
	}
	snapshot := MySQLHALeaseSnapshot{Version: version, SHA256: mysqlAuthorityHash(payload)}
	var now int64
	err = conn.QueryRowContext(ctx, fmt.Sprintf(`SELECT holder_id, fencing_term, expires_at_ms, %s FROM %s
		WHERE lease_key=? AND NOT EXISTS (SELECT 1 FROM %s WHERE lease_key<>?)`, mysqlLeaseClockMillis, leaseTable, leaseTable), key, key).
		Scan(&snapshot.Holder, &snapshot.Term, &snapshot.Expires, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: handoff requires the node's lease in a dedicated HA sidecar", ErrMySQLHASourceUnverified)
	}
	if err != nil {
		return nil, err
	}
	if requireExpired && snapshot.Holder != "" && snapshot.Expires > now {
		return nil, fmt.Errorf("%w: original MySQL lease is still live", ErrMySQLHASourceUnverified)
	}
	return &snapshot, nil
}

func (a *MySQLAdapter) stageHandoffAuthority(ctx context.Context, tx *sql.Tx, plan MySQLHATransfer) error {
	config := a.sysTable("_sync_config_store")
	lease := a.sysTable("_sync_leader_lease")
	var transactional bool
	schema := a.mysqlLeaseSchema()
	var err error
	if schema != "" {
		err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
			WHERE TABLE_SCHEMA=? AND TABLE_NAME='_sync_leader_lease' AND ENGINE='InnoDB')`, schema).Scan(&transactional)
	} else {
		err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='_sync_leader_lease' AND ENGINE='InnoDB')`).Scan(&transactional)
	}
	if err != nil {
		return err
	}
	if !transactional {
		return fmt.Errorf("%w: replacement lease table requires InnoDB", ErrMySQLHASourceUnverified)
	}
	payload, err := json.Marshal(mysqlHATransferBinding{Transfer: plan})
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE `+config+` SET version=?, payload_json=?
		WHERE config_key=? AND version=? AND SHA2(payload_json,256)=?`,
		plan.Previous.Version+1, string(payload), mysqlHASourceConfig, plan.Previous.Version, plan.Previous.SHA256)
	if err := requireOneHandoffRow(result, err, "replacement HA authority changed"); err != nil {
		return err
	}
	// The marker and retired lease commit together with the checkpoint.
	result, err = tx.ExecContext(ctx, `UPDATE `+lease+` SET holder_id='', expires_at_ms=0, fencing_term=?
		WHERE lease_key=? AND fencing_term=? AND holder_id=? AND expires_at_ms=?`,
		plan.Previous.Term+1, plan.LeaseKey, plan.Previous.Term, plan.Previous.Holder, plan.Previous.Expires)
	return requireOneHandoffRow(result, err, "replacement lease changed")
}

// MySQLHandoffPublished recognises exact pending and active versions of one
// transfer. Once active, the target may already have renewed its lease.
func (a *MySQLAdapter) MySQLHandoffPublished(ctx context.Context, conn *sql.Conn, plan MySQLHATransfer) (bool, error) {
	if err := checkMySQLBinlogSource(WithMySQLBinlogSource(ctx, plan.To), conn); err != nil {
		return false, err
	}
	version, raw, found, err := a.loadConfig(ctx, conn, mysqlHASourceConfig)
	if err != nil {
		return false, err
	}
	var binding mysqlHATransferBinding
	if !found || json.Unmarshal(raw, &binding) != nil || binding.Transfer != plan ||
		(!binding.Active && version != plan.Previous.Version+1) || (binding.Active && version != plan.Previous.Version+2) {
		return false, fmt.Errorf("%w: replacement authority differs from the recorded transfer", ErrMySQLHASourceUnverified)
	}
	return binding.Active, nil
}

func (a *MySQLAdapter) PublishMySQLHandoff(ctx context.Context, conn *sql.Conn, plan MySQLHATransfer) error {
	if !plan.Valid() {
		return fmt.Errorf("%w: invalid HA transfer", ErrMySQLHASourceUnverified)
	}
	previous, err := json.Marshal(mysqlHATransferBinding{Transfer: plan})
	if err != nil {
		return err
	}
	active, err := json.Marshal(mysqlHATransferBinding{Transfer: plan, Active: true})
	if err != nil {
		return err
	}
	return a.withHandoffWrite(ctx, conn, plan.To, func(tx *sql.Tx) error {
		config := a.sysTable("_sync_config_store")
		var transactional bool
		schema := a.mysqlLeaseSchema()
		if schema != "" {
			err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
				WHERE TABLE_SCHEMA=? AND TABLE_NAME='_sync_leader_lease' AND ENGINE='InnoDB')`, schema).Scan(&transactional)
		} else {
			err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
				WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='_sync_leader_lease' AND ENGINE='InnoDB')`).Scan(&transactional)
		}
		if err != nil {
			return err
		}
		if !transactional {
			return fmt.Errorf("%w: replacement lease table requires InnoDB", ErrMySQLHASourceUnverified)
		}
		version, raw, found, err := a.loadConfigForShare(ctx, tx, mysqlBinlogCheckpointKey)
		if err != nil {
			return err
		}
		if !found || version != plan.CheckpointVersion || mysqlAuthorityHash(raw) != plan.CheckpointSHA256 {
			return fmt.Errorf("%w: replacement checkpoint changed before HA publication", ErrMySQLHASourceUnverified)
		}
		var holder string
		var term, expiry int64
		if err := tx.QueryRowContext(ctx, "SELECT holder_id,fencing_term,expires_at_ms FROM "+a.sysTable("_sync_leader_lease")+" WHERE lease_key=? FOR UPDATE",
			plan.LeaseKey).Scan(&holder, &term, &expiry); err != nil {
			return err
		}
		if holder != "" || expiry != 0 || term != plan.Previous.Term+1 {
			return fmt.Errorf("%w: retired replacement lease changed before publication", ErrMySQLHASourceUnverified)
		}
		result, err := tx.ExecContext(ctx, `UPDATE `+config+` SET version=?, payload_json=?
			WHERE config_key=? AND version=? AND SHA2(payload_json,256)=?
			  AND @@GLOBAL.read_only=1 AND @@GLOBAL.super_read_only=0 AND @@GLOBAL.innodb_flush_log_at_trx_commit=1`,
			plan.Previous.Version+2, string(active), mysqlHASourceConfig, plan.Previous.Version+1, mysqlAuthorityHash(previous))
		return requireOneHandoffRow(result, err, "replacement HA authority or write window changed")
	})
}

// CheckMySQLHACaptureCheckpoint authorizes use of the shared checkpoint only
// after a completed transfer and under the corresponding live lease.
func (a *MySQLAdapter) CheckMySQLHACaptureCheckpoint(ctx context.Context, conn *sql.Conn, version int64, payload []byte) error {
	fence, ok := ctx.Value(leaderFenceKey{}).(leaderFence)
	if !ok || mysqlBinlogSource(ctx) == "" {
		return ErrLeaseFenced
	}
	authorityVersion, raw, found, err := a.loadConfig(ctx, conn, mysqlHASourceConfig)
	if err != nil {
		return err
	}
	var binding mysqlHATransferBinding
	if !found || json.Unmarshal(raw, &binding) != nil || !binding.Transfer.Valid() || !binding.Active ||
		binding.Transfer.To != mysqlBinlogSource(ctx) || fence.key != binding.Transfer.LeaseKey ||
		fence.term <= binding.Transfer.Previous.Term+1 || authorityVersion != binding.Transfer.Previous.Version+2 {
		return fmt.Errorf("%w: no published HA handoff for this lease", ErrMySQLHASourceUnverified)
	}
	p := binding.Transfer
	if version < p.CheckpointVersion || (version == p.CheckpointVersion && mysqlAuthorityHash(payload) != p.CheckpointSHA256) {
		return fmt.Errorf("%w: checkpoint precedes or disagrees with the HA handoff", ErrMySQLHASourceUnverified)
	}
	return nil
}

func HasLeaderFence(ctx context.Context) bool {
	_, ok := ctx.Value(leaderFenceKey{}).(leaderFence)
	return ok
}
