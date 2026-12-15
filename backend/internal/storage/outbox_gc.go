package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
)

// OutboxPrunedThroughKey stores the highest actually deleted Outbox sequence in the config version.
const OutboxPrunedThroughKey = "outbox_pruned_through"

// pruneOutbox saves evidence and deletes exactly the selected rows in the same transaction.
func pruneOutbox(ctx context.Context, db *sql.DB, dialect, lease, outbox, config string, cutoff any, chunk int, force bool, policy SidecarPrunePolicy) (int64, error) {
	parameter := func(i int) string {
		if dialect == "postgres" {
			return "$" + strconv.Itoa(i)
		}
		return "?"
	}
	var removed int64
	for {
		if force {
			historyGapStoreMu.Lock()
		}
		pruneChunk := func() (int, error) {
			if force && policy.AllowForceOutboxPrune != nil && !policy.AllowForceOutboxPrune() {
				return 0, nil
			}
			tx, err := beginFencedWrite(ctx, db, dialect, nil)
			if err != nil {
				return 0, err
			}
			defer tx.Rollback()
			lock := " FOR UPDATE"
			if dialect == "sqlite" {
				if _, err := tx.ExecContext(ctx, "UPDATE "+config+" SET version=version WHERE config_key=?", OutboxPrunedThroughKey); err != nil {
					return 0, err
				}
				lock = ""
			}
			columns := "seq_id"
			where := " WHERE created_at < " + parameter(1)
			args := []any{cutoff}
			if force {
				columns += ",event_id,table_name,op,pk_column,pk_value," +
					"owner_node_id,old_owner_node_id,COALESCE(target_nodes_json,'')," +
					"origin_node_id,origin_level,received_from,COALESCE(hops_json,'[]')," +
					"hlc_ts,hlc_logical,hlc_node,COALESCE(base_hlc,'')," +
					"COALESCE(before_json,''),COALESCE(after_json,''),COALESCE(changed_cols_json,'[]'),config_version,created_at"
			} else {
				where += " AND seq_id <= " + parameter(2)
				args = append(args, policy.MaxOutboxSeq)
			}
			args = append(args, chunk)
			query := "SELECT " + columns + " FROM " + outbox + where + " ORDER BY seq_id LIMIT " + parameter(len(args)) + lock
			rows, err := tx.QueryContext(ctx, query, args...)
			if err != nil {
				return 0, err
			}
			var events []model.SyncEvent
			var seqs []int64
			if force {
				events, err = scanOutboxRows(rows)
				for _, event := range events {
					seqs = append(seqs, event.SeqID)
				}
			} else {
				for rows.Next() {
					var seq int64
					if err = rows.Scan(&seq); err != nil {
						break
					}
					seqs = append(seqs, seq)
				}
				if err == nil {
					err = rows.Err()
				}
			}
			rows.Close()
			if err != nil || len(seqs) == 0 {
				return 0, err
			}
			if force && policy.BuildOutboxGaps != nil {
				if gaps := policy.BuildOutboxGaps(events); len(gaps) > 0 {
					if err := saveOutboxGapsTx(ctx, tx, dialect, config, parameter, lock, gaps); err != nil {
						return 0, fmt.Errorf("save force-pruned outbox gaps: %w", err)
					}
				}
			}
			if err := savePrunedThrough(ctx, tx, dialect, config, parameter, seqs[len(seqs)-1]); err != nil {
				return 0, fmt.Errorf("save Outbox pruning boundary: %w", err)
			}
			ids := make([]any, len(seqs))
			binds := make([]string, len(seqs))
			for i, seq := range seqs {
				ids[i], binds[i] = seq, parameter(i+1)
			}
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+outbox+" WHERE seq_id IN ("+strings.Join(binds, ",")+")", ids...); err != nil {
				return 0, err
			}
			if force && policy.AllowForceOutboxPrune != nil && !policy.AllowForceOutboxPrune() {
				return 0, nil
			}
			return len(seqs), commitLeaderWrite(ctx, tx, lease, dialect)
		}
		var count int
		var err error
		if force || dialect == "sqlite" {
			count, err = pruneChunk()
		} else {
			err = RetryTransient(ctx, 3, func() error {
				count, err = pruneChunk()
				return err
			})
		}
		if force {
			historyGapStoreMu.Unlock()
		}
		if err != nil {
			return removed, err
		}
		removed += int64(count)
		if count < chunk {
			return removed, nil
		}
		if !force && dialect != "sqlite" {
			select {
			case <-ctx.Done():
				return removed, ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

func savePrunedThrough(ctx context.Context, tx *sql.Tx, dialect, table string, parameter func(int) string, seq int64) error {
	target := table + " AS prune_state"
	update := " ON CONFLICT(config_key) DO UPDATE SET version=excluded.version WHERE excluded.version > prune_state.version"
	if dialect == "mysql" {
		// Use a bind for the repeated value on both old and new MySQL.
		update = " ON DUPLICATE KEY UPDATE version=GREATEST(version, " + parameter(3) + ")"
		target = table
	}
	query := "INSERT INTO " + target + "(config_key,version,payload_json) VALUES (" + parameter(1) + "," + parameter(2) + ",'{}')" + update
	args := []any{OutboxPrunedThroughKey, seq}
	if dialect == "mysql" {
		args = append(args, seq)
	}
	_, err := tx.ExecContext(ctx, query, args...)
	return err
}

func saveOutboxGapsTx(ctx context.Context, tx *sql.Tx, dialect, table string, parameter func(int) string, lock string, newGaps []model.HistoryGapRecord) error {
	var version int64
	var raw []byte
	var gaps []model.HistoryGapRecord
	err := tx.QueryRowContext(ctx, "SELECT version,payload_json FROM "+table+" WHERE config_key="+parameter(1)+lock, historyGapsConfigKey).Scan(&version, &raw)
	if err == nil {
		if err := json.Unmarshal(raw, &gaps); err != nil {
			return err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	for _, gap := range newGaps {
		gaps = mergeHistoryGap(gaps, gap)
	}
	raw, err = json.Marshal(gaps)
	if err != nil {
		return err
	}
	update := " ON CONFLICT(config_key) DO UPDATE SET version=excluded.version,payload_json=excluded.payload_json"
	if dialect == "mysql" {
		update = " ON DUPLICATE KEY UPDATE version=VALUES(version),payload_json=VALUES(payload_json)"
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+table+"(config_key,version,payload_json) VALUES ("+
		parameter(1)+","+parameter(2)+","+parameter(3)+")"+update, historyGapsConfigKey, version+1, string(raw))
	return err
}
