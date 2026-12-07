package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/treesync/treesync/internal/model"
)

// pruneExpiredOutbox saves evidence and deletes exactly the selected rows in the same transaction.
func pruneExpiredOutbox(ctx context.Context, db *sql.DB, dialect, lease, outbox, config string, cutoff any, chunk int, buildGaps func([]model.SyncEvent) []model.HistoryGapRecord) (int64, error) {
	parameter := func(i int) string {
		if dialect == "postgres" {
			return "$" + strconv.Itoa(i)
		}
		return "?"
	}
	var removed int64
	for {
		historyGapStoreMu.Lock()
		count, err := func() (int, error) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return 0, err
			}
			defer tx.Rollback()
			lock := " FOR UPDATE"
			if dialect == "sqlite" {
				if _, err := tx.ExecContext(ctx, "UPDATE "+config+" SET version=version WHERE config_key=?", historyGapsConfigKey); err != nil {
					return 0, err
				}
				lock = ""
			}
			query := "SELECT seq_id,event_id,table_name,op,pk_column,pk_value," +
				"owner_node_id,old_owner_node_id,COALESCE(target_nodes_json,'')," +
				"origin_node_id,origin_level,received_from,COALESCE(hops_json,'[]')," +
				"hlc_ts,hlc_logical,hlc_node,COALESCE(base_hlc,'')," +
				"COALESCE(before_json,''),COALESCE(after_json,''),COALESCE(changed_cols_json,'[]'),config_version,created_at" +
				" FROM " + outbox + " WHERE created_at < " + parameter(1) + " ORDER BY seq_id LIMIT " + parameter(2) + lock
			rows, err := tx.QueryContext(ctx, query, cutoff, chunk)
			if err != nil {
				return 0, err
			}
			events, err := scanOutboxRows(rows)
			rows.Close()
			if err != nil || len(events) == 0 {
				return 0, err
			}
			if buildGaps != nil {
				if gaps := buildGaps(events); len(gaps) > 0 {
					if err := saveOutboxGapsTx(ctx, tx, dialect, config, parameter, lock, gaps); err != nil {
						return 0, fmt.Errorf("save force-pruned outbox gaps: %w", err)
					}
				}
			}
			ids := make([]any, len(events))
			binds := make([]string, len(events))
			for i, event := range events {
				ids[i], binds[i] = event.SeqID, parameter(i+1)
			}
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+outbox+" WHERE seq_id IN ("+strings.Join(binds, ",")+")", ids...); err != nil {
				return 0, err
			}
			return len(events), commitLeaderWrite(ctx, tx, lease, dialect)
		}()
		historyGapStoreMu.Unlock()
		if err != nil {
			return removed, err
		}
		removed += int64(count)
		if count < chunk {
			return removed, nil
		}
	}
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
