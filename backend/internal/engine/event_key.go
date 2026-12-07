package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

func normalizeEventKey(evt model.SyncEvent) (model.SyncEvent, error) {
	if evt.Op == model.OpDDL || !strings.Contains(evt.PKColumn, ",") {
		return evt, nil
	}
	cols, err := storage.ParsePrimaryKeys(evt.PKColumn)
	if err != nil {
		return evt, err
	}
	image := evt.AfterData
	if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
		image = evt.BeforeData
	}
	hasKey := true
	for _, col := range cols {
		if image[col] == nil {
			hasKey = false
			break
		}
	}
	if hasKey {
		exact := storage.FormatRowPK(image, cols)
		parts, err := storage.SplitPKValue(exact, cols)
		if err != nil {
			return evt, err
		}
		if evt.PKValue == strings.Join(parts, storage.CompositePKSep) || evt.PKValue == exact {
			evt.PKValue = exact
			return evt, nil
		}
		return evt, fmt.Errorf("composite key %q differs from the row image", evt.PKValue)
	}
	if strings.HasPrefix(evt.PKValue, storage.CompositePKV2Prefix) {
		// A concatenated legacy key can itself begin with a syntactically valid
		// v2 prefix. Without a row image it is unsafe to choose either meaning.
		return evt, fmt.Errorf("composite key %q requires a complete primary key image", evt.PKValue)
	} else if strings.Count(evt.PKValue, storage.CompositePKSep) != len(cols)-1 {
		return evt, fmt.Errorf("ambiguous legacy composite key %q requires a complete primary key image", evt.PKValue)
	}
	return evt, nil
}

func primaryKeyImage(spec string, row map[string]any) map[string]any {
	cols, err := storage.ParsePrimaryKeys(spec)
	if err != nil || row == nil {
		return nil
	}
	image := make(map[string]any, len(cols))
	for _, col := range cols {
		if value := row[col]; value != nil {
			image[col] = value
		}
	}
	return image
}

func (e *NodeEngine) normalizeIncomingKeys(ctx context.Context, from string, events []model.SyncEvent, resp *model.PushResponse) ([]model.SyncEvent, error) {
	var result []model.SyncEvent
	for i, evt := range events {
		normalized, err := normalizeEventKey(evt)
		if err == nil && result == nil && normalized.PKValue == evt.PKValue {
			continue
		}
		if result == nil {
			result = make([]model.SyncEvent, i, len(events))
			copy(result, events[:i])
		}
		if err == nil {
			result = append(result, normalized)
			continue
		}
		if applied, checkErr := e.db.IsEventApplied(ctx, evt.EventID); checkErr != nil {
			return nil, checkErr
		} else if applied {
			resp.SkippedIdemp++
			continue
		}
		evt.ReceivedFrom = from
		rec := model.DLQRecord{
			DLQID: uuid.NewString(), EventID: evt.EventID, TableName: evt.TableName,
			PKValue: evt.PKValue, Payload: evt, ErrorMsg: err.Error(), Status: "PENDING", CreatedAt: time.Now(),
		}
		if err := e.db.SaveDLQ(ctx, rec); err != nil {
			return nil, err
		}
		if err := e.db.MarkEventApplied(ctx, evt, "DLQ"); err != nil {
			return nil, err
		}
		resp.DLQCount++
	}
	if result == nil {
		return events, nil
	}
	return result, nil
}
