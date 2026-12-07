package model

import (
	"encoding/json"
	"testing"
)

func TestJSONPreserves64BitSnowflakeIDs(t *testing.T) {
	const snowflake int64 = 1845678901234567891 // > 2^53 (9007199254740992)

	orig := SyncEvent{
		EventID:   "ev-sf-1",
		TableName: "biz_orders",
		Op:        OpInsert,
		PKColumn:  "id",
		PKValue:   "1845678901234567891",
		AfterData: map[string]any{
			"id":     snowflake,
			"amount": 125.5,
			"note":   nil,
		},
	}
	raw, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("marshal SyncEvent: %v", err)
	}
	var decoded SyncEvent
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal SyncEvent: %v", err)
	}
	gotID, ok := decoded.AfterData["id"].(int64)
	if !ok || gotID != snowflake {
		t.Fatalf("64-bit Snowflake ID corrupted: got %T(%v), want int64(%d)", decoded.AfterData["id"], decoded.AfterData["id"], snowflake)
	}
	if decoded.AfterData["note"] != nil {
		t.Fatalf("expected nil preserved, got %#v", decoded.AfterData["note"])
	}

	// Verify PullResponse (slice of SyncEvent) & SnapshotPage & AuditRowDiff as well
	pullRaw, _ := json.Marshal(PullResponse{FromNodeID: "n1", Events: []SyncEvent{orig}})
	var pullDec PullResponse
	if err := json.Unmarshal(pullRaw, &pullDec); err != nil {
		t.Fatalf("unmarshal PullResponse: %v", err)
	}
	if got, ok := pullDec.Events[0].AfterData["id"].(int64); !ok || got != snowflake {
		t.Fatalf("PullResponse corrupted Snowflake ID: %T(%v)", pullDec.Events[0].AfterData["id"], pullDec.Events[0].AfterData["id"])
	}

	snapRaw, _ := json.Marshal(SnapshotPage{TableName: "biz_orders", PKColumn: "id", Rows: []map[string]any{{"id": snowflake}}})
	var snapDec SnapshotPage
	if err := json.Unmarshal(snapRaw, &snapDec); err != nil {
		t.Fatalf("unmarshal SnapshotPage: %v", err)
	}
	if got, ok := snapDec.Rows[0]["id"].(int64); !ok || got != snowflake {
		t.Fatalf("SnapshotPage corrupted Snowflake ID: %T(%v)", snapDec.Rows[0]["id"], snapDec.Rows[0]["id"])
	}
}
