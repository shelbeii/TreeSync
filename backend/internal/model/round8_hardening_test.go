package model

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRound8_DecodeJSONPreserveNumbersRejectsTrailingAndNullUnmarshal(t *testing.T) {
	var dst map[string]any
	if err := DecodeJSONPreserveNumbers([]byte(`{"id":9007199254740993} extra`), &dst); err == nil {
		t.Fatalf("expected trailing token error from DecodeJSONPreserveNumbers")
	}
	if err := DecodeJSONReaderPreserveNumbers(strings.NewReader(`{"id":1} {"id":2}`), &dst); err == nil {
		t.Fatalf("expected trailing JSON value error from DecodeJSONReaderPreserveNumbers")
	}
	if err := DecodeJSONPreserveNumbers([]byte(`{"id":9007199254740993}`), &dst); err != nil {
		t.Fatalf("valid JSON failed: %v", err)
	}

	// JSON null unmarshal into custom types must be a clean no-op without error.
	evt := SyncEvent{EventID: "keep-me"}
	if err := json.Unmarshal([]byte("null"), &evt); err != nil {
		t.Fatalf("unmarshal null into SyncEvent failed: %v", err)
	}
	if evt.EventID != "keep-me" {
		t.Fatalf("expected JSON null unmarshal to be no-op, got %+v", evt)
	}
	var cr ConflictRecord
	if err := json.Unmarshal([]byte("null"), &cr); err != nil {
		t.Fatalf("unmarshal null into ConflictRecord failed: %v", err)
	}
	var dlq DLQRecord
	if err := json.Unmarshal([]byte("null"), &dlq); err != nil {
		t.Fatalf("unmarshal null into DLQRecord failed: %v", err)
	}
}
