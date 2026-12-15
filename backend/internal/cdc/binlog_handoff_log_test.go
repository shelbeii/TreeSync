package cdc

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestHandoffFingerprintKeepsRowBytesAndOrder(t *testing.T) {
	fingerprint := func(id uint64, values []string) []byte {
		t.Helper()
		table := &replication.TableMapEvent{TableID: id, Schema: []byte("biz"), Table: []byte("orders")}
		rows := &replication.RowsEvent{Table: table, TableID: id}
		for _, value := range values {
			rows.Rows = append(rows.Rows, []any{value})
		}
		event := &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.WRITE_ROWS_EVENTv2}, Event: rows}
		var buf bytes.Buffer
		encoder := json.NewEncoder(&buf)
		inTx := true
		if err := fingerprintHandoffEvent(encoder, &replication.BinlogEvent{Event: table}, &inTx); err != nil {
			t.Fatal(err)
		}
		if err := fingerprintHandoffEvent(encoder, event, &inTx); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(rows.Rows[0], []any{values[0]}) {
			t.Fatal("fingerprint mutated the input row")
		}
		return buf.Bytes()
	}
	first := fingerprint(10, []string{"\xff", "second"})
	if !bytes.Equal(first, fingerprint(41, []string{"\xff", "second"})) {
		t.Fatal("replica table ID changed the content proof")
	}
	if bytes.Equal(first, fingerprint(41, []string{"\xfe", "second"})) {
		t.Fatal("different non-UTF-8 row values share a content proof")
	}
	if bytes.Equal(first, fingerprint(41, []string{"second", "\xff"})) {
		t.Fatal("row order was erased from the content proof")
	}
}
