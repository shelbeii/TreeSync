package transport

import (
	"io"
	"strings"
	"testing"
)

func TestAuditRowsFrameBudgetAndCompletion(t *testing.T) {
	const budget = 100
	row := "{\"row\":{\"pk\":\"a\",\"hash\":\"abc\",\"data\":{\"revision\":9007199254740993}}}\n"
	summary := "{\"summary\":{\"node_id\":\"peer\",\"hash_version\":2,\"buckets\":[]}}\n"
	count := 0
	consume := func(item AuditStreamRow) error {
		if item.PK != "a" || string(item.Data) != "{\"revision\":9007199254740993}" {
			t.Fatalf("unexpected wire row: %+v", item)
		}
		count++
		return nil
	}
	complete, err := readAuditRows(strings.NewReader(strings.Repeat(row, 3)+summary), budget, consume)
	if err != nil || complete == nil || complete.HashVersion != 2 || count != 3 {
		t.Fatalf("combined stream should exceed the per-frame limit: summary=%+v rows=%d err=%v", complete, count, err)
	}
	for _, tc := range []struct {
		name string
		body string
	}{
		{"missing_summary", row},
		{"truncated_frame", row + "{\"summary\":"},
		{"trailing_row", summary + row},
		{"oversized_row", strings.Repeat("x", 2*budget) + "\n" + summary},
		{"terminal_failure", row + "{\"error\":\"cancelled\"}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if complete, err := readAuditRows(strings.NewReader(tc.body), budget, consume); err == nil || complete != nil {
				t.Fatalf("incomplete stream was accepted: %+v %v", complete, err)
			}
		})
	}
	t.Run("visitor_failure", func(t *testing.T) {
		if complete, err := readAuditRows(strings.NewReader(row+summary), budget, func(AuditStreamRow) error { return io.ErrClosedPipe }); err != io.ErrClosedPipe || complete != nil {
			t.Fatalf("stream ignored a rejected row: %+v %v", complete, err)
		}
	})
}
