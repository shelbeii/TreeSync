package storage

import (
	"strings"
	"testing"

	"github.com/treesync/treesync/internal/rules"
)

func TestMySQLTriggerDDLAndSecurityGuards(t *testing.T) {
	ddls := BuildMySQLTriggerDDLs("biz_work_orders", "order_id", []string{"order_id", "station_id", "status"})
	if len(ddls) != 6 {
		t.Fatalf("expected 6 DDL statements (3 drops + 3 creates), got %d", len(ddls))
	}
	joined := strings.Join(ddls, "\n")
	for _, want := range []string{
		"IF @treesync_applying IS NULL THEN",
		"JSON_OBJECT('order_id', NEW.`order_id`, 'station_id', NEW.`station_id`, 'status', NEW.`status`)",
		"AFTER INSERT ON `biz_work_orders`",
		"AFTER UPDATE ON `biz_work_orders`",
		"AFTER DELETE ON `biz_work_orders`",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("MySQL trigger DDL missing expected clause %q", want)
		}
	}

	// SQL injection guard
	if err := ValidateIdentifier("users; DROP TABLE users;--"); err == nil {
		t.Fatal("expected SQL injection identifier to be rejected")
	}
	if err := ValidateIdentifier("biz_work_orders"); err != nil {
		t.Fatalf("expected valid identifier to pass: %v", err)
	}

	// Schema evolution column filter
	row := map[string]any{"id": "1", "title": "A", "new_v2_col": "extra"}
	filtered, err := FilterColumnsForTarget(row, []string{"id", "title"}, rules.SchemaIgnoreExtraCols)
	if err != nil {
		t.Fatalf("IGNORE_EXTRA_COLS should not error: %v", err)
	}
	if _, has := filtered["new_v2_col"]; has {
		t.Fatal("extra column should be stripped in IGNORE_EXTRA_COLS mode")
	}
	if _, err := FilterColumnsForTarget(row, []string{"id", "title"}, rules.SchemaSendToDLQ); err == nil {
		t.Fatal("SEND_TO_DLQ must return error when target table misses columns")
	}
}
