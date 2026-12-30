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

func TestMySQLDedicatedMetaDBDDLsAndComments(t *testing.T) {
	allSidecarTables := []string{
		"_sync_tx_marker",
		"_sync_raw_capture",
		"_sync_outbox",
		"_sync_applied_events",
		"_sync_row_meta",
		"_sync_checkpoints",
		"_sync_conflicts",
		"_sync_dlq",
		"_sync_config_store",
		"_sync_users",
		"_sync_sessions",
		"_sync_leader_lease",
		"_sync_schema_migrations",
	}

	// 1. Co-located mode (metaDB == "")
	coDDLs, err := BuildMySQLSystemTableDDLs("")
	if err != nil {
		t.Fatalf("BuildMySQLSystemTableDDLs empty failed: %v", err)
	}
	coJoined := strings.Join(coDDLs, "\n")
	if strings.Contains(coJoined, "CREATE DATABASE") {
		t.Fatal("co-located mode must not emit CREATE DATABASE")
	}
	for _, tbl := range allSidecarTables {
		if !strings.Contains(coJoined, "CREATE TABLE IF NOT EXISTS `"+tbl+"`") {
			t.Errorf("co-located DDLs missing table %s", tbl)
		}
	}
	if strings.Count(coJoined, "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync ") != len(allSidecarTables) {
		t.Errorf("expected all %d tables to have TreeSync Chinese table COMMENT", len(allSidecarTables))
	}

	// 2. Dedicated metadata database mode (metaDB == "treesync_meta")
	metaDDLs, err := BuildMySQLSystemTableDDLs("treesync_meta")
	if err != nil {
		t.Fatalf("BuildMySQLSystemTableDDLs dedicated failed: %v", err)
	}
	metaJoined := strings.Join(metaDDLs, "\n")
	if !strings.Contains(metaJoined, "CREATE DATABASE IF NOT EXISTS `treesync_meta`") {
		t.Fatal("dedicated meta_db mode must emit CREATE DATABASE IF NOT EXISTS `treesync_meta`")
	}
	for _, tbl := range allSidecarTables {
		want := "CREATE TABLE IF NOT EXISTS `treesync_meta`.`" + tbl + "`"
		if !strings.Contains(metaJoined, want) {
			t.Errorf("dedicated meta_db DDLs missing %q", want)
		}
	}
	if !strings.Contains(metaJoined, "INSERT IGNORE INTO `treesync_meta`.`_sync_tx_marker`") {
		t.Fatal("seed statement must target dedicated meta_db")
	}

	// 3. Cross-schema trigger DDL targeting dedicated meta_db
	trigDDLs := BuildMySQLTriggerDDLsWithMetaDB("biz_work_orders", "order_id", "treesync_meta", []string{"order_id", "status"})
	trigJoined := strings.Join(trigDDLs, "\n")
	if strings.Count(trigJoined, "INSERT INTO `treesync_meta`.`_sync_raw_capture`") != 3 {
		t.Fatalf("expected all 3 triggers (ai/au/ad) to insert into `treesync_meta`.`_sync_raw_capture`, got:\n%s", trigJoined)
	}

	// 4. SQL injection guard on metaDB
	if _, err := BuildMySQLSystemTableDDLs("treesync_meta; DROP DATABASE prod"); err == nil {
		t.Fatal("expected invalid meta_db identifier to be rejected")
	}
}

func TestParseMySQLVersionMatrix(t *testing.T) {
	cases := []struct {
		raw            string
		flavor         MySQLFlavor
		major, minor   int
		jsonObj        bool
		upsertRowAlias bool
		largePrefix    bool
		showBinlogStat bool
	}{
		{"5.6.51", FlavorMySQL, 5, 6, false, false, false, false},
		{"5.7.6-m16-log", FlavorMySQL, 5, 7, false, false, false, false},
		{"5.7.7-rc", FlavorMySQL, 5, 7, false, false, true, false},
		{"5.7.8-rc", FlavorMySQL, 5, 7, true, false, true, false},
		{"5.7.44-48-log", FlavorMySQL, 5, 7, true, false, true, false},
		{"8.0.19", FlavorMySQL, 8, 0, true, false, true, false},
		{"8.0.20", FlavorMySQL, 8, 0, true, true, true, false},
		{"8.0.36-28", FlavorMySQL, 8, 0, true, true, true, false},
		{"8.4.3", FlavorMySQL, 8, 4, true, true, true, true},
		{"9.0.1", FlavorMySQL, 9, 0, true, true, true, true},
		{"9.1.0-innovation", FlavorMySQL, 9, 1, true, true, true, true},
		{"10.1.48-MariaDB-1~bionic", FlavorMariaDB, 10, 1, false, false, false, false},
		{"10.2.3-MariaDB", FlavorMariaDB, 10, 2, true, false, true, false},
		{"5.5.5-10.11.8-MariaDB-ubu2204", FlavorMariaDB, 10, 11, true, false, true, false},
		{"11.4.2-MariaDB", FlavorMariaDB, 11, 4, true, false, true, false},
	}

	for _, tc := range cases {
		info := ParseMySQLVersion(tc.raw)
		if info.Flavor != tc.flavor || info.Major != tc.major || info.Minor != tc.minor {
			t.Errorf("ParseMySQLVersion(%q) = (%s %d.%d), want (%s %d.%d)",
				tc.raw, info.Flavor, info.Major, info.Minor, tc.flavor, tc.major, tc.minor)
		}
		if info.SupportsJSONObject != tc.jsonObj {
			t.Errorf("ParseMySQLVersion(%q).SupportsJSONObject = %v, want %v", tc.raw, info.SupportsJSONObject, tc.jsonObj)
		}
		if info.SupportsUpsertRowAlias != tc.upsertRowAlias {
			t.Errorf("ParseMySQLVersion(%q).SupportsUpsertRowAlias = %v, want %v", tc.raw, info.SupportsUpsertRowAlias, tc.upsertRowAlias)
		}
		if info.SupportsLargePrefix != tc.largePrefix {
			t.Errorf("ParseMySQLVersion(%q).SupportsLargePrefix = %v, want %v", tc.raw, info.SupportsLargePrefix, tc.largePrefix)
		}
		if info.UseShowBinaryLogStatus != tc.showBinlogStat {
			t.Errorf("ParseMySQLVersion(%q).UseShowBinaryLogStatus = %v, want %v", tc.raw, info.UseShowBinaryLogStatus, tc.showBinlogStat)
		}
	}
}

func TestMySQLLegacy56DegradationAnd8020RowAlias(t *testing.T) {
	// 1. Legacy MySQL 5.6 DDL must cap _sync_row_meta PK to 64 + 127 = 191 chars (764 <= 767 bytes)
	legacyInfo := ParseMySQLVersion("5.6.51")
	ddls, err := BuildMySQLSystemTableDDLsForInfo("treesync_meta", legacyInfo)
	if err != nil {
		t.Fatalf("BuildMySQLSystemTableDDLsForInfo(5.6) failed: %v", err)
	}
	joined := strings.Join(ddls, "\n")
	if !strings.Contains(joined, "table_name VARCHAR(64)") || !strings.Contains(joined, "pk_value VARCHAR(127)") {
		t.Fatalf("MySQL 5.6 DDL must size _sync_row_meta PK within 767-byte Antelope limit, got:\n%s", joined)
	}

	// 2. Legacy MySQL 5.6 triggers must avoid JSON_OBJECT and emit safe CONCAT escaping with numeric typing
	colInfos := []ColumnInfo{
		{Name: "order_id", DataType: "varchar"},
		{Name: "amount", DataType: "decimal"},
		{Name: "notes", DataType: "text"},
	}
	trig56 := strings.Join(BuildMySQLTriggerDDLsForInfo("biz_work_orders", "order_id", "treesync_meta", colInfos, legacyInfo), "\n")
	if strings.Contains(trig56, "JSON_OBJECT(") {
		t.Fatalf("MySQL 5.6 trigger must not use JSON_OBJECT:\n%s", trig56)
	}
	if !strings.Contains(trig56, "CONCAT('{', '\"order_id\":'") {
		t.Fatalf("MySQL 5.6 trigger missing CONCAT JSON builder:\n%s", trig56)
	}
	// Numeric column emits unquoted CAST, string column emits quoted escaped CONCAT
	if !strings.Contains(trig56, "IF(NEW.`amount` IS NULL, 'null', CAST(NEW.`amount` AS CHAR))") {
		t.Fatalf("MySQL 5.6 trigger should emit unquoted numeric expression for decimal column:\n%s", trig56)
	}
	if !strings.Contains(trig56, "REPLACE(CAST(NEW.`notes` AS CHAR)") {
		t.Fatalf("MySQL 5.6 trigger should escape string columns:\n%s", trig56)
	}

	// 3. Upsert syntax: MySQL 8.0.20+/8.4/9.x uses AS `_ts_new`; MariaDB & MySQL < 8.0.20 uses VALUES()
	q84 := BuildMySQLUpsertSQL("biz_work_orders", "order_id", []string{"amount", "order_id", "status"}, ParseMySQLVersion("8.4.3").SupportsUpsertRowAlias)
	if !strings.Contains(q84, "AS `_ts_new` ON DUPLICATE KEY UPDATE `amount` = `_ts_new`.`amount`, `status` = `_ts_new`.`status`") {
		t.Fatalf("MySQL 8.4 upsert must use row alias syntax, got: %s", q84)
	}
	if strings.Contains(q84, "VALUES(`amount`)") {
		t.Fatalf("MySQL 8.4 upsert must not use deprecated VALUES(col), got: %s", q84)
	}

	qMaria := BuildMySQLUpsertSQL("biz_work_orders", "order_id", []string{"amount", "order_id", "status"}, ParseMySQLVersion("10.11.8-MariaDB").SupportsUpsertRowAlias)
	if !strings.Contains(qMaria, "ON DUPLICATE KEY UPDATE `amount` = VALUES(`amount`), `status` = VALUES(`status`)") {
		t.Fatalf("MariaDB upsert must use VALUES(col) syntax, got: %s", qMaria)
	}
	if strings.Contains(qMaria, "AS `_ts_new`") {
		t.Fatalf("MariaDB upsert must not use MySQL 8.0.20 row alias, got: %s", qMaria)
	}

	// 4. _sync_row_meta upsert must qualify existing owner_node_id to avoid Error 1052 ambiguity on MySQL 8.0.20+/8.4/9.x
	rm84 := mysqlRowMetaUpsertClause(qualifySystemTable("", "_sync_row_meta"), true)
	if !strings.Contains(rm84, "IF(`_ts_new`.`owner_node_id` != '', `_ts_new`.`owner_node_id`, `_sync_row_meta`.`owner_node_id`)") {
		t.Fatalf("MySQL 8.4 row_meta upsert must qualify existing owner_node_id, got: %s", rm84)
	}
	rm84MetaDB := mysqlRowMetaUpsertClause(qualifySystemTable("treesync_meta", "_sync_row_meta"), true)
	if !strings.Contains(rm84MetaDB, "IF(`_ts_new`.`owner_node_id` != '', `_ts_new`.`owner_node_id`, `treesync_meta`.`_sync_row_meta`.`owner_node_id`)") {
		t.Fatalf("MySQL 8.4 meta_db row_meta upsert must qualify db.table.owner_node_id, got: %s", rm84MetaDB)
	}
	rm56 := mysqlRowMetaUpsertClause(qualifySystemTable("", "_sync_row_meta"), false)
	if !strings.Contains(rm56, "IF(VALUES(`owner_node_id`) != '', VALUES(`owner_node_id`), `_sync_row_meta`.`owner_node_id`)") {
		t.Fatalf("MySQL 5.6/MariaDB row_meta upsert must use VALUES() + qualified existing column, got: %s", rm56)
	}
}
