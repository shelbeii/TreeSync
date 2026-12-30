package storage

import (
	"strings"
	"testing"
)

func TestParsePostgresVersionNum(t *testing.T) {
	cases := []struct {
		num     string
		raw     string
		major   int
		minor   int
		execFn  bool
	}{
		{"90624", "PostgreSQL 9.6.24", 9, 6, false},
		{"100023", "PostgreSQL 10.23", 10, 23, false},
		{"110022", "PostgreSQL 11.22", 11, 22, true},
		{"140011", "PostgreSQL 14.11", 14, 11, true},
		{"160004", "PostgreSQL 16.4", 16, 4, true},
		{"170002", "PostgreSQL 17.2", 17, 2, true},
	}
	for _, tc := range cases {
		info := ParsePostgresVersionNum(tc.num, tc.raw)
		if info.Major != tc.major || info.Minor != tc.minor || info.UseExecuteFunction != tc.execFn {
			t.Errorf("ParsePostgresVersionNum(%q) = (major=%d minor=%d execFn=%v), want (%d %d %v)",
				tc.num, info.Major, info.Minor, info.UseExecuteFunction, tc.major, tc.minor, tc.execFn)
		}
	}
}

func TestPostgresSystemTableDDLsAndDedicatedMetaSchema(t *testing.T) {
	allTables := []string{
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

	// 1. Co-located in public schema (empty metaSchema)
	coDDLs, err := BuildPostgresSystemTableDDLs("")
	if err != nil {
		t.Fatalf("BuildPostgresSystemTableDDLs empty failed: %v", err)
	}
	coJoined := strings.Join(coDDLs, "\n")
	if strings.Contains(coJoined, "CREATE SCHEMA") {
		t.Fatal("co-located mode must not emit CREATE SCHEMA")
	}
	for _, tbl := range allTables {
		if !strings.Contains(coJoined, `CREATE TABLE IF NOT EXISTS "`+tbl+`"`) {
			t.Errorf("co-located PG DDLs missing table %s", tbl)
		}
		if !strings.Contains(coJoined, `COMMENT ON TABLE "`+tbl+`" IS 'TreeSync `) {
			t.Errorf("co-located PG DDLs missing Chinese comment for %s", tbl)
		}
	}

	// 2. Dedicated metadata schema (metaSchema = "treesync_meta")
	metaDDLs, err := BuildPostgresSystemTableDDLs("treesync_meta")
	if err != nil {
		t.Fatalf("BuildPostgresSystemTableDDLs dedicated failed: %v", err)
	}
	metaJoined := strings.Join(metaDDLs, "\n")
	if !strings.Contains(metaJoined, `CREATE SCHEMA IF NOT EXISTS "treesync_meta"`) {
		t.Fatal("dedicated meta schema mode must emit CREATE SCHEMA")
	}
	for _, tbl := range allTables {
		want := `CREATE TABLE IF NOT EXISTS "treesync_meta"."` + tbl + `"`
		if !strings.Contains(metaJoined, want) {
			t.Errorf("dedicated PG DDLs missing %s", want)
		}
	}
	if !strings.Contains(metaJoined, `INSERT INTO "treesync_meta"."_sync_tx_marker" (id, last_event_id) VALUES (1, '') ON CONFLICT (id) DO NOTHING`) {
		t.Fatal("dedicated PG DDLs missing _sync_tx_marker seed statement")
	}

	// 3. SQL injection rejection
	if _, err := BuildPostgresSystemTableDDLs(`treesync_meta"; DROP SCHEMA public;--`); err == nil {
		t.Fatal("expected SQL injection schema name to be rejected")
	}
}

func TestPostgresTriggerDDLsAndUpsert(t *testing.T) {
	// PG 16: EXECUTE FUNCTION + cross-schema trigger function
	ddls16 := BuildPostgresTriggerDDLs("biz_work_orders", "order_id", "public", "treesync_meta", DefaultPostgresServerInfo())
	if len(ddls16) != 3 {
		t.Fatalf("expected 3 statements (fn, drop trigger, create trigger), got %d", len(ddls16))
	}
	joined16 := strings.Join(ddls16, "\n")
	for _, want := range []string{
		`CREATE OR REPLACE FUNCTION "treesync_meta"."_sync_fn_biz_work_orders"() RETURNS trigger`,
		`IF current_setting('treesync.applying', true) = '1' THEN`,
		`INSERT INTO "treesync_meta"."_sync_raw_capture"`,
		`row_to_json(NEW)::text`,
		`row_to_json(OLD)::text`,
		`AFTER INSERT OR UPDATE OR DELETE ON "public"."biz_work_orders"`,
		`FOR EACH ROW EXECUTE FUNCTION "treesync_meta"."_sync_fn_biz_work_orders"()`,
	} {
		if !strings.Contains(joined16, want) {
			t.Errorf("PG 16 trigger DDL missing %q:\n%s", want, joined16)
		}
	}

	// PG 10: must degrade to EXECUTE PROCEDURE
	pg10 := ParsePostgresVersionNum("100023", "PostgreSQL 10.23")
	joined10 := strings.Join(BuildPostgresTriggerDDLs("biz_work_orders", "order_id", "public", "", pg10), "\n")
	if !strings.Contains(joined10, `FOR EACH ROW EXECUTE PROCEDURE "public"."_sync_fn_biz_work_orders"()`) {
		t.Errorf("PG 10 trigger DDL must use EXECUTE PROCEDURE:\n%s", joined10)
	}

	// Upsert multi-column & PK-only
	qMulti := BuildPostgresUpsertSQL("public", "biz_work_orders", "order_id", []string{"amount", "order_id", "status"})
	wantMulti := `INSERT INTO "public"."biz_work_orders" ("amount", "order_id", "status") VALUES ($1, $2, $3) ON CONFLICT ("order_id") DO UPDATE SET "amount" = EXCLUDED."amount", "status" = EXCLUDED."status"`
	if qMulti != wantMulti {
		t.Fatalf("BuildPostgresUpsertSQL multi =\n%s\nwant:\n%s", qMulti, wantMulti)
	}
	qPKOnly := BuildPostgresUpsertSQL("public", "biz_tags", "tag_id", []string{"tag_id"})
	wantPKOnly := `INSERT INTO "public"."biz_tags" ("tag_id") VALUES ($1) ON CONFLICT ("tag_id") DO NOTHING`
	if qPKOnly != wantPKOnly {
		t.Fatalf("BuildPostgresUpsertSQL pk-only =\n%s\nwant:\n%s", qPKOnly, wantPKOnly)
	}
}

func TestCoercePGValueCrossDB(t *testing.T) {
	if got := coercePGValue(float64(42), "bigint"); got != int64(42) {
		t.Errorf("float64(42) -> bigint = %T(%v), want int64(42)", got, got)
	}
	if got := coercePGValue("10086", "integer"); got != int64(10086) {
		t.Errorf(`"10086" -> integer = %T(%v), want int64(10086)`, got, got)
	}
	if got := coercePGValue(float64(1), "boolean"); got != true {
		t.Errorf("float64(1) -> boolean = %T(%v), want true", got, got)
	}
	if got := coercePGValue("0", "boolean"); got != false {
		t.Errorf(`"0" -> boolean = %T(%v), want false`, got, got)
	}
	if got := coercePGValue(map[string]any{"k": "v"}, "jsonb"); got != `{"k":"v"}` {
		t.Errorf("map -> jsonb = %T(%v), want JSON string", got, got)
	}
	if got := coercePGValue(float64(1722), "character varying"); got != "1722" {
		t.Errorf("float64(1722) -> varchar = %T(%v), want \"1722\"", got, got)
	}
	if got := coercePGValue(nil, "integer"); got != nil {
		t.Errorf("nil -> integer = %v, want nil", got)
	}
}
