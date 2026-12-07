package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNativePKSQLBuilders(t *testing.T) {
	// 1. Native ORDER BY must never wrap PK columns in CAST (avoids full-table filesorts).
	mysqlOrder := BuildNativePKOrderClause(quoteMySQLIdent, []string{"tenant_id", "order_id"})
	if mysqlOrder != "`tenant_id` ASC, `order_id` ASC" || strings.Contains(mysqlOrder, "CAST") {
		t.Fatalf("unexpected MySQL order clause: %q", mysqlOrder)
	}
	pgOrder := BuildNativePKOrderClause(quotePGIdent, []string{"id"})
	if pgOrder != `"id" ASC` || strings.Contains(pgOrder, "CAST") {
		t.Fatalf("unexpected PG order clause: %q", pgOrder)
	}

	// 2. Native keyset cursor and exact PK predicates (single & composite).
	if got := BuildNativePKCursorWhere(quoteMySQLIdent, mysqlPlaceholder, []string{"id"}, 1); got != "`id` > ?" {
		t.Fatalf("unexpected MySQL single cursor: %q", got)
	}
	if got := BuildNativePKCursorWhere(quoteMySQLIdent, mysqlPlaceholder, []string{"tenant_id", "order_id"}, 1); got != "(`tenant_id`, `order_id`) > (?, ?)" {
		t.Fatalf("unexpected MySQL composite cursor: %q", got)
	}
	if got := BuildNativePKCursorWhere(quotePGIdent, pgPlaceholder, []string{"tenant_id", "order_id"}, 1); got != `("tenant_id", "order_id") > ($1, $2)` {
		t.Fatalf("unexpected PG composite cursor: %q", got)
	}
	if got := BuildNativePKEqualWhere(quotePGIdent, pgPlaceholder, []string{"tenant_id", "order_id"}, 1); got != `"tenant_id" = $1 AND "order_id" = $2` {
		t.Fatalf("unexpected PG composite eq: %q", got)
	}

	// 3. Search wildcard escaping and dialect clauses.
	pgSQL, pgArgs := BuildSearchWhereClause("postgres", []string{"title", "notes"}, 3, `100%_a\b`)
	if !strings.Contains(pgSQL, `CAST("title" AS TEXT) ILIKE $3`) || !strings.Contains(pgSQL, `CAST("notes" AS TEXT) ILIKE $4`) {
		t.Fatalf("unexpected PG search SQL: %q", pgSQL)
	}
	if len(pgArgs) != 2 || pgArgs[0] != `%100\%\_a\\b%` {
		t.Fatalf("unexpected escaped PG search args: %#v", pgArgs)
	}

	// 4. Typed PK coercion prevents invalid integer lookups from matching 0 (MySQL) or throwing syntax errors (PG).
	colTypes := map[string]LogicalType{"id": LogicalBigInt, "code": LogicalString}
	if args, ok := CoercePKValues([]string{"id"}, []string{"42"}, colTypes); !ok || args[0] != int64(42) {
		t.Fatalf("expected int64(42), got args=%#v ok=%v", args, ok)
	}
	if _, ok := CoercePKValues([]string{"id"}, []string{"not-a-number"}, colTypes); ok {
		t.Fatalf("expected non-numeric value for BIGINT PK to fail coercion cleanly")
	}
	if args, ok := CoercePKValues([]string{"code"}, []string{"00123"}, colTypes); !ok || args[0] != "00123" {
		t.Fatalf("expected leading-zero string PK to stay string, got args=%#v ok=%v", args, ok)
	}
}

func TestSQLite_IndexFriendlyKeysetPaginationAndQueryPlan(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "page_test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// A. Integer PK table: 1..35 (verifies true numeric PK index order 1,2,...,9,10, not lexicographical "1","10","2"!)
	if err := db.ExecDDL(ctx, `CREATE TABLE int_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 35; i++ {
		if err := db.DirectUpsertRow(ctx, "int_items", "id", map[string]any{
			"id": i, "label": fmt.Sprintf("item-%02d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Verify EXPLAIN QUERY PLAN uses the PRIMARY KEY index with ZERO temp B-Tree filesort!
	planRows, err := db.db.QueryContext(ctx, `EXPLAIN QUERY PLAN SELECT * FROM "int_items" WHERE "id" > ? ORDER BY "id" ASC LIMIT ?`, 10, 11)
	if err != nil {
		t.Fatal(err)
	}
	var planDetails []string
	for planRows.Next() {
		var id, parent, notused int
		var detail string
		if err := planRows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		planDetails = append(planDetails, detail)
	}
	_ = planRows.Close()
	joinedPlan := strings.Join(planDetails, " | ")
	if strings.Contains(strings.ToUpper(joinedPlan), "TEMP B-TREE") {
		t.Fatalf("expected index-backed order without temp B-tree filesort, got plan: %s", joinedPlan)
	}

	// Page through all 35 rows with pageSize=10
	var seenIDs []int64
	cursor := ""
	pages := 0
	for {
		res, err := QueryTablePage(ctx, db, TablePageQuery{
			TableName: "int_items",
			PKCol:     "id",
			AfterPK:   cursor,
			Limit:     10,
		})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, r := range res.Rows {
			seenIDs = append(seenIDs, r["id"].(int64))
		}
		if !res.HasMore {
			if res.NextAfterPK != "" {
				t.Fatalf("expected empty NextAfterPK on final page, got %q", res.NextAfterPK)
			}
			break
		}
		if res.NextAfterPK == "" {
			t.Fatalf("expected non-empty NextAfterPK when HasMore=true")
		}
		cursor = res.NextAfterPK
	}
	if pages != 4 || len(seenIDs) != 35 {
		t.Fatalf("expected 4 pages / 35 rows, got pages=%d len=%d", pages, len(seenIDs))
	}
	for i, id := range seenIDs {
		if id != int64(i+1) {
			t.Fatalf("expected strictly numeric PK order at index %d: want %d, got %d", i, i+1, id)
		}
	}

	// B. Composite PK table (tenant_id TEXT, seq INTEGER)
	if err := db.ExecDDL(ctx, `CREATE TABLE comp_items (tenant_id TEXT NOT NULL, seq INTEGER NOT NULL, val TEXT, PRIMARY KEY (tenant_id, seq))`); err != nil {
		t.Fatal(err)
	}
	pairs := [][2]any{
		{"T1", 1}, {"T1", 2}, {"T1", 10}, {"T2", 1}, {"T2", 2}, {"T2", 10},
	}
	for _, p := range pairs {
		if err := db.DirectUpsertRow(ctx, "comp_items", "tenant_id,seq", map[string]any{
			"tenant_id": p[0], "seq": p[1], "val": fmt.Sprintf("%v-%v", p[0], p[1]),
		}); err != nil {
			t.Fatal(err)
		}
	}
	var seenComp []string
	cursor = ""
	for {
		res, err := QueryTablePage(ctx, db, TablePageQuery{
			TableName: "comp_items",
			PKCol:     "tenant_id,seq",
			AfterPK:   cursor,
			Limit:     2,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range res.Rows {
			seenComp = append(seenComp, FormatRowPK(r, []string{"tenant_id", "seq"}))
		}
		if !res.HasMore {
			break
		}
		cursor = res.NextAfterPK
	}
	wantComp := []string{"T1|1", "T1|2", "T1|10", "T2|1", "T2|2", "T2|10"}
	if strings.Join(seenComp, ",") != strings.Join(wantComp, ",") {
		t.Fatalf("composite keyset pagination mismatch: want %v, got %v", wantComp, seenComp)
	}
	compExact, err := QueryTablePage(ctx, db, TablePageQuery{
		TableName: "comp_items",
		PKCol:     "tenant_id,seq",
		PKExact:   "T1|10",
	})
	if err != nil || len(compExact.Rows) != 1 || compExact.Rows[0]["val"] != "T1-10" {
		t.Fatalf("expected composite exact PK lookup to find T1-10, got res=%+v err=%v", compExact, err)
	}
}

func TestSQLite_ExactPKLookupSearchAndCellTruncation(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "search_test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	longBody := strings.Repeat("隧道监控数据", 50) // 300 Chinese runes
	for i := 1; i <= 30; i++ {
		title := fmt.Sprintf("normal-%02d", i)
		body := "short body"
		if i == 27 {
			title = "特殊%_通配符匹配"
			body = longBody
		} else if i == 29 {
			title = "特殊%_第二条"
		}
		if err := db.DirectUpsertRow(ctx, "docs", "id", map[string]any{
			"id": i, "title": title, "body": body,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Exact PK lookup: valid numeric PK & invalid non-numeric PK (must return 0 rows, no SQL error)
	exactRes, err := QueryTablePage(ctx, db, TablePageQuery{TableName: "docs", PKCol: "id", PKExact: "27", MaxCellLen: 0})
	if err != nil || len(exactRes.Rows) != 1 || exactRes.Rows[0]["body"] != longBody || exactRes.TruncatedCols {
		t.Fatalf("expected full untruncated row 27, got res=%+v err=%v", exactRes, err)
	}
	invalidRes, err := QueryTablePage(ctx, db, TablePageQuery{TableName: "docs", PKCol: "id", PKExact: "abc"})
	if err != nil || len(invalidRes.Rows) != 0 {
		t.Fatalf("expected 0 rows and nil error for non-numeric int PK lookup, got res=%+v err=%v", invalidRes, err)
	}

	// 2. Server-side keyword search with escaped LIKE wildcards & keyset pagination
	searchP1, err := QueryTablePage(ctx, db, TablePageQuery{
		TableName:  "docs",
		PKCol:      "id",
		Search:     "特殊%_",
		Limit:      1,
		MaxCellLen: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(searchP1.Rows) != 1 || searchP1.Rows[0]["id"] != int64(27) || !searchP1.HasMore || searchP1.NextAfterPK != "27" {
		t.Fatalf("unexpected search page 1: %+v", searchP1)
	}
	if !searchP1.TruncatedCols {
		t.Fatalf("expected TruncatedCols=true for 300-rune body with MaxCellLen=20")
	}
	preview := searchP1.Rows[0]["body"].(string)
	if !utf8.ValidString(preview) || utf8.RuneCountInString(preview) != 21 || !strings.HasSuffix(preview, "…") {
		t.Fatalf("expected valid 20-rune preview + ellipsis, got len=%d valid=%v val=%q", utf8.RuneCountInString(preview), utf8.ValidString(preview), preview)
	}

	searchP2, err := QueryTablePage(ctx, db, TablePageQuery{
		TableName: "docs",
		PKCol:     "id",
		Search:    "特殊%_",
		AfterPK:   searchP1.NextAfterPK,
		Limit:     1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(searchP2.Rows) != 1 || searchP2.Rows[0]["id"] != int64(29) || searchP2.HasMore {
		t.Fatalf("unexpected search page 2: %+v", searchP2)
	}
}
