package cdc

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
)

func TestMySQLGTIDRowKeysIgnorePhysicalPackaging(t *testing.T) {
	capture := func(file string, shifted uint32, tag string, split bool, retry bool) []model.RawChange {
		t.Helper()
		proc := newBinlogTxProcessor("biz", "meta", mysql.Position{Name: file, Pos: shifted},
			map[string]*rules.SyncRule{"orders": {TableName: "orders", PrimaryKey: "id", Enabled: true}},
			func(string, bool) ([]string, error) {
				if retry {
					return nil, errors.New("catalog temporarily unavailable")
				}
				return []string{"id"}, nil
			})
		proc.gtidKeysAfter = &binlogGTIDKeyBoundary{File: file, Pos: shifted}
		sid := uuid.MustParse("00000000-0000-0000-0000-000000000001")
		gtid := replication.GTIDEvent{SID: sid[:], Tag: mysql.NewTag(tag), GNO: 42}
		if _, _, err := proc.HandleEventErr(makeEvent(replication.GTID_TAGGED_LOG_EVENT, shifted+50, &replication.GtidTaggedLogEvent{GTIDEvent: gtid})); err != nil {
			t.Fatal(err)
		}
		ignored := makeTableMap("biz", "other", nil)
		watched := makeTableMap("biz", "orders", nil)
		members := []*replication.BinlogEvent{
			makeEvent(replication.QUERY_EVENT, shifted+100, &replication.QueryEvent{Query: []byte("BEGIN")}),
			makeEvent(replication.UPDATE_ROWS_EVENTv2, shifted+200, &replication.RowsEvent{Table: ignored, Rows: [][]any{{1}, {2}, {3}, {4}}}),
		}
		if split {
			members = append(members,
				makeEvent(replication.WRITE_ROWS_EVENTv2, shifted+350, &replication.RowsEvent{Table: watched, Rows: [][]any{{11}}}),
				makeEvent(replication.WRITE_ROWS_EVENTv2, shifted+400, &replication.RowsEvent{Table: watched, Rows: [][]any{{12}}}),
			)
		} else {
			members = append(members, makeEvent(replication.WRITE_ROWS_EVENTv2, shifted+400, &replication.RowsEvent{Table: watched, Rows: [][]any{{11}, {12}}}))
		}
		members = append(members,
			makeEvent(replication.UPDATE_ROWS_EVENTv2, shifted+480, &replication.RowsEvent{Table: watched, Rows: [][]any{{12}, {13}}}),
			makeEvent(replication.DELETE_ROWS_EVENTv2, shifted+510, &replication.RowsEvent{Table: watched, Rows: [][]any{{13}}}),
			makeEvent(replication.XID_EVENT, shifted+560, &replication.XIDEvent{}),
		)
		if retry {
			payload := makeEvent(replication.TRANSACTION_PAYLOAD_EVENT, shifted+570, &replication.TransactionPayloadEvent{Events: members})
			if _, _, err := proc.HandleEventErr(payload); err == nil {
				t.Fatal("transient catalog error was ignored")
			}
			retry = false
			changes, _, err := proc.HandleEventErr(payload)
			if err != nil {
				t.Fatal(err)
			}
			return changes
		}
		var changes []model.RawChange
		for _, event := range members {
			committed, _, err := proc.HandleEventErr(event)
			if err != nil {
				t.Fatal(err)
			}
			changes = append(changes, committed...)
		}
		return changes
	}
	keys := func(rows []model.RawChange) []string {
		t.Helper()
		if len(rows) != 4 {
			t.Fatalf("expected four changes, got %+v", rows)
		}
		result := make([]string, 0, len(rows))
		for i, row := range rows {
			if !row.GTIDEventKey || !strings.HasPrefix(row.SourceEventKey, "gtid1:") || !strings.HasSuffix(row.SourceEventKey, ":"+strconv.Itoa(2+i)) {
				t.Fatalf("wrong row ordinal after two ignored updates: %+v", row)
			}
			result = append(result, row.SourceEventKey)
		}
		return result
	}
	source := keys(capture("mysql-bin.000002", 100, "tag", false, false))
	if replacement := keys(capture("other.000090", 300, "tag", true, true)); !slices.Equal(source, replacement) {
		t.Fatalf("row keys changed after repackaging: %v != %v", source, replacement)
	}
	if otherTag := keys(capture("other.000091", 300, "other", false, false)); otherTag[0] == source[0] {
		t.Fatal("different tagged GTIDs generated identical event keys")
	}
}

func TestMySQLGTIDFilePrefixAndCommittedSnapshot(t *testing.T) {
	const a = "00000000-0000-0000-0000-000000000001"
	const b = "00000000-0000-0000-0000-000000000002"
	set := mysql.NewMysqlGTIDSet()
	set.AddGTIDWithTag(uuid.MustParse(a), mysql.NewTag("left"), 3)
	set.AddGTIDWithTag(uuid.MustParse(b), mysql.NewTag("right"), 6)
	format, prefix := gtidPrefixFixture(&set)
	var g mysqlBinlogGTIDs
	g.reset(true, mysql.Position{Name: "mysql-bin.000002", Pos: 4}, nil)
	g.observe(format)
	g.observe(prefix)
	if g.complete == nil || !g.complete.Equal(&set) {
		t.Fatalf("file prefix lost a tagged SID: %v", g.complete)
	}
	// An ignored transaction advances the read set only after its successor.
	gtid := func(n int64) *replication.BinlogEvent {
		sid := uuid.MustParse(b)
		return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.GTID_TAGGED_LOG_EVENT},
			Event: &replication.GtidTaggedLogEvent{GTIDEvent: replication.GTIDEvent{SID: sid[:], GNO: n, Tag: mysql.NewTag("right")}}}
	}
	g.observe(gtid(7))
	if !g.complete.Equal(&set) {
		t.Fatal("an in-flight GTID entered the completed prefix")
	}
	g.observe(gtid(8))
	anchor := &binlogAnchor{Start: 850}
	last := &replication.BinlogEvent{Event: &replication.XIDEvent{}}
	read := g.snapshot(&replication.BinlogEvent{Event: &replication.TransactionPayloadEvent{Events: []*replication.BinlogEvent{last}}}, anchor)
	if expected := a + ":left:3," + b + ":right:6-8"; read == nil || *read != expected {
		t.Fatalf("incorrect commit snapshot: %v", g.complete)
	}
	g.observe(gtid(9))
	g.snapshot(last, anchor)
	if last := a + ":left:3," + b + ":right:6-8"; *read != last {
		t.Fatal("read-ahead mutated a buffered snapshot")
	}
	g.observe(gtid(8))
	if g.complete != nil {
		t.Fatal("a repeated GTID retained a verified prefix")
	}
}

func TestMySQLGTIDUnverifiedPositionsDoNotProduceSnapshots(t *testing.T) {
	var g mysqlBinlogGTIDs
	set := mysql.NewMysqlGTIDSet()
	format, prefix := gtidPrefixFixture(&set)
	g.reset(true, mysql.Position{Name: "mysql-bin.000001", Pos: 700}, nil)
	g.observe(format)
	g.observe(prefix)
	if g.complete != nil {
		t.Fatal("a subscription from inside a file established a file-start prefix")
	}
	g.reset(true, mysql.Position{Name: "mysql-bin.000001", Pos: 4}, nil)
	g.observe(format)
	prefix.Header.LogPos++
	g.observe(prefix)
	if g.complete != nil {
		t.Fatal("a discontinuous file position established a GTID prefix")
	}
	empty := ""
	g.reset(true, mysql.Position{Name: "mysql-bin.000001", Pos: 700}, &empty)
	g.observe(&replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.ANONYMOUS_GTID_EVENT}, Event: &replication.GTIDEvent{}})
	if g.complete != nil {
		t.Fatal("an anonymous transaction retained a verified prefix")
	}
	if _, err := parseCheckpointGTIDs("00000000-0000-0000-0000-000000000001:0"); err == nil {
		t.Fatal("invalid sequence was accepted")
	}
	if _, err := parseCheckpointGTIDs(strings.Repeat("1", maxBinlogGTIDBytes+1)); err == nil {
		t.Fatal("oversized checkpoint GTID metadata was accepted")
	}
}

func gtidPrefixFixture(set *mysql.MysqlGTIDSet) (*replication.BinlogEvent, *replication.BinlogEvent) {
	const formatSize = 122
	format := &replication.BinlogEvent{
		RawData: make([]byte, formatSize),
		Header:  &replication.EventHeader{EventType: replication.FORMAT_DESCRIPTION_EVENT, EventSize: formatSize, LogPos: 4 + formatSize},
		Event:   &replication.FormatDescriptionEvent{ChecksumAlgorithm: replication.BINLOG_CHECKSUM_ALG_CRC32},
	}
	raw := append(make([]byte, replication.EventHeaderSize), set.Encode()...)
	raw = append(raw, make([]byte, 4)...)
	prefix := &replication.BinlogEvent{RawData: raw,
		Header: &replication.EventHeader{EventType: replication.PREVIOUS_GTIDS_EVENT, EventSize: uint32(len(raw)), LogPos: format.Header.LogPos + uint32(len(raw))},
		Event:  &replication.PreviousGTIDsEvent{},
	}
	return format, prefix
}
