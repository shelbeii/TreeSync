package cdc

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/google/uuid"
)

// Bound retained GTID metadata per queued transaction. File-position capture
// remains available when a fragmented set or file header exceeds this limit.
const maxBinlogGTIDBytes = 8 << 10

// mysqlBinlogGTIDs follows the physical stream. Its mutable read position is
// independent of the immutable snapshots attached to queued transactions.
type mysqlBinlogGTIDs struct {
	enabled   bool
	fileStart bool
	prefixEnd uint32
	checksum  replication.BinlogChecksum
	complete  *mysql.MysqlGTIDSet
	pending   mysqlBinlogGTID
}

type mysqlBinlogGTID struct {
	sid uuid.UUID
	tag mysql.Tag
	seq int64
}

var errBinlogGTIDKey = errors.New("MySQL GTID event identity cannot be verified")

type binlogGTIDKeyBoundary struct {
	File string `json:"file"`
	Pos  uint32 `json:"pos"`
}

func (b *binlogGTIDKeyBoundary) validate(live mysql.Position) error {
	if b.Pos < 4 || !b.sameSeries(live.Name) {
		return fmt.Errorf("%w: invalid event-key boundary %s:%d", errBinlogGTIDKey, b.File, b.Pos)
	}
	if (mysql.Position{Name: b.File, Pos: b.Pos}).Compare(live) > 0 {
		return fmt.Errorf("%w: event-key boundary %s:%d is ahead of the source", errBinlogGTIDKey, b.File, b.Pos)
	}
	return nil
}

func (b *binlogGTIDKeyBoundary) sameSeries(file string) bool {
	seriesEnd := strings.LastIndexByte(b.File, '.')
	fileSeriesEnd := strings.LastIndexByte(file, '.')
	if seriesEnd <= 0 || fileSeriesEnd <= 0 || b.File[:seriesEnd] != file[:fileSeriesEnd] {
		return false
	}
	boundarySeq, boundaryErr := strconv.Atoi(b.File[seriesEnd+1:])
	fileSeq, fileErr := strconv.Atoi(file[fileSeriesEnd+1:])
	return boundaryErr == nil && fileErr == nil && boundarySeq > 0 && fileSeq > 0
}

func (b *binlogGTIDKeyBoundary) before(pos mysql.Position) bool {
	return b != nil && pos.Compare(mysql.Position{Name: b.File, Pos: b.Pos}) > 0
}

func readMySQLBinlogGTID(event *replication.GTIDEvent) mysqlBinlogGTID {
	sid, err := uuid.FromBytes(event.SID)
	if err != nil || sid == uuid.Nil || event.GNO <= 0 || event.GNO == math.MaxInt64 {
		return mysqlBinlogGTID{}
	}
	return mysqlBinlogGTID{sid: sid, tag: event.Tag, seq: event.GNO}
}

func (p *binlogTxProcessor) beginGTIDKey(ev *replication.BinlogEvent, event *replication.GTIDEvent) {
	p.txGTIDKey = ""
	if ev.Header.EventType == replication.ANONYMOUS_GTID_EVENT || ev.Header.LogPos == 0 ||
		!p.gtidKeysAfter.before(mysql.Position{Name: p.currentFile, Pos: ev.Header.LogPos}) {
		return
	}
	if gtid := readMySQLBinlogGTID(event); gtid.seq > 0 {
		digest := sha256.Sum256(fmt.Appendf(nil, "%s:%q:%d", gtid.sid, gtid.tag.String(), gtid.seq))
		p.txGTIDKey = fmt.Sprintf("gtid1:%x:", digest)
	}
}

func parseCheckpointGTIDs(raw string) (*mysql.MysqlGTIDSet, error) {
	if len(raw) > maxBinlogGTIDBytes {
		return nil, fmt.Errorf("%w: MySQL GTID set is too large", errBinlogCheckpoint)
	}
	parsed, err := mysql.ParseMysqlGTIDSet(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid MySQL GTID set: %w", errBinlogCheckpoint, err)
	}
	set := parsed.(*mysql.MysqlGTIDSet)
	if !validBinlogGTIDs(set) || set.String() != raw {
		return nil, fmt.Errorf("%w: invalid MySQL GTID intervals", errBinlogCheckpoint)
	}
	return set, nil
}

func validBinlogGTIDs(set *mysql.MysqlGTIDSet) bool {
	for sid, tags := range *set {
		if sid == uuid.Nil || len(tags) == 0 {
			return false
		}
		for _, intervals := range tags {
			if len(intervals) == 0 {
				return false
			}
			for _, interval := range intervals {
				if interval.Start <= 0 || interval.Stop <= interval.Start {
					return false
				}
			}
		}
	}
	return true
}

func (g *mysqlBinlogGTIDs) reset(enabled bool, pos mysql.Position, saved *string) {
	*g = mysqlBinlogGTIDs{enabled: enabled, fileStart: pos.Pos == 4}
	if enabled && saved != nil {
		// These strings were either validated at startup or emitted by snapshot.
		g.complete, _ = parseCheckpointGTIDs(*saved)
	}
}

func (g *mysqlBinlogGTIDs) forget() {
	g.complete, g.pending = nil, mysqlBinlogGTID{}
}

func (g *mysqlBinlogGTIDs) finish() {
	if g.complete != nil && g.pending.seq > 0 {
		g.complete.AddGTIDWithTag(g.pending.sid, g.pending.tag, g.pending.seq)
	}
	g.pending = mysqlBinlogGTID{}
}

func (g *mysqlBinlogGTIDs) observe(event *replication.BinlogEvent) {
	if !g.enabled || event == nil || event.Header == nil {
		return
	}
	switch event.Header.EventType {
	case replication.HEARTBEAT_EVENT, replication.HEARTBEAT_LOG_EVENT_V2:
		return
	case replication.ANONYMOUS_GTID_EVENT:
		g.fileStart = false
		g.forget()
		return
	}
	switch body := event.Event.(type) {
	case *replication.RotateEvent:
		// A following file starts after the preceding serialized transaction group.
		g.finish()
		g.fileStart, g.prefixEnd = body.Position == 4, 0
	case *replication.FormatDescriptionEvent:
		start, end, valid := binlogEventRange(event)
		if g.fileStart && valid && start == 4 {
			g.prefixEnd, g.checksum = end, body.ChecksumAlgorithm
		}
	case *replication.PreviousGTIDsEvent:
		if g.fileStart {
			g.seedFilePrefix(event)
		}
		g.fileStart = false
	case *replication.GTIDEvent:
		g.fileStart = false
		g.begin(body)
	case *replication.GtidTaggedLogEvent:
		g.fileStart = false
		g.begin(&body.GTIDEvent)
	default:
		g.fileStart = false
	}
}

func (g *mysqlBinlogGTIDs) seedFilePrefix(event *replication.BinlogEvent) {
	start, _, valid := binlogEventRange(event)
	if !valid || g.prefixEnd == 0 || start != g.prefixEnd {
		g.forget()
		return
	}
	// Decode by SID from the original payload. The text rendering of an
	// event can group tagged intervals across distinct SIDs in older readers.
	body := event.RawData[replication.EventHeaderSize:]
	if g.checksum == replication.BINLOG_CHECKSUM_ALG_CRC32 {
		if len(body) < 4 {
			g.forget()
			return
		}
		body = body[:len(body)-4]
	}
	if len(body) > maxBinlogGTIDBytes {
		g.forget()
		return
	}
	set, err := mysql.DecodeMysqlGTIDSet(body)
	if err != nil || !validBinlogGTIDs(set) || g.complete != nil && !set.Contain(g.complete) {
		g.forget()
		return
	}
	g.complete = set
}

func (g *mysqlBinlogGTIDs) begin(event *replication.GTIDEvent) {
	// Seeing the next GTID closes even an ignored transaction or standalone DDL.
	g.finish()
	if g.complete == nil {
		return
	}
	next := readMySQLBinlogGTID(event)
	if next.seq == 0 {
		g.forget()
		return
	}
	if (*g.complete)[next.sid][next.tag].Contain(mysql.IntervalSlice{{Start: next.seq, Stop: next.seq + 1}}) {
		g.forget()
		return
	}
	g.pending = next
}

func (g *mysqlBinlogGTIDs) snapshot(event *replication.BinlogEvent, anchor *binlogAnchor) *string {
	if g.complete == nil || g.pending.seq == 0 || anchor == nil || !mysqlBinlogCommit(event) {
		g.forget()
		return nil
	}
	g.finish()
	snapshot := g.complete.String()
	if len(snapshot) > maxBinlogGTIDBytes {
		g.forget()
		return nil
	}
	return &snapshot
}

func mysqlBinlogCommit(event *replication.BinlogEvent) bool {
	if event == nil {
		return false
	}
	switch body := event.Event.(type) {
	case *replication.XIDEvent:
		return true
	case *replication.QueryEvent:
		return strings.EqualFold(strings.TrimSpace(string(body.Query)), "COMMIT")
	case *replication.TransactionPayloadEvent:
		return len(body.Events) > 0 && mysqlBinlogCommit(body.Events[len(body.Events)-1])
	default:
		return false
	}
}
