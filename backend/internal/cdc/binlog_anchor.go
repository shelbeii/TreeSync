package cdc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

var errBinlogHistoryChanged = errors.New("binlog transaction at saved position has changed")

// binlogAnchor identifies the original bytes of a transaction ending at the
// checkpoint. A reset can reuse all three of server UUID, filename and offset.
type binlogAnchor struct {
	Start  uint32 `json:"start"`
	SHA256 string `json:"sha256"`
}

func (a *binlogAnchor) validate(pos uint32) error {
	if a == nil {
		return nil
	}
	sum, err := hex.DecodeString(a.SHA256)
	if a.Start < 4 || a.Start >= pos || err != nil || len(sum) != sha256.Size {
		return fmt.Errorf("%w: malformed transaction anchor at %d", errBinlogCheckpoint, pos)
	}
	return nil
}

type binlogAnchorBuilder struct {
	start, end uint32
	sum        hash.Hash
}

func (b *binlogAnchorBuilder) reset() {
	b.start, b.end = 0, 0
	if b.sum != nil {
		b.sum.Reset()
	}
}

func binlogEventRange(event *replication.BinlogEvent) (uint32, uint32, bool) {
	if event == nil || event.Header == nil {
		return 0, 0, false
	}
	end, size := event.Header.LogPos, event.Header.EventSize
	if size < replication.EventHeaderSize || end < 4 || size > end-4 || uint64(size) != uint64(len(event.RawData)) {
		return 0, end, false
	}
	return end - size, end, true
}

// wireBinlogEndPos retains the original header position when go-mysql fills
// in a zero LogPos on a MariaDB event. Existing event keys use that header.
func wireBinlogEndPos(event *replication.BinlogEvent) uint32 {
	if len(event.RawData) >= replication.EventHeaderSize {
		return binary.LittleEndian.Uint32(event.RawData[13:17])
	}
	return event.Header.LogPos
}

func (b *binlogAnchorBuilder) observe(event *replication.BinlogEvent, wasInTx, inTx bool) {
	if event == nil || event.Header == nil {
		return
	}
	// Keep replication bootstrap packets and heartbeats out of the on-disk byte span.
	switch event.Header.EventType {
	case replication.HEARTBEAT_EVENT, replication.HEARTBEAT_LOG_EVENT_V2:
		return
	}
	_, rows := event.Event.(*replication.RowsEvent)
	if !wasInTx && !rows {
		b.reset()
		_, tableMap := event.Event.(*replication.TableMapEvent)
		_, payload := event.Event.(*replication.TransactionPayloadEvent)
		if !inTx && !tableMap && !payload {
			return
		}
	}
	start, end, valid := binlogEventRange(event)
	if !valid || (b.start != 0 && start != b.end) {
		b.reset()
		return
	}
	if b.start == 0 {
		// Begin with a decodable event, never at a row or commit in the middle
		// of a transaction whose prefix was unavailable.
		if wasInTx || rows {
			return
		}
		b.start = start
		if b.sum == nil {
			b.sum = sha256.New()
		}
	}
	_, _ = b.sum.Write(event.RawData)
	b.end = end
}

func (b *binlogAnchorBuilder) anchor(pos mysql.Position) *binlogAnchor {
	if b.start == 0 || b.end != pos.Pos {
		return nil
	}
	return &binlogAnchor{Start: b.start, SHA256: hex.EncodeToString(b.sum.Sum(nil))}
}

// verifyBinlogAnchor drains the acknowledged transaction on the same socket
// that will continue at pos. These events are never sent to the CDC processor.
func verifyBinlogAnchor(ctx context.Context, stream *replication.BinlogStreamer, pos mysql.Position, anchor *binlogAnchor) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	sum := sha256.New()
	next := anchor.Start
	for {
		event, err := stream.GetEvent(ctx)
		if err != nil {
			return fmt.Errorf("read transaction anchor at %s: %w", pos, err)
		}
		if rotate, ok := event.Event.(*replication.RotateEvent); ok {
			if string(rotate.NextLogName) != pos.Name || next != anchor.Start {
				return fmt.Errorf("%w: rotated before the end of %s", errBinlogHistoryChanged, pos)
			}
			continue
		}
		switch event.Header.EventType {
		case replication.HEARTBEAT_EVENT, replication.HEARTBEAT_LOG_EVENT_V2:
			return fmt.Errorf("%w: stream reached the end before %s", errBinlogHistoryChanged, pos)
		case replication.FORMAT_DESCRIPTION_EVENT, replication.MARIADB_GTID_LIST_EVENT:
			// The server can prepend format and GTID state packets after the
			// fake rotate. Positions synthesized for them are not on-disk ranges.
			if next == anchor.Start && wireBinlogEndPos(event) <= next {
				continue
			}
		}
		start, end, valid := binlogEventRange(event)
		if !valid || next != start || end > pos.Pos {
			return fmt.Errorf("%w: unexpected event range %d–%d before %s (expected start %d)", errBinlogHistoryChanged, start, end, pos, next)
		}
		_, _ = sum.Write(event.RawData)
		next = end
		if end == pos.Pos {
			if hex.EncodeToString(sum.Sum(nil)) != anchor.SHA256 {
				return fmt.Errorf("%w: transaction contents differ at %s", errBinlogHistoryChanged, pos)
			}
			return nil
		}
	}
}
