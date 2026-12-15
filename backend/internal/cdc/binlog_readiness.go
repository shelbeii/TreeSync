package cdc

import (
	"errors"
	"fmt"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

const (
	BinlogStartingCode             = "BINLOG_STARTING"
	BinlogReconnectingCode         = "BINLOG_RECONNECTING"
	BinlogSourceChangedCode        = "BINLOG_SOURCE_CHANGED"
	BinlogSourceUnverifiedCode     = "BINLOG_SOURCE_UNVERIFIED"
	BinlogHistoryChangedCode       = "BINLOG_HISTORY_CHANGED"
	BinlogWatermarkMismatchCode    = "BINLOG_RECOVERY_WATERMARK_MISMATCH"
	BinlogWatermarkUnavailableCode = "BINLOG_RECOVERY_WATERMARK_UNAVAILABLE"
	BinlogGTIDKeyUnverifiedCode    = "BINLOG_GTID_KEY_UNVERIFIED"
)

type CaptureUnavailableError struct {
	Status model.CaptureStatus
	Cause  error
}

func (e *CaptureUnavailableError) Error() string {
	message := "capture " + e.Status.State
	if e.Status.Code != "" {
		message += " (" + e.Status.Code + ")"
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", message, e.Cause)
	}
	return message
}

func (e *CaptureUnavailableError) Unwrap() error { return e.Cause }

type binlogReadiness struct {
	status model.CaptureStatus
	source string
	err    error
}

// Readiness reads only the last published stream state. It can be queried
// while the capture lock is held during startup or checkpoint persistence.
func (c *MySQLBinlogCapture) Readiness() (model.CaptureStatus, string) {
	if r := c.readiness.Load(); r != nil {
		return r.status, r.source
	}
	return model.CaptureStatus{State: "starting", Code: BinlogStartingCode}, ""
}

// setReadiness is called with the capture lock held.
func (c *MySQLBinlogCapture) setReadiness(ready bool, state, code string, err error) {
	status := model.CaptureStatus{Ready: ready, State: state, Code: code}
	if r := c.readiness.Load(); r != nil && r.status == status && r.source == c.sourceID && err == nil && r.err == nil {
		return
	}
	c.readiness.Store(&binlogReadiness{status: status, source: c.sourceID, err: err})
}

func (c *MySQLBinlogCapture) captureUnavailable() error {
	if r := c.readiness.Load(); r != nil && !r.status.Ready {
		return &CaptureUnavailableError{Status: r.status, Cause: r.err}
	}
	return nil
}

func (c *MySQLBinlogCapture) setBlocked(err error) {
	code := "BINLOG_STREAM_FAILED"
	var mismatch *storage.BinlogSourceMismatch
	switch {
	case errors.As(err, &mismatch):
		code = BinlogSourceChangedCode
	case errors.Is(err, errBinlogHistoryChanged):
		code = BinlogHistoryChangedCode
	case errors.Is(err, errBinlogWatermarkMismatch):
		code = BinlogWatermarkMismatchCode
	case errors.Is(err, errBinlogWatermark):
		code = BinlogWatermarkUnavailableCode
	case errors.Is(err, errBinlogGTIDKey):
		code = BinlogGTIDKeyUnverifiedCode
	case errors.Is(err, errBinlogCheckpoint), errors.Is(err, errPersistBinlogGap):
		code = "BINLOG_CHECKPOINT_UNVERIFIED"
	case errors.Is(err, errBinlogColumnOrder):
		code = "BINLOG_DECODE_BLOCKED"
	}
	c.setReadiness(false, "blocked", code, err)
}
