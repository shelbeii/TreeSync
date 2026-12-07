package transport

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
)

// OversizedEventError reports that a SINGLE SyncEvent (together with its HTTP protocol envelope)
// exceeds the configured maximum uncompressed HTTP payload size, blocking further cursor progress
// until either the payload limit is raised or the blocking record is handled.
type OversizedEventError struct {
	NodeID     string    `json:"node_id"`
	PeerID     string    `json:"peer_id,omitempty"`
	Direction  string    `json:"direction,omitempty"` // "push" | "pull" | "pull_serve"
	SeqID      int64     `json:"seq_id"`
	EventID    string    `json:"event_id"`
	TableName  string    `json:"table_name"`
	PKValue    string    `json:"pk_value"`
	EventBytes int64     `json:"event_bytes"`
	MaxBytes   int64     `json:"max_bytes"`
	DetectedAt time.Time `json:"detected_at,omitempty"`
}

func (e *OversizedEventError) Error() string {
	limit := "peer HTTP limit unknown"
	if e.MaxBytes > 0 {
		limit = fmt.Sprintf("max=%d bytes", e.MaxBytes)
	}
	return fmt.Sprintf(
		"oversized sync event blocked (%s node=%s peer=%s table=%s pk=%s seq=%d event_id=%s size=%d bytes, %s)",
		e.Direction, e.NodeID, e.PeerID, e.TableName, e.PKValue, e.SeqID, e.EventID, e.EventBytes, limit,
	)
}

var reMaxBytesHint = regexp.MustCompile(`(?i)payload exceeds max allowed size\s*\((\d+)\s+bytes\)`)

// IsOversizedEventError extracts a structured OversizedEventError from err if present.
func IsOversizedEventError(err error) (*OversizedEventError, bool) {
	if err == nil {
		return nil, false
	}
	var ov *OversizedEventError
	if errors.As(err, &ov) && ov != nil {
		return ov, true
	}
	var httpErr *PeerHTTPError
	if errors.As(err, &httpErr) && httpErr != nil && httpErr.OversizedEvent != nil {
		return httpErr.OversizedEvent, true
	}
	return nil, false
}

// IsPayloadTooLargeError reports whether err indicates an HTTP request or response exceeded max allowed body size.
func IsPayloadTooLargeError(err error) bool {
	if err == nil {
		return false
	}
	var ptl *PayloadTooLargeError
	if errors.As(err, &ptl) {
		return true
	}
	if _, ok := IsOversizedEventError(err); ok {
		return true
	}
	var httpErr *PeerHTTPError
	if errors.As(err, &httpErr) {
		if httpErr.StatusCode == http.StatusRequestEntityTooLarge {
			return true
		}
		if strings.Contains(strings.ToLower(httpErr.Body), "payload exceeds max allowed size") {
			return true
		}
	}
	return strings.Contains(strings.ToLower(err.Error()), "payload exceeds max allowed size")
}

// ExtractMaxBodyHint extracts the peer's advertised max HTTP body byte limit from err when available.
func ExtractMaxBodyHint(err error) int64 {
	if err == nil {
		return 0
	}
	var ptl *PayloadTooLargeError
	if errors.As(err, &ptl) && ptl.MaxBytes > 0 {
		return ptl.MaxBytes
	}
	if ov, ok := IsOversizedEventError(err); ok && ov.MaxBytes > 0 {
		return ov.MaxBytes
	}
	var httpErr *PeerHTTPError
	if errors.As(err, &httpErr) {
		if httpErr.MaxBodyBytesHint > 0 {
			return httpErr.MaxBodyBytesHint
		}
		if m := reMaxBytesHint.FindStringSubmatch(httpErr.Body); len(m) == 2 {
			if n, pErr := strconv.ParseInt(m[1], 10, 64); pErr == nil && n > 0 {
				return n
			}
		}
	}
	if m := reMaxBytesHint.FindStringSubmatch(err.Error()); len(m) == 2 {
		if n, pErr := strconv.ParseInt(m[1], 10, 64); pErr == nil && n > 0 {
			return n
		}
	}
	return 0
}

// MeasurePushRequestBytes returns the exact uncompressed JSON byte length of PushRequest{fromNodeID, events}.
func MeasurePushRequestBytes(fromNodeID string, events []model.SyncEvent) (int64, error) {
	b, err := json.Marshal(model.PushRequest{
		FromNodeID: fromNodeID,
		Events:     events,
	})
	if err != nil {
		return 0, err
	}
	return int64(len(b)), nil
}

// PackPushRequestPrefix returns the longest contiguous prefix of events (bounded by maxCount and maxBytes)
// whose uncompressed JSON PushRequest serialization (including protocol envelope) fits within maxBytes.
// If the very first event alone exceeds maxBytes, returns (nil, 0, OversizedEventError, nil).
func PackPushRequestPrefix(fromNodeID string, events []model.SyncEvent, maxCount int, maxBytes int64) ([]model.SyncEvent, int64, *OversizedEventError, error) {
	if len(events) == 0 {
		return nil, 0, nil, nil
	}
	if maxCount <= 0 || maxCount > len(events) {
		maxCount = len(events)
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}

	envBytes, err := json.Marshal(model.PushRequest{
		FromNodeID: fromNodeID,
		Events:     []model.SyncEvent{},
	})
	if err != nil {
		return nil, 0, nil, err
	}
	curBytes := int64(len(envBytes))

	count := 0
	for i := 0; i < maxCount; i++ {
		eb, err := json.Marshal(events[i])
		if err != nil {
			return nil, 0, nil, err
		}
		add := int64(len(eb))
		if count > 0 {
			add++ // JSON array comma separator
		}
		if curBytes+add > maxBytes {
			if count == 0 {
				evt := events[i]
				return nil, curBytes + add, &OversizedEventError{
					SeqID:      evt.SeqID,
					EventID:    evt.EventID,
					TableName:  evt.TableName,
					PKValue:    evt.PKValue,
					EventBytes: curBytes + add,
					MaxBytes:   maxBytes,
					DetectedAt: time.Now(),
				}, nil
			}
			break
		}
		curBytes += add
		count++
	}
	return events[:count], curBytes, nil, nil
}

// PackPullResponseByBytes truncates resp.Events to the longest contiguous prefix whose uncompressed JSON
// PullResponse serialization (including envelope fields, HasMore=true, and UnreachablePeers) fits within maxBytes.
// When truncated, LastSeqID is rolled back to the last included event's SeqID and HasMore is set to true so the
// puller resumes seamlessly from that contiguous position.
// If the very first event alone exceeds maxBytes, returns (nil, OversizedEventError, nil).
func PackPullResponseByBytes(resp *model.PullResponse, maxBytes int64) (*model.PullResponse, *OversizedEventError, error) {
	if resp == nil || len(resp.Events) == 0 {
		return resp, nil, nil
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}

	// Measure worst-case envelope size (with HasMore=true and widest possible LastSeqID).
	worstSeq := resp.LastSeqID
	if resp.MaxOutboxSeq > worstSeq {
		worstSeq = resp.MaxOutboxSeq
	}
	envProbe := *resp
	envProbe.Events = []model.SyncEvent{}
	envProbe.HasMore = true
	envProbe.LastSeqID = worstSeq
	envBytes, err := json.Marshal(&envProbe)
	if err != nil {
		return nil, nil, err
	}
	curBytes := int64(len(envBytes))

	count := 0
	for i := range resp.Events {
		eb, err := json.Marshal(resp.Events[i])
		if err != nil {
			return nil, nil, err
		}
		add := int64(len(eb))
		if count > 0 {
			add++ // JSON comma
		}
		if curBytes+add > maxBytes {
			if count == 0 {
				evt := resp.Events[i]
				return nil, &OversizedEventError{
					NodeID:     resp.FromNodeID,
					Direction:  "pull",
					SeqID:      evt.SeqID,
					EventID:    evt.EventID,
					TableName:  evt.TableName,
					PKValue:    evt.PKValue,
					EventBytes: curBytes + add,
					MaxBytes:   maxBytes,
					DetectedAt: time.Now(),
				}, nil
			}
			break
		}
		curBytes += add
		count++
	}

	if count == len(resp.Events) {
		return resp, nil, nil
	}

	out := *resp
	out.Events = resp.Events[:count]
	out.LastSeqID = resp.Events[count-1].SeqID
	out.HasMore = true
	return &out, nil, nil
}
