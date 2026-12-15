package hlc

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Timestamp represents a Hybrid Logical Clock timestamp with a deterministic NodeID tie-breaker.
type Timestamp struct {
	PhysicalMS int64  `json:"physical_ms"`
	Logical    uint32 `json:"logical"`
	NodeID     string `json:"node_id"`
}

// IsZero reports whether the timestamp is unset.
func (t Timestamp) IsZero() bool {
	return t.PhysicalMS == 0 && t.Logical == 0 && t.NodeID == ""
}

// String returns a canonical lexicographically-sortable string representation:
// 16-digit zero-padded PhysicalMS : 6-digit zero-padded Logical : NodeID
func (t Timestamp) String() string {
	if t.IsZero() {
		return ""
	}
	return fmt.Sprintf("%016d:%06d:%s", t.PhysicalMS, t.Logical, t.NodeID)
}

// Parse parses a canonical HLC string back into a Timestamp.
func Parse(s string) (Timestamp, error) {
	if strings.TrimSpace(s) == "" {
		return Timestamp{}, nil
	}
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 {
		return Timestamp{}, fmt.Errorf("invalid HLC format: %q", s)
	}
	phys, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return Timestamp{}, fmt.Errorf("invalid HLC physical component: %w", err)
	}
	logical, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return Timestamp{}, fmt.Errorf("invalid HLC logical component: %w", err)
	}
	return Timestamp{
		PhysicalMS: phys,
		Logical:    uint32(logical),
		NodeID:     parts[2],
	}, nil
}

// Compare compares two HLC timestamps in strict total order.
// Returns -1 if a < b, 0 if a == b, +1 if a > b.
func Compare(a, b Timestamp) int {
	if a.PhysicalMS < b.PhysicalMS {
		return -1
	}
	if a.PhysicalMS > b.PhysicalMS {
		return 1
	}
	if a.Logical < b.Logical {
		return -1
	}
	if a.Logical > b.Logical {
		return 1
	}
	if a.NodeID < b.NodeID {
		return -1
	}
	if a.NodeID > b.NodeID {
		return 1
	}
	return 0
}

// DefaultMaxDriftMS caps how far ahead a remote peer's physical clock may pull the local HLC.
// Set to 24h to remain compatible with offline intranet field stations lacking NTP while strictly
// preventing catastrophic RTC/CMOS jumps (e.g., year 2099) from poisoning the entire cluster.
const (
	DefaultMaxDriftMS int64  = 24 * 60 * 60 * 1000
	MaxLogical        uint32 = 999_999 // Preserves 6-digit %06d lexicographical ordering and prevents uint32 wrap
)

// Clock is a thread-safe Hybrid Logical Clock bound to a single node.
type Clock struct {
	mu         sync.Mutex
	nodeID     string
	last       Timestamp
	nowFunc    func() int64
	maxDriftMS int64
}

// NewClock constructs an HLC for nodeID.
func NewClock(nodeID string) *Clock {
	return &Clock{
		nodeID:     nodeID,
		last:       Timestamp{NodeID: nodeID},
		maxDriftMS: DefaultMaxDriftMS,
		nowFunc: func() int64 {
			return time.Now().UnixMilli()
		},
	}
}

// NewClockWithTimeFunc constructs an HLC with an injectable wall-clock (useful for clock-skew testing).
func NewClockWithTimeFunc(nodeID string, nowFunc func() int64) *Clock {
	c := NewClock(nodeID)
	if nowFunc != nil {
		c.nowFunc = nowFunc
	}
	return c
}

// SetMaxDrift configures the maximum allowed future physical clock offset accepted from remote events.
// Pass <= 0 to restore DefaultMaxDriftMS.
func (c *Clock) SetMaxDrift(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d <= 0 {
		c.maxDriftMS = DefaultMaxDriftMS
		return
	}
	c.maxDriftMS = d.Milliseconds()
}

func (c *Clock) safeNowMS() int64 {
	pt := c.nowFunc()
	if pt < 0 {
		return 0
	}
	return pt
}

func (c *Clock) bumpLogicalLocked() {
	if c.last.Logical >= MaxLogical {
		c.last.PhysicalMS++
		c.last.Logical = 0
		return
	}
	c.last.Logical++
}

// Restore accepts a trusted committed timestamp from this node's storage.
// A wall-clock correction must not lower a previously committed version.
func (c *Clock) Restore(floor Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.restoreLocked(floor)
}

func (c *Clock) restoreLocked(floor Timestamp) {
	floor.NodeID = c.nodeID
	if Compare(floor, c.last) > 0 {
		c.last = floor
	}
}

// Now generates a monotonically increasing HLC timestamp for a local event.
func (c *Clock) Now() Timestamp {
	return c.NowAfter(Timestamp{})
}

// NowAfter issues a timestamp above a committed row version as well as the node clock.
func (c *Clock) NowAfter(floor Timestamp) Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.restoreLocked(floor)

	pt := c.safeNowMS()
	if pt > c.last.PhysicalMS {
		c.last.PhysicalMS = pt
		c.last.Logical = 0
	} else {
		c.bumpLogicalLocked()
	}
	c.last.NodeID = c.nodeID
	return c.last
}

// Update advances the local HLC upon receiving a remote event timestamp,
// preserving causal happens-before ordering even across skewed clocks while
// clamping runaway future timestamps beyond maxDriftMS to prevent cluster-wide clock poisoning.
func (c *Clock) Update(remote Timestamp) Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.safeNowMS()
	remPhys := remote.PhysicalMS
	if remPhys < 0 {
		remPhys = 0
	}
	// Anti-poisoning guard: clamp runaway remote clocks (e.g., broken CMOS set to year 2099)
	// so a single misconfigured edge station cannot permanently freeze cluster HLCs.
	if c.maxDriftMS > 0 && remPhys > pt+c.maxDriftMS {
		remPhys = pt + c.maxDriftMS
		remote.Logical = 0
	}

	maxPhys := pt
	if c.last.PhysicalMS > maxPhys {
		maxPhys = c.last.PhysicalMS
	}
	if remPhys > maxPhys {
		maxPhys = remPhys
	}

	switch {
	case maxPhys == c.last.PhysicalMS && maxPhys == remPhys:
		if remote.Logical > c.last.Logical {
			c.last.Logical = remote.Logical
		}
		c.bumpLogicalLocked()
	case maxPhys == c.last.PhysicalMS:
		c.bumpLogicalLocked()
	case maxPhys == remPhys:
		c.last.PhysicalMS = maxPhys
		c.last.Logical = remote.Logical
		c.bumpLogicalLocked()
	default:
		c.last.PhysicalMS = maxPhys
		c.last.Logical = 0
	}
	c.last.NodeID = c.nodeID
	return c.last
}

// CheckFutureDrift atomically inspects whether remote's physical timestamp exceeds
// local physical time + maxDriftMS, returning (exceeds, signedDrift, maxDrift).
func (c *Clock) CheckFutureDrift(remote Timestamp) (bool, time.Duration, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxDriftMS <= 0 || remote.IsZero() {
		return false, 0, time.Duration(c.maxDriftMS) * time.Millisecond
	}
	nowMS := c.safeNowMS()
	drift := time.Duration(remote.PhysicalMS-nowMS) * time.Millisecond
	maxDrift := time.Duration(c.maxDriftMS) * time.Millisecond
	return remote.PhysicalMS > nowMS+c.maxDriftMS, drift, maxDrift
}

// ExceedsMaxDrift reports whether remote's physical timestamp exceeds local physical time + maxDriftMS.
// Receivers use this to reject runaway future-clock events (e.g. broken CMOS year 2099) into DLQ
// before persisting unclamped future timestamps into _sync_row_meta or relaying them across the tree.
func (c *Clock) ExceedsMaxDrift(remote Timestamp) bool {
	exceeds, _, _ := c.CheckFutureDrift(remote)
	return exceeds
}

// Current returns the most recent HLC timestamp without advancing it.
func (c *Clock) Current() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}
