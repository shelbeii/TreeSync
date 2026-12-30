package hlc

import (
	"fmt"
	"math"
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
	phys := t.PhysicalMS
	if phys < 0 {
		phys = 0
	} else if phys > MaxPhysicalMS {
		phys = MaxPhysicalMS
	}
	logical := t.Logical
	if logical > MaxLogical {
		logical = MaxLogical
	}
	return fmt.Sprintf("%016d:%06d:%s", phys, logical, t.NodeID)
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
	if phys < 0 {
		return Timestamp{}, fmt.Errorf("invalid HLC negative physical component: %d", phys)
	}
	if phys > MaxPhysicalMS {
		return Timestamp{}, fmt.Errorf("invalid HLC physical component %d exceeds max %d", phys, MaxPhysicalMS)
	}
	logical, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return Timestamp{}, fmt.Errorf("invalid HLC logical component: %w", err)
	}
	if logical > uint64(MaxLogical) {
		return Timestamp{}, fmt.Errorf("invalid HLC logical component %d exceeds max %d", logical, MaxLogical)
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
	MaxPhysicalMS     int64  = 9_999_999_999_999_999 // Preserves 16-digit %016d lexicographical ordering & prevents int64 overflow
	MaxLogical        uint32 = 999_999               // Preserves 6-digit %06d lexicographical ordering and prevents uint32 wrap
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
// Pass <= 0 to restore DefaultMaxDriftMS. Positive sub-millisecond durations clamp up to 1ms so the guard stays enabled.
func (c *Clock) SetMaxDrift(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d <= 0 {
		c.maxDriftMS = DefaultMaxDriftMS
		return
	}
	ms := d.Milliseconds()
	if ms <= 0 {
		ms = 1
	}
	c.maxDriftMS = ms
}

func (c *Clock) safeNowMS() int64 {
	pt := c.nowFunc()
	if pt < 0 {
		return 0
	}
	if pt > MaxPhysicalMS {
		return MaxPhysicalMS
	}
	return pt
}

func (c *Clock) bumpLogicalLocked() {
	if c.last.Logical >= MaxLogical {
		if c.last.PhysicalMS < MaxPhysicalMS {
			c.last.PhysicalMS++
			c.last.Logical = 0
		} else {
			c.last.PhysicalMS = MaxPhysicalMS
			c.last.Logical = MaxLogical
		}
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
	if floor.PhysicalMS < 0 {
		floor.PhysicalMS = 0
	} else if floor.PhysicalMS > MaxPhysicalMS {
		floor.PhysicalMS = MaxPhysicalMS
	}
	if floor.Logical > MaxLogical {
		floor.Logical = MaxLogical
	}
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
	remLogical := remote.Logical
	if remPhys < 0 {
		remPhys = 0
		remLogical = 0
	} else if remPhys > MaxPhysicalMS {
		remPhys = MaxPhysicalMS
	}
	if remLogical > MaxLogical {
		remLogical = MaxLogical
	}
	// Anti-poisoning guard: clamp runaway remote clocks (e.g., broken CMOS set to year 2099)
	// so a single misconfigured edge station cannot permanently freeze cluster HLCs.
	if c.maxDriftMS > 0 && remPhys > pt && (remPhys-pt) > c.maxDriftMS {
		if pt > MaxPhysicalMS-c.maxDriftMS {
			remPhys = MaxPhysicalMS
		} else {
			remPhys = pt + c.maxDriftMS
		}
		remLogical = 0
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
		if remLogical > c.last.Logical {
			c.last.Logical = remLogical
		}
		c.bumpLogicalLocked()
	case maxPhys == c.last.PhysicalMS:
		c.bumpLogicalLocked()
	case maxPhys == remPhys:
		c.last.PhysicalMS = maxPhys
		c.last.Logical = remLogical
		c.bumpLogicalLocked()
	default:
		c.last.PhysicalMS = maxPhys
		c.last.Logical = 0
	}
	c.last.NodeID = c.nodeID
	return c.last
}

// NextTimestamp returns the smallest strictly greater Timestamp after base with NodeID set to nodeID,
// rolling over Logical >= MaxLogical into PhysicalMS+1 (clamped to [0, MaxPhysicalMS]) so %016d:%06d ordering is preserved.
func NextTimestamp(base Timestamp, nodeID string) Timestamp {
	phys := base.PhysicalMS
	if phys < 0 {
		phys = 0
	} else if phys > MaxPhysicalMS {
		phys = MaxPhysicalMS
	}
	if base.Logical >= MaxLogical {
		if phys < MaxPhysicalMS {
			return Timestamp{
				PhysicalMS: phys + 1,
				Logical:    0,
				NodeID:     nodeID,
			}
		}
		return Timestamp{
			PhysicalMS: MaxPhysicalMS,
			Logical:    MaxLogical,
			NodeID:     nodeID,
		}
	}
	return Timestamp{
		PhysicalMS: phys,
		Logical:    base.Logical + 1,
		NodeID:     nodeID,
	}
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
	var diffMS int64
	if remote.PhysicalMS < 0 && nowMS > math.MaxInt64+remote.PhysicalMS {
		diffMS = math.MinInt64
	} else {
		diffMS = remote.PhysicalMS - nowMS
	}
	const maxDurationMS = math.MaxInt64 / int64(time.Millisecond)
	var drift time.Duration
	switch {
	case diffMS >= maxDurationMS:
		drift = time.Duration(math.MaxInt64)
	case diffMS <= -maxDurationMS:
		drift = time.Duration(math.MinInt64)
	default:
		drift = time.Duration(diffMS) * time.Millisecond
	}
	maxDrift := time.Duration(c.maxDriftMS) * time.Millisecond
	exceeds := remote.PhysicalMS > nowMS && (remote.PhysicalMS-nowMS) > c.maxDriftMS
	return exceeds, drift, maxDrift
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
