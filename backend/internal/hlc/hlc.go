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

// Clock is a thread-safe Hybrid Logical Clock bound to a single node.
type Clock struct {
	mu      sync.Mutex
	nodeID  string
	last    Timestamp
	nowFunc func() int64
}

// NewClock constructs an HLC for nodeID.
func NewClock(nodeID string) *Clock {
	return &Clock{
		nodeID: nodeID,
		last:   Timestamp{NodeID: nodeID},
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

// Now generates a monotonically increasing HLC timestamp for a local event.
func (c *Clock) Now() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.nowFunc()
	if pt > c.last.PhysicalMS {
		c.last.PhysicalMS = pt
		c.last.Logical = 0
	} else {
		c.last.Logical++
	}
	c.last.NodeID = c.nodeID
	return c.last
}

// Update advances the local HLC upon receiving a remote event timestamp,
// preserving causal happens-before ordering even across skewed clocks.
func (c *Clock) Update(remote Timestamp) Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.nowFunc()
	maxPhys := pt
	if c.last.PhysicalMS > maxPhys {
		maxPhys = c.last.PhysicalMS
	}
	if remote.PhysicalMS > maxPhys {
		maxPhys = remote.PhysicalMS
	}

	switch {
	case maxPhys == c.last.PhysicalMS && maxPhys == remote.PhysicalMS:
		if remote.Logical > c.last.Logical {
			c.last.Logical = remote.Logical + 1
		} else {
			c.last.Logical++
		}
	case maxPhys == c.last.PhysicalMS:
		c.last.Logical++
	case maxPhys == remote.PhysicalMS:
		c.last.PhysicalMS = maxPhys
		c.last.Logical = remote.Logical + 1
	default:
		c.last.PhysicalMS = maxPhys
		c.last.Logical = 0
	}
	c.last.NodeID = c.nodeID
	return c.last
}

// Current returns the most recent HLC timestamp without advancing it.
func (c *Clock) Current() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}
