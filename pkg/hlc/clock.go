package hlc

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultMaxOffset is the default tolerated clock offset between nodes.
const DefaultMaxOffset = 250 * time.Millisecond

// ClockOffsetError is returned by Clock.Update when a remote timestamp
// is further ahead of the local physical clock than the max offset.
type ClockOffsetError struct {
	Remote    Timestamp
	Physical  int64 // local physical time (with skew) in nanos
	MaxOffset time.Duration
}

func (e *ClockOffsetError) Error() string {
	return fmt.Sprintf("hlc: remote wall time %d is %s ahead of local physical time %d (max offset %s)",
		e.Remote.WallTime, time.Duration(e.Remote.WallTime-e.Physical), e.Physical, e.MaxOffset)
}

// Clock is a hybrid logical clock. Safe for concurrent use.
type Clock struct {
	physical  func() int64 // nanoseconds
	maxOffset atomic.Int64
	skew      atomic.Int64

	mu   sync.Mutex
	last Timestamp
}

// UnixNano is the default physical clock.
func UnixNano() int64 { return time.Now().UnixNano() }

// NewClock creates a clock over the given physical clock (nil =
// UnixNano). maxOffset <= 0 disables the offset check in Update.
func NewClock(physical func() int64, maxOffset time.Duration) *Clock {
	if physical == nil {
		physical = UnixNano
	}
	c := &Clock{physical: physical}
	c.maxOffset.Store(int64(maxOffset))
	return c
}

// MaxOffset returns the configured maximum clock offset.
func (c *Clock) MaxOffset() time.Duration { return time.Duration(c.maxOffset.Load()) }

// SetMaxOffset changes the max offset at runtime.
func (c *Clock) SetMaxOffset(d time.Duration) { c.maxOffset.Store(int64(d)) }

// SetSkew injects an offset added to every physical clock reading
// (fault injection). HLC readings stay monotonic even if the skew
// moves the physical clock backwards.
func (c *Clock) SetSkew(d time.Duration) { c.skew.Store(int64(d)) }

// Skew returns the injected skew.
func (c *Clock) Skew() time.Duration { return time.Duration(c.skew.Load()) }

// PhysicalNow returns the physical clock reading including skew.
func (c *Clock) PhysicalNow() int64 { return c.physical() + c.skew.Load() }

// Now returns a timestamp strictly greater than every timestamp
// previously returned by Now or passed to a successful Update.
func (c *Clock) Now() Timestamp {
	phys := c.PhysicalNow()
	c.mu.Lock()
	defer c.mu.Unlock()
	if phys > c.last.WallTime {
		c.last = Timestamp{WallTime: phys}
	} else if c.last.Logical == math.MaxInt32 {
		c.last = Timestamp{WallTime: c.last.WallTime + 1}
	} else {
		c.last.Logical++
	}
	return c.last
}

// Last returns the latest timestamp handed out or observed, without
// advancing the clock.
func (c *Clock) Last() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}

// Update folds a timestamp received from another node into the clock
// so subsequent Now() calls return larger timestamps. If the remote
// wall time is ahead of the local physical clock by more than the max
// offset, the clock is NOT updated and a *ClockOffsetError is returned.
func (c *Clock) Update(remote Timestamp) error {
	if remote.IsZero() {
		return nil
	}
	if max := c.maxOffset.Load(); max > 0 {
		if phys := c.PhysicalNow(); remote.WallTime-phys > max {
			return &ClockOffsetError{Remote: remote, Physical: phys, MaxOffset: time.Duration(max)}
		}
	}
	c.Forward(remote)
	return nil
}

// Forward is Update without the max-offset check.
func (c *Clock) Forward(remote Timestamp) {
	c.mu.Lock()
	if c.last.Less(remote) {
		c.last = remote
	}
	c.mu.Unlock()
}

// UpdateAndNow is Update followed by Now.
func (c *Clock) UpdateAndNow(remote Timestamp) (Timestamp, error) {
	if err := c.Update(remote); err != nil {
		return Timestamp{}, err
	}
	return c.Now(), nil
}

// ManualClock is a settable physical clock for tests.
type ManualClock struct{ nanos atomic.Int64 }

func NewManualClock(nanos int64) *ManualClock {
	m := &ManualClock{}
	m.nanos.Store(nanos)
	return m
}
func (m *ManualClock) UnixNano() int64         { return m.nanos.Load() }
func (m *ManualClock) Set(nanos int64)         { m.nanos.Store(nanos) }
func (m *ManualClock) Advance(d time.Duration) { m.nanos.Add(int64(d)) }
