package hlc

import (
	"bytes"
	"errors"
	"math"
	"sync"
	"testing"
	"testing/quick"
	"time"
)

func TestTimestampOrder(t *testing.T) {
	a, b, c := Timestamp{1, 0}, Timestamp{1, 1}, Timestamp{2, 0}
	if !a.Less(b) || !b.Less(c) || c.Less(a) || a.Less(a) || !a.LessEq(a) {
		t.Fatal("ordering broken")
	}
	if a.Next() != b || b.Prev() != a {
		t.Fatal("next/prev")
	}
	if got := (Timestamp{1, math.MaxInt32}).Next(); got != (Timestamp{2, 0}) {
		t.Fatalf("next overflow: %v", got)
	}
	if got := (Timestamp{2, 0}).Prev(); got != (Timestamp{1, math.MaxInt32}) {
		t.Fatalf("prev underflow: %v", got)
	}
	if !(Timestamp{}).Prev().IsZero() || MaxTimestamp.Next() != MaxTimestamp {
		t.Fatal("saturation")
	}
	if a.Forward(c) != c || c.Forward(a) != c || c.Backward(a) != a {
		t.Fatal("forward/backward")
	}
}

func TestTimestampNextPrevProperty(t *testing.T) {
	f := func(w int64, l int32) bool {
		if w < 0 {
			w = -(w + 1)
		}
		if l < 0 {
			l = -(l + 1)
		}
		ts := Timestamp{w, l}
		if ts == MaxTimestamp || ts.IsZero() {
			return true
		}
		return ts.Less(ts.Next()) && ts.Next().Prev() == ts && ts.Prev().Less(ts) && ts.Prev().Next() == ts
	}
	if err := quick.Check(f, &quick.Config{MaxCount: 5000}); err != nil {
		t.Fatal(err)
	}
}

func TestTimestampEncodingOrder(t *testing.T) {
	f := func(w1, w2 int64, l1, l2 int32, sameWall bool) bool {
		a, b := Timestamp{w1, l1}, Timestamp{w2, l2}
		if sameWall {
			b.WallTime = a.WallTime
		}
		ea, eb := a.Encode(), b.Encode()
		da, err := Decode(ea)
		if err != nil || da != a {
			return false
		}
		return bytes.Compare(ea, eb) == a.Compare(b)
	}
	if err := quick.Check(f, &quick.Config{MaxCount: 20000}); err != nil {
		t.Fatal(err)
	}
	if _, err := Decode([]byte{1, 2}); err == nil {
		t.Fatal("expected error")
	}
}

func TestClockMonotonic(t *testing.T) {
	m := NewManualClock(100)
	c := NewClock(m.UnixNano, 0)
	a := c.Now()
	b := c.Now()
	if a != (Timestamp{100, 0}) || b != (Timestamp{100, 1}) {
		t.Fatalf("%v %v", a, b)
	}
	m.Set(50) // physical clock jumps back
	if d := c.Now(); !b.Less(d) || d.WallTime != 100 {
		t.Fatalf("not monotonic: %v", d)
	}
	m.Set(200)
	if d := c.Now(); d != (Timestamp{200, 0}) {
		t.Fatalf("%v", d)
	}
}

func TestClockUpdate(t *testing.T) {
	m := NewManualClock(1000)
	c := NewClock(m.UnixNano, 100)
	if err := c.Update(Timestamp{1050, 7}); err != nil {
		t.Fatal(err)
	}
	if n := c.Now(); n != (Timestamp{1050, 8}) {
		t.Fatalf("%v", n)
	}
	// Remote behind: no effect.
	if err := c.Update(Timestamp{10, 0}); err != nil {
		t.Fatal(err)
	}
	if n := c.Now(); n != (Timestamp{1050, 9}) {
		t.Fatalf("%v", n)
	}
	// Remote too far ahead: rejected and not applied.
	err := c.Update(Timestamp{1101, 0})
	var oe *ClockOffsetError
	if !errors.As(err, &oe) || oe.Remote.WallTime != 1101 || oe.MaxOffset != 100 {
		t.Fatalf("expected offset error, got %v", err)
	}
	if n := c.Now(); n.WallTime != 1050 {
		t.Fatalf("rejected update was applied: %v", n)
	}
	if _, err := c.UpdateAndNow(Timestamp{5000, 0}); err == nil {
		t.Fatal("expected error")
	}
	// Exactly at the limit is fine.
	if n, err := c.UpdateAndNow(Timestamp{1100, 0}); err != nil || n != (Timestamp{1100, 1}) {
		t.Fatalf("%v %v", n, err)
	}
	// Disabled check.
	c.SetMaxOffset(0)
	if err := c.Update(Timestamp{1 << 40, 0}); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(Timestamp{}); err != nil {
		t.Fatal(err)
	}
}

func TestClockSkew(t *testing.T) {
	m := NewManualClock(int64(time.Second))
	c := NewClock(m.UnixNano, DefaultMaxOffset)
	a := c.Now()
	c.SetSkew(500 * time.Millisecond)
	if c.Skew() != 500*time.Millisecond {
		t.Fatal("skew")
	}
	b := c.Now()
	if b.WallTime != int64(1500*time.Millisecond) {
		t.Fatalf("%v", b)
	}
	c.SetSkew(-500 * time.Millisecond)
	d := c.Now()
	if !b.Less(d) || !a.Less(b) {
		t.Fatal("monotonicity violated under skew")
	}
	// With the local clock skewed back, a healthy peer's timestamp now
	// looks too far ahead.
	other := NewClock(m.UnixNano, DefaultMaxOffset)
	if err := c.Update(other.Now()); err == nil {
		t.Fatal("expected offset error from skewed clock")
	}
}

func TestClockConcurrent(t *testing.T) {
	c := NewClock(nil, DefaultMaxOffset)
	var wg sync.WaitGroup
	const G, N = 8, 2000
	out := make([][]Timestamp, G)
	for g := 0; g < G; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < N; i++ {
				if i%100 == 0 {
					c.SetSkew(time.Duration(i%7-3) * time.Millisecond)
					_ = c.Update(c.Last().Next())
				}
				out[g] = append(out[g], c.Now())
			}
		}(g)
	}
	wg.Wait()
	seen := map[Timestamp]bool{}
	for _, s := range out {
		for i, ts := range s {
			if seen[ts] {
				t.Fatalf("duplicate timestamp %v", ts)
			}
			seen[ts] = true
			if i > 0 && !s[i-1].Less(ts) {
				t.Fatalf("not monotonic")
			}
		}
	}
}
