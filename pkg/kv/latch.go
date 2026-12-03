package kv

import (
	"bytes"
	"context"
	"sync"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/mvcc"
)

// latchSpan is a key span in latch space. Data keys are prefixed with
// 'd', txn records are latched by id under 't'.
type latchSpan struct {
	lo, hi []byte // hi nil = point
	write  bool
}

func dataLatch(key, end []byte, write bool) latchSpan {
	s := latchSpan{lo: append([]byte{'d'}, key...), write: write}
	if len(end) > 0 {
		s.hi = append([]byte{'d'}, end...)
	}
	return s
}

func txnLatch(id mvcc.TxnID) latchSpan {
	return latchSpan{lo: append([]byte{'t'}, id[:]...), write: true}
}

func (a latchSpan) overlaps(b latchSpan) bool {
	if !a.write && !b.write {
		return false
	}
	switch {
	case a.hi == nil && b.hi == nil:
		return bytes.Equal(a.lo, b.lo)
	case a.hi == nil:
		return bytes.Compare(a.lo, b.lo) >= 0 && bytes.Compare(a.lo, b.hi) < 0
	case b.hi == nil:
		return bytes.Compare(b.lo, a.lo) >= 0 && bytes.Compare(b.lo, a.hi) < 0
	}
	return bytes.Compare(a.lo, b.hi) < 0 && bytes.Compare(b.lo, a.hi) < 0
}

type latchGuard struct {
	spans []latchSpan
	ready chan struct{}
	held  bool
}

// latchManager serializes overlapping requests on a replica: a request
// evaluates only while holding latches on everything it reads/writes,
// and write latches are held until the command has applied, so every
// evaluation sees the effects of all overlapping earlier commands.
// Grants are FIFO among conflicting requests.
type latchManager struct {
	mu     sync.Mutex
	guards []*latchGuard // arrival order: held and waiting
}

func conflicts(a, b *latchGuard) bool {
	for i := range a.spans {
		for j := range b.spans {
			if a.spans[i].overlaps(b.spans[j]) {
				return true
			}
		}
	}
	return false
}

// grantLocked grants every waiting guard that conflicts with no earlier
// guard.
func (m *latchManager) grantLocked() {
	for i, g := range m.guards {
		if g.held {
			continue
		}
		ok := true
		for _, e := range m.guards[:i] {
			if conflicts(g, e) {
				ok = false
				break
			}
		}
		if ok {
			g.held = true
			close(g.ready)
		}
	}
}

func (m *latchManager) acquire(ctx context.Context, stop <-chan struct{}, spans []latchSpan) (*latchGuard, bool) {
	g := &latchGuard{spans: spans, ready: make(chan struct{})}
	m.mu.Lock()
	m.guards = append(m.guards, g)
	m.grantLocked()
	m.mu.Unlock()
	select {
	case <-g.ready:
		return g, true
	case <-ctx.Done():
	case <-stop:
	}
	m.release(g)
	return nil, false
}

func (m *latchManager) release(g *latchGuard) {
	m.mu.Lock()
	for i, e := range m.guards {
		if e == g {
			m.guards = append(m.guards[:i], m.guards[i+1:]...)
			break
		}
	}
	m.grantLocked()
	m.mu.Unlock()
}

// tsCache remembers the highest timestamp at which each key (span) was
// read, so the leaseholder never lets a write land at or below a read it
// already served. Entries are kept in two generations; rotating drops
// the old generation into the low-water mark.
type tsCache struct {
	mu        sync.Mutex
	low       hlc.Timestamp
	cur, prev *tsGen
	max       int
}

type tsEntry struct {
	ts    hlc.Timestamp
	txn   mvcc.TxnID
	other hlc.Timestamp // highest read by a txn other than txn
}

type tsSpan struct {
	lo, hi []byte
	ts     hlc.Timestamp
	txn    mvcc.TxnID
}

type tsGen struct {
	points map[string]tsEntry
	spans  []tsSpan
	maxTS  hlc.Timestamp
}

func newTSGen() *tsGen { return &tsGen{points: map[string]tsEntry{}} }

func newTSCache() *tsCache {
	return &tsCache{cur: newTSGen(), prev: newTSGen(), max: 4096}
}

// reset drops everything and sets the low-water mark (new lease).
func (c *tsCache) reset(low hlc.Timestamp) {
	c.mu.Lock()
	c.low = c.low.Forward(low)
	c.cur, c.prev = newTSGen(), newTSGen()
	c.mu.Unlock()
}

func (c *tsCache) clone() *tsCache {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := &tsCache{low: c.low, max: c.max}
	cp := func(g *tsGen) *tsGen {
		o := &tsGen{points: make(map[string]tsEntry, len(g.points)), spans: append([]tsSpan(nil), g.spans...), maxTS: g.maxTS}
		for k, v := range g.points {
			o.points[k] = v
		}
		return o
	}
	n.cur, n.prev = cp(c.cur), cp(c.prev)
	return n
}

// add records a read of key (hi empty) or [lo, hi) at ts by txn.
func (c *tsCache) add(lo, hi []byte, ts hlc.Timestamp, txn mvcc.TxnID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ts.LessEq(c.low) {
		return
	}
	g := c.cur
	g.maxTS = g.maxTS.Forward(ts)
	if len(hi) == 0 {
		e, ok := g.points[string(lo)]
		switch {
		case !ok:
			e = tsEntry{ts: ts, txn: txn}
		case e.txn == txn:
			e.ts = e.ts.Forward(ts)
		case e.ts.Less(ts):
			e.other = e.other.Forward(e.ts)
			e.ts, e.txn = ts, txn
		default:
			e.other = e.other.Forward(ts)
		}
		g.points[string(lo)] = e
	} else {
		g.spans = append(g.spans, tsSpan{lo: append([]byte(nil), lo...), hi: append([]byte(nil), hi...), ts: ts, txn: txn})
	}
	if len(g.points)+len(g.spans) > c.max {
		c.low = c.low.Forward(c.prev.maxTS)
		c.prev, c.cur = c.cur, newTSGen()
	}
}

// get returns the highest read timestamp, by transactions other than
// txn, overlapping key (hi empty) or [lo, hi).
func (c *tsCache) get(lo, hi []byte, txn mvcc.TxnID) hlc.Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.low
	var zero mvcc.TxnID
	for _, g := range [2]*tsGen{c.cur, c.prev} {
		see := func(e tsEntry) {
			if e.txn == txn && txn != zero {
				out = out.Forward(e.other)
			} else {
				out = out.Forward(e.ts)
			}
		}
		if len(hi) == 0 {
			if e, ok := g.points[string(lo)]; ok {
				see(e)
			}
		} else {
			for k, e := range g.points {
				if k >= string(lo) && k < string(hi) {
					see(e)
				}
			}
		}
		for i := range g.spans {
			s := &g.spans[i]
			var hit bool
			if len(hi) == 0 {
				hit = bytes.Compare(lo, s.lo) >= 0 && bytes.Compare(lo, s.hi) < 0
			} else {
				hit = bytes.Compare(lo, s.hi) < 0 && bytes.Compare(s.lo, hi) < 0
			}
			if hit && (s.txn != txn || txn == zero) {
				out = out.Forward(s.ts)
			}
		}
	}
	return out
}
