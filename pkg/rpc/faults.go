package rpc

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Rule is one fault rule for calls going From -> To (node IDs).
// 0 is a wildcard matching any node. If several rules match a call,
// it is dropped if any says Drop, and the latencies add up.
type Rule struct {
	From, To uint64
	Drop     bool
	Latency  time.Duration
}

func (r Rule) matches(from, to uint64) bool {
	return (r.From == 0 || r.From == from) && (r.To == 0 || r.To == to)
}

// FaultTable is a runtime-mutable set of fault rules. The zero value and
// a nil *FaultTable are both valid and inject nothing.
type FaultTable struct {
	mu    sync.RWMutex
	rules []Rule
}

func NewFaultTable() *FaultTable { return &FaultTable{} }

// Set replaces all rules.
func (t *FaultTable) Set(rules []Rule) {
	t.mu.Lock()
	t.rules = append([]Rule(nil), rules...)
	t.mu.Unlock()
}

// Add appends rules.
func (t *FaultTable) Add(rules ...Rule) {
	t.mu.Lock()
	t.rules = append(t.rules, rules...)
	t.mu.Unlock()
}

// Block drops calls from -> to (one direction).
func (t *FaultTable) Block(from, to uint64) { t.Add(Rule{From: from, To: to, Drop: true}) }

// Partition drops calls between a and b in both directions.
func (t *FaultTable) Partition(a, b uint64) {
	t.Add(Rule{From: a, To: b, Drop: true}, Rule{From: b, To: a, Drop: true})
}

// Isolate drops every call to or from id.
func (t *FaultTable) Isolate(id uint64) {
	t.Add(Rule{From: id, Drop: true}, Rule{To: id, Drop: true})
}

// SetLatency adds d of delay to calls from -> to (0 = any).
func (t *FaultTable) SetLatency(from, to uint64, d time.Duration) {
	t.Add(Rule{From: from, To: to, Latency: d})
}

// Heal removes all rules.
func (t *FaultTable) Heal() { t.Set(nil) }

// Rules returns a copy of the current rules.
func (t *FaultTable) Rules() []Rule {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]Rule(nil), t.rules...)
}

// Lookup reports what happens to a call from -> to.
func (t *FaultTable) Lookup(from, to uint64) (drop bool, latency time.Duration) {
	if t == nil {
		return false, 0
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, r := range t.rules {
		if r.matches(from, to) {
			drop = drop || r.Drop
			latency += r.Latency
		}
	}
	return drop, latency
}

// Inject applies the rules for from -> to: it sleeps for the configured
// latency (or until ctx is done) and returns a codes.Unavailable error if
// the call must be dropped.
func (t *FaultTable) Inject(ctx context.Context, from, to uint64) error {
	drop, lat := t.Lookup(from, to)
	if drop {
		return status.Errorf(codes.Unavailable, "rpc: fault injection: n%d -> n%d dropped", from, to)
	}
	if lat > 0 {
		tm := time.NewTimer(lat)
		defer tm.Stop()
		select {
		case <-tm.C:
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
	return nil
}
