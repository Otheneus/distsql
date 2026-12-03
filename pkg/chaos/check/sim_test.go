package check

import (
	"bytes"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"time"
)

// A small deterministic multi-version database used to generate histories.
// Clients are interleaved one micro-step at a time by a seeded scheduler.

type simMode int

const (
	// simSerializable: snapshot reads + commit-time validation that no key
	// in the read set changed (OCC). Serial order = commit order, so the
	// result is strictly serializable.
	simSerializable simMode = iota
	// simSI: snapshot reads + first-committer-wins on the write set only.
	// Permits write skew.
	simSI
	// simLostUpdate: snapshot reads, no conflict check at all.
	simLostUpdate
	// simStaleRead: like simSerializable, but some txns read from a
	// snapshot older than their start while validation only covers changes
	// after the start.
	simStaleRead
)

type simCfg struct {
	mode      simMode
	seed      int64
	txns      int
	clients   int
	infoRate  float64 // commits whose outcome the client never learns
	abortRate float64 // client-initiated aborts
	rmwRate   float64 // fraction of txns that are "read k, append k"
}

type simVersion struct {
	ts   int
	list []int
}

type simDB struct {
	ts   int
	data map[string][]simVersion
}

func (db *simDB) readAt(k string, ts int) []int {
	vs := db.data[k]
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].ts <= ts {
			return vs[i].list
		}
	}
	return nil
}

func (db *simDB) latestTS(k string) int {
	vs := db.data[k]
	if len(vs) == 0 {
		return 0
	}
	return vs[len(vs)-1].ts
}

type simClient struct {
	active  bool
	op      int // history index
	plan    []MicroOp
	done    []MicroOp
	startTS int
	readTS  int
	reads   map[string]bool
	writes  map[string][]int
	wkeys   []string
}

func simulate(cfg simCfg) History {
	rng := rand.New(rand.NewSource(cfg.seed))
	db := &simDB{data: map[string][]simVersion{}}
	clients := make([]simClient, cfg.clients)
	var h History
	clock := int64(0)
	tick := func() int64 { clock++; return clock }
	nextVal := 0
	started, finished := 0, 0

	for finished < cfg.txns {
		ci := rng.Intn(cfg.clients)
		c := &clients[ci]
		switch {
		case !c.active:
			if started >= cfg.txns {
				continue
			}
			// Keys rotate so lists stay short, as in Jepsen's workload.
			base := started / 40
			n := 1 + rng.Intn(4)
			plan := make([]MicroOp, n)
			// In the two modes without a write-conflict check, a read
			// after the txn's own append would return "snapshot + own
			// appends", which is not a version the store ever held; that
			// is a different bug (incompatible orders), so those modes
			// never read a key they already appended to.
			noReadBack := cfg.mode == simLostUpdate || cfg.mode == simStaleRead
			appended := map[string]bool{}
			for i := range plan {
				k := fmt.Sprintf("k%d", base+rng.Intn(4))
				if rng.Intn(2) == 0 && !(noReadBack && appended[k]) {
					plan[i] = ReadList(k, nil)
				} else {
					nextVal++
					plan[i] = Append(k, nextVal)
					appended[k] = true
				}
			}
			if rng.Float64() < cfg.rmwRate {
				k := fmt.Sprintf("k%d", base+rng.Intn(4))
				nextVal++
				plan = []MicroOp{ReadList(k, nil), Append(k, nextVal)}
			}
			started++
			*c = simClient{active: true, op: len(h), plan: plan, startTS: db.ts, readTS: db.ts,
				reads: map[string]bool{}, writes: map[string][]int{}}
			if cfg.mode == simStaleRead && rng.Intn(4) == 0 {
				c.readTS -= 1 + rng.Intn(3)
				if c.readTS < 0 {
					c.readTS = 0
				}
			}
			h = append(h, Op{Index: len(h), Process: ci, Type: Invoke, Call: tick(), Txn: plan})
		case len(c.done) < len(c.plan):
			m := c.plan[len(c.done)]
			if m.F == FRead {
				snap := db.readAt(m.Key, c.readTS)
				m.Result = append(append([]int{}, snap...), c.writes[m.Key]...)
				c.reads[m.Key] = true
			} else {
				if _, ok := c.writes[m.Key]; !ok {
					c.wkeys = append(c.wkeys, m.Key)
				}
				c.writes[m.Key] = append(c.writes[m.Key], m.Value)
			}
			c.done = append(c.done, m)
		default:
			op := &h[c.op]
			c.active = false
			finished++
			conflict := false
			switch cfg.mode {
			case simSerializable, simStaleRead:
				for k := range c.reads {
					if db.latestTS(k) > c.startTS {
						conflict = true
					}
				}
			case simSI:
				for _, k := range c.wkeys {
					if db.latestTS(k) > c.startTS {
						conflict = true
					}
				}
			}
			if conflict || rng.Float64() < cfg.abortRate {
				op.Type, op.Return, op.Err = Fail, tick(), "aborted"
				continue
			}
			unknown := rng.Float64() < cfg.infoRate
			if !unknown || rng.Intn(2) == 0 {
				if len(c.wkeys) > 0 {
					db.ts++
					for _, k := range c.wkeys {
						cur := db.readAt(k, db.ts)
						next := append(append([]int{}, cur...), c.writes[k]...)
						db.data[k] = append(db.data[k], simVersion{ts: db.ts, list: next})
					}
				}
			}
			if unknown {
				op.Type, op.Err = Info, "timeout"
				continue
			}
			op.Type, op.Return, op.Txn = OK, tick(), c.done
		}
	}
	return h
}

var both = Opts{Realtime: true, Process: true}

func TestSimSerializablePasses(t *testing.T) {
	for seed := int64(1); seed <= 25; seed++ {
		h := simulate(simCfg{mode: simSerializable, seed: seed, txns: 400, clients: 6, infoRate: 0.05, abortRate: 0.05})
		for _, o := range []Opts{{}, both} {
			res := CheckSerializable(h, o)
			if !res.Valid || len(res.Counts) != 0 {
				t.Fatalf("seed %d opts %+v: serializable history rejected:\n%s", seed, o, res)
			}
			if res := CheckSI(h, o); !res.Valid {
				t.Fatalf("seed %d: serializable history rejected by SI:\n%s", seed, res)
			}
		}
		rmw := simulate(simCfg{mode: simSerializable, seed: seed, txns: 400, clients: 6, infoRate: 0.05, abortRate: 0.05, rmwRate: 0.5})
		if res := CheckSerializable(rmw, both); !res.Valid || len(res.Counts) != 0 {
			t.Fatalf("seed %d: serializable read-modify-write history rejected:\n%s", seed, res)
		}
		rmw = simulate(simCfg{mode: simSI, seed: seed, txns: 400, clients: 6, infoRate: 0.05, abortRate: 0.05, rmwRate: 0.5})
		if res := CheckSI(rmw, both); !res.Valid || res.Has(LostUpdate) {
			t.Fatalf("seed %d: SI read-modify-write history rejected:\n%s", seed, res)
		}
		if res := CheckSerializable(h, both); res.OKTxns < 100 || res.InfoTxns == 0 || res.Edges < res.OKTxns {
			t.Fatalf("seed %d: degenerate history: %+v", seed, res)
		}
	}
}

func TestSimSnapshotIsolationAllowsOnlyWriteSkew(t *testing.T) {
	skew := 0
	for seed := int64(1); seed <= 25; seed++ {
		h := simulate(simCfg{mode: simSI, seed: seed, txns: 400, clients: 6, infoRate: 0.05, abortRate: 0.05})
		si := CheckSI(h, both)
		if !si.Valid {
			t.Fatalf("seed %d: SI history rejected by CheckSI:\n%s", seed, si)
		}
		for typ := range si.Counts {
			if typ.Base() != G2Item {
				t.Fatalf("seed %d: SI history shows %s:\n%s", seed, typ, si)
			}
		}
		ser := CheckSerializable(h, both)
		if ser.Valid != !si.HasBase(G2Item) {
			t.Fatalf("seed %d: serializable valid=%v but G2-item found=%v", seed, ser.Valid, si.HasBase(G2Item))
		}
		if !ser.Valid {
			skew++
			for _, an := range ser.Anomalies {
				checkWriteSkewCycle(t, an)
			}
		}
	}
	if skew < 20 {
		t.Fatalf("write skew detected in only %d/25 SI histories", skew)
	}
}

func checkWriteSkewCycle(t *testing.T, an Anomaly) {
	t.Helper()
	rw := 0
	for _, s := range an.Cycle {
		if s.Kind == "rw" {
			rw++
		}
	}
	if rw < 2 || !an.Forbidden {
		t.Fatalf("G2-item cycle with %d rw edges / forbidden=%v: %+v", rw, an.Forbidden, an)
	}
}

func TestSimLostUpdateDetected(t *testing.T) {
	for seed := int64(1); seed <= 25; seed++ {
		h := simulate(simCfg{mode: simLostUpdate, seed: seed, txns: 400, clients: 6, infoRate: 0.05, abortRate: 0.05, rmwRate: 0.5})
		for _, o := range []Opts{{}, both} {
			si := CheckSI(h, o)
			if si.Valid {
				t.Fatalf("seed %d: lost-update history accepted by SI", seed)
			}
			if !si.Has(LostUpdate) || !si.HasBase(GSingle) {
				t.Fatalf("seed %d opts %+v: want lost-update and G-single, got %v", seed, o, si.Types())
			}
			// The bug never fabricates, reorders or exposes aborted data.
			for _, bad := range []AnomalyType{G0, G1a, G1b, G1c, Internal, GarbageRead, DuplicateElems, Incompatible, InvalidHistory} {
				if si.HasBase(bad) {
					t.Fatalf("seed %d: unexpected %s:\n%s", seed, bad, si)
				}
			}
			if CheckSerializable(h, o).Valid {
				t.Fatalf("seed %d: lost-update history accepted as serializable", seed)
			}
		}
	}
}

func TestSimStaleReadDetected(t *testing.T) {
	for seed := int64(1); seed <= 25; seed++ {
		h := simulate(simCfg{mode: simStaleRead, seed: seed, txns: 400, clients: 6, infoRate: 0.05, abortRate: 0.05})
		si := CheckSI(h, both)
		if si.Valid || !si.HasBase(GSingle) {
			t.Fatalf("seed %d: stale reads not flagged as G-single: valid=%v types=%v", seed, si.Valid, si.Types())
		}
		if CheckSerializable(h, both).Valid {
			t.Fatalf("seed %d: stale-read history accepted as strict serializable", seed)
		}
		for _, bad := range []AnomalyType{G0, G1a, G1b, G1c, Internal, GarbageRead, DuplicateElems, Incompatible, InvalidHistory} {
			if si.HasBase(bad) {
				t.Fatalf("seed %d: unexpected %s:\n%s", seed, bad, si)
			}
		}
	}
}

// A saved and reloaded history must check identically.
func TestSimHistoryJSONLRoundTrip(t *testing.T) {
	h := simulate(simCfg{mode: simLostUpdate, seed: 3, txns: 300, clients: 5, infoRate: 0.05, abortRate: 0.05})
	var buf bytes.Buffer
	if err := h.WriteJSONL(&buf); err != nil {
		t.Fatal(err)
	}
	h2, err := ReadJSONL(&buf)
	if err != nil {
		t.Fatal(err)
	}
	a, b := CheckSerializable(h, both), CheckSerializable(h2, both)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("results differ after round trip:\n%s\n%s", a, b)
	}
	// And checking is deterministic.
	if c := CheckSerializable(h, both); !reflect.DeepEqual(a, c) {
		t.Fatal("checker is not deterministic")
	}
}

func TestCheckPerformance10k(t *testing.T) {
	limit := 5 * time.Second
	for _, tc := range []struct {
		name  string
		mode  simMode
		valid bool
	}{
		{"serializable", simSerializable, true},
		{"si-write-skew", simSI, false},
		{"lost-update", simLostUpdate, false},
		{"stale-read", simStaleRead, false},
	} {
		h := simulate(simCfg{mode: tc.mode, seed: 42, txns: 10_000, clients: 10, infoRate: 0.02, abortRate: 0.02})
		start := time.Now()
		ser := CheckSerializable(h, both)
		d1 := time.Since(start)
		start = time.Now()
		si := CheckSI(h, both)
		d2 := time.Since(start)
		t.Logf("%-14s %d txns (%d ok, %d edges): serializable %v, SI %v; types %v",
			tc.name, ser.Txns, ser.OKTxns, ser.Edges, d1, d2, ser.Types())
		if ser.Valid != tc.valid {
			t.Errorf("%s: serializable valid = %v, want %v", tc.name, ser.Valid, tc.valid)
		}
		if tc.mode == simSI && !si.Valid {
			t.Errorf("%s: SI check rejected an SI history:\n%s", tc.name, si)
		}
		if d1 > limit || d2 > limit {
			t.Errorf("%s: checking 10k txns took %v / %v (limit %v)", tc.name, d1, d2, limit)
		}
	}
}

// TestRecorderWithRealGoroutines drives a mutex-protected store from real
// goroutines through the Recorder; whole transactions are atomic, so the
// history must be strictly serializable.
func TestRecorderWithRealGoroutines(t *testing.T) {
	var mu sync.Mutex
	store := map[string][]int{}
	rec := NewRecorder()
	var wg sync.WaitGroup
	for p := 0; p < 8; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(p) + 100))
			for i := 0; i < 200; i++ {
				plan := make([]MicroOp, 1+rng.Intn(4))
				for j := range plan {
					k := fmt.Sprintf("k%d", rng.Intn(5)+i/25)
					if rng.Intn(2) == 0 {
						plan[j] = ReadList(k, nil)
					} else {
						plan[j] = Append(k, p*1_000_000+i*10+j)
					}
				}
				id := rec.Invoke(p, plan)
				if rng.Intn(20) == 0 {
					rec.Fail(id, "client abort")
					continue
				}
				done := make([]MicroOp, len(plan))
				mu.Lock()
				for j, m := range plan {
					if m.F == FRead {
						m.Result = append([]int{}, store[m.Key]...)
					} else {
						store[m.Key] = append(store[m.Key], m.Value)
					}
					done[j] = m
				}
				mu.Unlock()
				if rng.Intn(25) == 0 {
					rec.Info(id, "lost ack")
					continue
				}
				rec.OK(id, done)
			}
		}(p)
	}
	wg.Wait()
	h := rec.History()
	res := CheckSerializable(h, both)
	if !res.Valid || len(res.Counts) != 0 {
		t.Fatalf("atomic store history rejected:\n%s", res)
	}
	if res.OKTxns < 1000 || res.InfoTxns == 0 {
		t.Fatalf("degenerate history: %+v", res)
	}
}
