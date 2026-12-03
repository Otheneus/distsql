package check

import (
	"fmt"
	"sort"
)

type wkey struct {
	k string
	v int
}

type wref struct {
	txn   int32
	final bool // last append of that txn to that key
}

type readRef struct {
	txn  int32
	list []int
	ext  int // length after stripping the reader's own trailing appends
}

type keyAppend struct {
	txn int32
	v   int
}

type keyData struct {
	reads     []readRef
	okAppends []keyAppend
}

type luKey struct {
	k    string
	n    int
	last int
}

type checker struct {
	h History
	o Opts

	writers  map[wkey]wref
	keys     map[string]*keyData
	keyNames []string
	lost     map[luKey][]int32
	lostKeys []luKey

	edges  []rawEdge
	nEdges int

	anomalies []Anomaly
	counts    map[AnomalyType]int
	cycleSeen map[string]bool
}

// status normalises Invoke (never completed) to Info.
func (c *checker) status(i int) OpType {
	switch c.h[i].Type {
	case OK:
		return OK
	case Fail:
		return Fail
	default:
		return Info
	}
}

func (c *checker) add(a Anomaly) {
	c.counts[a.Type]++
	if c.counts[a.Type] <= c.o.MaxPerType {
		c.anomalies = append(c.anomalies, a)
	}
}

func (c *checker) key(k string) *keyData {
	kd := c.keys[k]
	if kd == nil {
		kd = &keyData{}
		c.keys[k] = kd
		c.keyNames = append(c.keyNames, k)
	}
	return kd
}

// indexWrites records which transaction appended each (key, value), for
// transactions of every status.
func (c *checker) indexWrites() {
	c.writers = make(map[wkey]wref, len(c.h)*2)
	var last []wkey // last append per key within the current txn
	for i := range c.h {
		op := &c.h[i]
		st := c.status(i)
		if st == OK && op.Return < op.Call {
			c.add(Anomaly{Type: InvalidHistory, Txns: []int{i},
				Explanation: fmt.Sprintf("T%d returned (t=%d) before it was invoked (t=%d)", i, op.Return, op.Call)})
		}
		last = last[:0]
		for _, m := range op.Txn {
			switch m.F {
			case FRead:
			case FAppend:
				w := wkey{m.Key, m.Value}
				if prev, dup := c.writers[w]; dup {
					c.add(Anomaly{Type: InvalidHistory, Txns: []int{int(prev.txn), i}, Key: m.Key,
						Explanation: fmt.Sprintf("value %d is appended to key %s more than once (T%d and T%d); appended values must be unique per key", m.Value, m.Key, prev.txn, i)})
					continue
				}
				c.writers[w] = wref{txn: int32(i), final: true}
				found := false
				for j := range last {
					if last[j].k == m.Key {
						r := c.writers[last[j]]
						r.final = false
						c.writers[last[j]] = r
						last[j].v = m.Value
						found = true
						break
					}
				}
				if !found {
					last = append(last, w)
				}
				kd := c.key(m.Key)
				if st == OK {
					kd.okAppends = append(kd.okAppends, keyAppend{int32(i), m.Value})
				}
			default:
				c.add(Anomaly{Type: InvalidHistory, Txns: []int{i}, Key: m.Key,
					Explanation: fmt.Sprintf("T%d contains micro-op %q, which the list-append checker does not understand", i, m.F)})
			}
		}
	}
}

// txnKeyState tracks one key inside one transaction while replaying it.
type txnKeyState struct {
	k        string
	known    bool  // the txn has read k: expected is authoritative
	expected []int // what the next read must return
	own      []int // appends made before any read of k
	appended bool
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func hasSuffix(a, suf []int) bool {
	return len(a) >= len(suf) && equalInts(a[len(a)-len(suf):], suf)
}

// scanReads walks every committed transaction: checks internal consistency,
// duplicates, garbage, G1a, G1b; collects reads per key and lost-update
// candidates. Reads of failed and indeterminate transactions are ignored
// (their results are not trustworthy observations).
func (c *checker) scanReads() {
	c.lost = map[luKey][]int32{}
	var states []txnKeyState
	for i := range c.h {
		if c.status(i) != OK {
			continue
		}
		t := int32(i)
		states = states[:0]
		internalReported := false
		for _, m := range c.h[i].Txn {
			if m.F != FAppend && m.F != FRead {
				continue
			}
			var st *txnKeyState
			for j := range states {
				if states[j].k == m.Key {
					st = &states[j]
					break
				}
			}
			if st == nil {
				states = append(states, txnKeyState{k: m.Key})
				st = &states[len(states)-1]
			}
			if m.F == FAppend {
				if st.known {
					if !st.appended {
						// Read-then-append: a lost-update candidate,
						// grouped by the version that was read.
						lk := luKey{k: m.Key, n: len(st.expected)}
						if lk.n > 0 {
							lk.last = st.expected[lk.n-1]
						}
						if _, ok := c.lost[lk]; !ok {
							c.lostKeys = append(c.lostKeys, lk)
						}
						c.lost[lk] = append(c.lost[lk], t)
					}
					// Full slice expression: never write into the
					// history's own Result backing array.
					st.expected = append(st.expected[:len(st.expected):len(st.expected)], m.Value)
				} else {
					st.own = append(st.own, m.Value)
				}
				st.appended = true
				continue
			}
			list := m.Result
			var bad bool
			if st.known {
				bad = !equalInts(list, st.expected)
			} else {
				bad = !hasSuffix(list, st.own)
			}
			if bad && !internalReported {
				internalReported = true
				var want string
				if st.known {
					want = fmt.Sprintf("expected exactly %v from its earlier read and appends", st.expected)
				} else {
					want = fmt.Sprintf("expected a list ending in its own appends %v", st.own)
				}
				c.add(Anomaly{Type: Internal, Txns: []int{i}, Key: m.Key,
					Explanation: fmt.Sprintf("T%d read key %s = %v but %s", i, m.Key, list, want)})
			}
			st.known = true
			st.expected = list
			c.observe(t, m.Key, list)
		}
	}
	for _, lk := range c.lostKeys {
		ts := c.lost[lk]
		if len(ts) < 2 {
			continue
		}
		txns := make([]int, len(ts))
		for j, x := range ts {
			txns[j] = int(x)
		}
		ver := "the empty list"
		if lk.n > 0 {
			ver = fmt.Sprintf("the version of length %d ending in %d", lk.n, lk.last)
		}
		c.add(Anomaly{Type: LostUpdate, Txns: txns, Key: lk.k,
			Explanation: fmt.Sprintf("transactions %v all read %s of key %s and then appended to it; at most one of those updates can be based on that version", txns, ver, lk.k)})
	}
}

// observe processes one committed read of key k.
func (c *checker) observe(t int32, k string, list []int) {
	i := int(t)
	if len(list) > 1 {
		seen := make(map[int]struct{}, len(list))
		for _, v := range list {
			if _, dup := seen[v]; dup {
				c.add(Anomaly{Type: DuplicateElems, Txns: []int{i}, Key: k,
					Explanation: fmt.Sprintf("T%d read key %s = %v, which contains %d more than once", i, k, list, v)})
				break
			}
			seen[v] = struct{}{}
		}
	}
	garbage, aborted := false, false
	for _, v := range list {
		w, ok := c.writers[wkey{k, v}]
		if !ok {
			if !garbage {
				garbage = true
				c.add(Anomaly{Type: GarbageRead, Txns: []int{i}, Key: k,
					Explanation: fmt.Sprintf("T%d read key %s = %v, but no transaction ever appended %d", i, k, list, v)})
			}
			continue
		}
		if c.status(int(w.txn)) == Fail && !aborted {
			aborted = true
			c.add(Anomaly{Type: G1a, Txns: []int{i, int(w.txn)}, Key: k,
				Explanation: fmt.Sprintf("T%d read key %s = %v, which contains %d appended by aborted transaction T%d", i, k, list, v, w.txn)})
		}
	}
	// Strip the reader's own trailing appends: what remains is the version
	// it observed from other transactions.
	ext := len(list)
	for ext > 0 {
		w, ok := c.writers[wkey{k, list[ext-1]}]
		if !ok || w.txn != t {
			break
		}
		ext--
	}
	if ext > 0 {
		v := list[ext-1]
		if w, ok := c.writers[wkey{k, v}]; ok && !w.final && c.status(int(w.txn)) != Fail {
			c.add(Anomaly{Type: G1b, Txns: []int{i, int(w.txn)}, Key: k,
				Explanation: fmt.Sprintf("T%d read key %s = %v, whose last element %d is an intermediate append of T%d (T%d appended to %s again later)", i, k, list, v, w.txn, w.txn, k)})
		}
	}
	kd := c.key(k)
	kd.reads = append(kd.reads, readRef{txn: t, list: list, ext: ext})
}

// inferKeyEdges derives, per key, the version order from the longest read
// and the ww / wr / rw edges that follow from it.
func (c *checker) inferKeyEdges() {
	sort.Strings(c.keyNames)
	for _, k := range c.keyNames {
		kd := c.keys[k]
		var longest []int
		longestTxn := int32(-1)
		for _, r := range kd.reads {
			if longestTxn < 0 || len(r.list) > len(longest) {
				longest, longestTxn = r.list, r.txn
			}
		}
		n := len(longest)
		// Writer of each position; -1 when unknown (garbage) or aborted.
		w := make([]int32, n)
		pos := make(map[int]struct{}, n)
		for j, v := range longest {
			w[j] = -1
			pos[v] = struct{}{}
			if ref, ok := c.writers[wkey{k, v}]; ok && c.status(int(ref.txn)) != Fail {
				w[j] = ref.txn
			}
		}
		// ww: consecutive distinct writers in the version order.
		prev, prevV := int32(-1), 0
		for j := 0; j < n; j++ {
			if w[j] < 0 {
				continue
			}
			if prev >= 0 && prev != w[j] {
				c.edge(rawEdge{u: prev, v: w[j], kind: kWW, key: k, a: prevV, b: longest[j]})
			}
			prev, prevV = w[j], longest[j]
		}
		// Committed appends that no read ever observed. The longest read
		// is a version that existed before they were applied, so they
		// follow it in the version order. (Indeterminate appends are only
		// used when observed.)
		var unobs []keyAppend
		seenTxn := map[int32]bool{}
		for _, a := range kd.okAppends {
			if _, ok := pos[a.v]; ok || seenTxn[a.txn] {
				continue
			}
			seenTxn[a.txn] = true
			unobs = append(unobs, a)
			if prev >= 0 && prev != a.txn {
				c.edge(rawEdge{u: prev, v: a.txn, kind: kWW, key: k, a: prevV, b: a.v, unobserved: true})
			}
		}
		reportedIncompat := false
		for _, r := range kd.reads {
			// Every read must be a prefix of the longest read.
			compatible := len(r.list) <= n
			if compatible {
				for j, v := range r.list {
					if longest[j] != v {
						compatible = false
						break
					}
				}
			}
			if !compatible {
				if !reportedIncompat {
					reportedIncompat = true
					c.add(Anomaly{Type: Incompatible, Txns: []int{int(r.txn), int(longestTxn)}, Key: k,
						Explanation: fmt.Sprintf("T%d read key %s = %v, which is not a prefix of %v read by T%d: the two reads cannot both be versions of one append-only list", r.txn, k, r.list, longest, longestTxn)})
				}
				continue
			}
			// wr: the writer of the version this read observed.
			if r.ext > 0 {
				if src := w[r.ext-1]; src >= 0 && src != r.txn {
					c.edge(rawEdge{u: src, v: r.txn, kind: kWR, key: k, a: longest[r.ext-1]})
				}
			}
			// rw: the writer of the next version, which this read missed.
			j := r.ext
			for j < n && w[j] < 0 {
				j++
			}
			if j < n {
				// If the next element comes from the same txn as the last
				// one read, this is an intermediate read (G1b, reported
				// above); an rw edge back to that txn would only restate
				// it as a wr/rw 2-cycle.
				intermediate := r.ext > 0 && w[r.ext-1] == w[j]
				if w[j] != r.txn && !intermediate {
					c.edge(rawEdge{u: r.txn, v: w[j], kind: kRW, key: k, a: r.ext, b: longest[j]})
				}
				continue
			}
			for _, a := range unobs {
				if a.txn != r.txn {
					c.edge(rawEdge{u: r.txn, v: a.txn, kind: kRW, key: k, a: r.ext, b: a.v, unobserved: true})
				}
			}
		}
	}
}

// orderEdges adds process and realtime edges. Sources are committed
// transactions; targets are committed or indeterminate ones.
func (c *checker) orderEdges() {
	if c.o.Process {
		byProc := map[int][]int32{}
		var procs []int
		for i := range c.h {
			if c.status(i) != OK {
				continue
			}
			p := c.h[i].Process
			if _, ok := byProc[p]; !ok {
				procs = append(procs, p)
			}
			byProc[p] = append(byProc[p], int32(i))
		}
		sort.Ints(procs)
		for _, p := range procs {
			ts := byProc[p]
			sort.SliceStable(ts, func(a, b int) bool { return c.h[ts[a]].Call < c.h[ts[b]].Call })
			for j := 1; j < len(ts); j++ {
				// Only when really sequential; overlapping ops under one
				// process id carry no session order.
				if c.h[ts[j-1]].Return <= c.h[ts[j]].Call {
					c.edge(rawEdge{u: ts[j-1], v: ts[j], kind: kProcess})
				}
			}
		}
	}
	if !c.o.Realtime {
		return
	}
	// Transitively reduced realtime order: sweep events in time order,
	// keeping the frontier of completed txns not yet dominated by a later
	// completed txn. A txn gets an edge from every frontier member at its
	// invocation; when it completes it replaces exactly those members.
	type event struct {
		t        int64
		complete bool
		txn      int32
	}
	events := make([]event, 0, 2*len(c.h))
	for i := range c.h {
		st := c.status(i)
		if st == Fail {
			continue
		}
		events = append(events, event{t: c.h[i].Call, txn: int32(i)})
		if st == OK && c.h[i].Return >= c.h[i].Call {
			events = append(events, event{t: c.h[i].Return, complete: true, txn: int32(i)})
		}
	}
	sort.SliceStable(events, func(a, b int) bool {
		if events[a].t != events[b].t {
			return events[a].t < events[b].t
		}
		// Invocations first: equal timestamps mean concurrent.
		return !events[a].complete && events[b].complete
	})
	frontier := map[int32]struct{}{}
	preds := map[int32][]int32{}
	for _, e := range events {
		if !e.complete {
			if len(frontier) > 0 {
				ps := make([]int32, 0, len(frontier))
				for p := range frontier {
					ps = append(ps, p)
					c.edge(rawEdge{u: p, v: e.txn, kind: kRealtime})
				}
				preds[e.txn] = ps
			}
			continue
		}
		for _, p := range preds[e.txn] {
			delete(frontier, p)
		}
		delete(preds, e.txn)
		frontier[e.txn] = struct{}{}
	}
}

func (c *checker) edge(e rawEdge) {
	if e.u == e.v {
		return
	}
	c.edges = append(c.edges, e)
}

func (c *checker) explain(e rawEdge) string {
	u, v := fmt.Sprintf("T%d", e.u), fmt.Sprintf("T%d", e.v)
	switch e.kind {
	case kWW:
		if e.unobserved {
			return fmt.Sprintf("%s appended %d, the last observed element of %s; %s's committed append of %d was never observed, so it came later", u, e.a, e.key, v, e.b)
		}
		return fmt.Sprintf("on key %s, %s's append of %d precedes %s's append of %d", e.key, u, e.a, v, e.b)
	case kWR:
		return fmt.Sprintf("%s read key %s up to element %d, appended by %s", v, e.key, e.a, u)
	case kRW:
		if e.unobserved {
			return fmt.Sprintf("%s read the longest observed version of %s (%d elements), which lacks %s's committed append of %d", u, e.key, e.a, v, e.b)
		}
		return fmt.Sprintf("%s read only the first %d elements of %s; the next element %d was appended by %s", u, e.a, e.key, e.b, v)
	case kRealtime:
		return fmt.Sprintf("%s completed (t=%d) before %s was invoked (t=%d)", u, c.h[e.u].Return, v, c.h[e.v].Call)
	case kProcess:
		return fmt.Sprintf("process %d ran %s before %s", c.h[e.u].Process, u, v)
	}
	return ""
}
