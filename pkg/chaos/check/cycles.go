package check

import (
	"fmt"
	"sort"
	"strings"
)

// edgeKind is a single-bit dependency kind. Lower bits are "stronger": when
// several kinds relate the same ordered pair, the lowest one represents the
// pair, which yields the most severe classification of any cycle through it.
type edgeKind uint8

const (
	kWW edgeKind = 1 << iota
	kWR
	kProcess
	kRealtime
	kRW
)

const (
	kExtra = kProcess | kRealtime
	kNonRW = kWW | kWR | kExtra
	kAll   = kNonRW | kRW
)

func (k edgeKind) String() string {
	switch k {
	case kWW:
		return "ww"
	case kWR:
		return "wr"
	case kRW:
		return "rw"
	case kRealtime:
		return "realtime"
	case kProcess:
		return "process"
	}
	return "?"
}

type rawEdge struct {
	u, v       int32
	kind       edgeKind
	key        string
	a, b       int
	unobserved bool
}

// gEdge is an adjacency entry; info indexes checker.edges.
type gEdge struct {
	to   int32
	kind edgeKind
	info int32
}

type step struct {
	from int32
	e    gEdge
}

// stepBudget bounds the per-rw-edge searches of the G-single stage. The
// stage only affects classification: the product-graph stage decides exactly
// whether an SI-forbidden cycle exists.
const stepBudget = 30_000_000

// maxCompsPerStage bounds how many components each stage explains.
const maxCompsPerStage = 64

// findCycles builds the dependency graph and searches it for cycles.
func (c *checker) findCycles() {
	n := len(c.h)
	// One edge per ordered pair: the strongest kind.
	sort.SliceStable(c.edges, func(i, j int) bool {
		a, b := &c.edges[i], &c.edges[j]
		if a.u != b.u {
			return a.u < b.u
		}
		if a.v != b.v {
			return a.v < b.v
		}
		return a.kind < b.kind
	})
	full := make([][]gEdge, n)
	for i, e := range c.edges {
		if i > 0 && c.edges[i-1].u == e.u && c.edges[i-1].v == e.v {
			continue
		}
		full[e.u] = append(full[e.u], gEdge{to: e.v, kind: e.kind, info: int32(i)})
		c.nEdges++
	}
	comp, ncomp := tarjan(full)
	if ncomp == 0 {
		return
	}
	c.cycleSeen = map[string]bool{}
	// Every cycle lives inside one strongly connected component of the
	// full graph; restrict all further work to intra-component edges.
	sub := func(mask edgeKind) [][]gEdge {
		out := make([][]gEdge, n)
		for u := range full {
			if comp[u] < 0 {
				continue
			}
			for _, e := range full[u] {
				if e.kind&mask != 0 && comp[e.to] == comp[u] {
					out[u] = append(out[u], e)
				}
			}
		}
		return out
	}

	// Stage 1: G0, cycles of ww (+ order) edges.
	// Stage 2: G1c, cycles of ww/wr (+ order) edges through a wr edge.
	// (Order edges alone are acyclic, so every such component contains a
	// ww or wr edge.)
	for _, st := range []struct{ mask, through edgeKind }{{kWW | kExtra, kWW}, {kWW | kWR | kExtra, kWR}} {
		adj := sub(st.mask)
		scomp, sn := tarjan(adj)
		done := make([]bool, sn)
		left := maxCompsPerStage
		for u := 0; u < n && left > 0; u++ {
			id := scomp[u]
			if id < 0 || done[id] {
				continue
			}
			for _, e := range adj[u] {
				if e.kind == st.through && scomp[e.to] == id {
					if p := bfsPath(adj, e.to, int32(u), scomp, nil); p != nil {
						c.emitCycle(append([]step{{from: int32(u), e: e}}, p...))
						done[id] = true
						left--
					}
					break
				}
			}
		}
	}

	// Stage 3: G-single, an rw edge closed by a path without rw edges.
	nonrw := sub(kNonRW)
	all := sub(kAll)
	{
		budget := stepBudget
		done := make([]bool, ncomp)
		left := maxCompsPerStage
		for u := 0; u < n && left > 0 && budget > 0; u++ {
			id := comp[u]
			if id < 0 || done[id] {
				continue
			}
			for _, e := range all[u] {
				if e.kind != kRW {
					continue
				}
				if p := bfsPath(nonrw, e.to, int32(u), comp, &budget); p != nil {
					c.emitCycle(append([]step{{from: int32(u), e: e}}, p...))
					done[id] = true
					left--
					break
				}
				if budget <= 0 {
					break
				}
			}
		}
	}

	// Stage 4: any cycle without two adjacent rw edges (everything SI
	// forbids). Product graph over (txn, lastEdgeWasRW): an rw edge may
	// only be taken from state 0. A cycle there is a closed walk with no
	// two consecutive rw edges; it is then reduced to a simple cycle.
	{
		padj := make([][]gEdge, 2*n)
		for u := range all {
			for _, e := range all[u] {
				if e.kind == kRW {
					padj[2*u] = append(padj[2*u], gEdge{to: 2*e.to + 1, kind: e.kind, info: e.info})
				} else {
					pe := gEdge{to: 2 * e.to, kind: e.kind, info: e.info}
					padj[2*u] = append(padj[2*u], pe)
					padj[2*u+1] = append(padj[2*u+1], pe)
				}
			}
		}
		pcomp, pn := tarjan(padj)
		done := make([]bool, pn)
		left := maxCompsPerStage
		for x := 0; x < 2*n && left > 0; x++ {
			id := pcomp[x]
			if id < 0 || done[id] {
				continue
			}
			done[id] = true
			left--
			// Shortest cycle through x: first hop, then back.
			var best []step
			for _, e := range padj[x] {
				if pcomp[e.to] != id {
					continue
				}
				p := bfsPath(padj, e.to, int32(x), pcomp, nil)
				if p == nil {
					continue
				}
				if best == nil || len(p)+1 < len(best) {
					best = append([]step{{from: int32(x), e: e}}, p...)
				}
			}
			if best == nil {
				continue
			}
			// Map product nodes back to transactions.
			for i := range best {
				best[i].from /= 2
				best[i].e.to /= 2
			}
			c.emitCycle(simplifyNonadjacent(best))
		}
	}

	// Stage 5: G2-item, any remaining cycle through an rw edge.
	{
		done := make([]bool, ncomp)
		left := maxCompsPerStage
		for u := 0; u < n && left > 0; u++ {
			id := comp[u]
			if id < 0 || done[id] {
				continue
			}
			for _, e := range all[u] {
				if e.kind != kRW {
					continue
				}
				if p := bfsPath(all, e.to, int32(u), comp, nil); p != nil {
					c.emitCycle(append([]step{{from: int32(u), e: e}}, p...))
					done[id] = true
					left--
				}
				break
			}
		}
	}
}

// tarjan returns, for every node, the id of its strongly connected component
// if that component has more than one node, else -1. Iterative.
func tarjan(adj [][]gEdge) (comp []int32, ncomp int) {
	n := len(adj)
	index := make([]int32, n) // 0 = unvisited
	low := make([]int32, n)
	onStack := make([]bool, n)
	comp = make([]int32, n)
	for i := range comp {
		comp[i] = -1
	}
	type frame struct {
		v int32
		i int
	}
	var stack []int32
	var call []frame
	next := int32(1)
	for s := 0; s < n; s++ {
		if index[s] != 0 || len(adj[s]) == 0 {
			continue
		}
		index[s], low[s] = next, next
		next++
		stack = append(stack, int32(s))
		onStack[s] = true
		call = append(call, frame{v: int32(s)})
		for len(call) > 0 {
			f := &call[len(call)-1]
			v := f.v
			if f.i < len(adj[v]) {
				w := adj[v][f.i].to
				f.i++
				if index[w] == 0 {
					index[w], low[w] = next, next
					next++
					stack = append(stack, w)
					onStack[w] = true
					call = append(call, frame{v: w})
				} else if onStack[w] && index[w] < low[v] {
					low[v] = index[w]
				}
				continue
			}
			call = call[:len(call)-1]
			if len(call) > 0 {
				p := call[len(call)-1].v
				if low[v] < low[p] {
					low[p] = low[v]
				}
			}
			if low[v] == index[v] {
				j := len(stack) - 1
				for stack[j] != v {
					j--
				}
				if len(stack)-j > 1 {
					for _, w := range stack[j:] {
						comp[w] = int32(ncomp)
					}
					ncomp++
				}
				for _, w := range stack[j:] {
					onStack[w] = false
				}
				stack = stack[:j]
			}
		}
	}
	return comp, ncomp
}

// bfsPath returns a shortest path from -> to inside from's component, as
// steps, or nil if there is none (or from == to). budget, if non-nil, is
// decremented per expanded edge and aborts the search at zero.
func bfsPath(adj [][]gEdge, from, to int32, comp []int32, budget *int) []step {
	if from == to {
		return nil
	}
	id := comp[from]
	prev := map[int32]step{}
	queue := []int32{from}
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		for _, e := range adj[u] {
			if budget != nil {
				*budget--
				if *budget <= 0 {
					return nil
				}
			}
			if comp[e.to] != id || e.to == from {
				continue
			}
			if _, seen := prev[e.to]; seen {
				continue
			}
			prev[e.to] = step{from: u, e: e}
			if e.to == to {
				var path []step
				for x := to; x != from; {
					s := prev[x]
					path = append(path, s)
					x = s.from
				}
				for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
					path[i], path[j] = path[j], path[i]
				}
				return path
			}
			queue = append(queue, e.to)
		}
	}
	return nil
}

// adjacentRW reports whether a closed walk has two cyclically consecutive rw
// edges.
func adjacentRW(c []step) bool {
	for i := range c {
		if c[i].e.kind == kRW && c[(i+1)%len(c)].e.kind == kRW {
			return true
		}
	}
	return false
}

// simplifyNonadjacent turns a closed walk without adjacent rw edges into a
// simple cycle without adjacent rw edges. Splitting a walk at a repeated
// node X gives two closed walks; the rw-adjacency at X of one is
// (in_q, out_p) and of the other (in_p, out_q), and since neither
// (in_p, out_p) nor (in_q, out_q) is an rw pair, at most one half is bad.
func simplifyNonadjacent(c []step) []step {
	for {
		pos := map[int32]int{}
		split := false
		for i, s := range c {
			p, ok := pos[s.from]
			if !ok {
				pos[s.from] = i
				continue
			}
			a := append([]step(nil), c[p:i]...)
			b := append(append([]step(nil), c[i:]...), c[:p]...)
			ga, gb := !adjacentRW(a), !adjacentRW(b)
			if (gb && !ga) || (ga == gb && len(b) < len(a)) {
				a = b
			}
			c = a
			split = true
			break
		}
		if !split {
			return c
		}
	}
}

// classify names a simple cycle.
func classify(c []step) AnomalyType {
	rw, wr := 0, false
	var extra edgeKind
	for _, s := range c {
		switch s.e.kind {
		case kRW:
			rw++
		case kWR:
			wr = true
		case kRealtime, kProcess:
			extra |= s.e.kind
		}
	}
	var t AnomalyType
	switch {
	case rw == 0 && !wr:
		t = G0
	case rw == 0:
		t = G1c
	case rw == 1:
		t = GSingle
	case adjacentRW(c):
		t = G2Item
	default:
		t = GNonadjacent
	}
	if extra&kRealtime != 0 {
		return t + realtimeSuffix
	}
	if extra&kProcess != 0 {
		return t + processSuffix
	}
	return t
}

// emitCycle records a cycle anomaly, once per distinct (type, cycle).
func (c *checker) emitCycle(cyc []step) {
	if len(cyc) < 2 {
		return
	}
	// Rotate so the smallest txn comes first: canonical form.
	min := 0
	for i := range cyc {
		if cyc[i].from < cyc[min].from {
			min = i
		}
	}
	cyc = append(append([]step(nil), cyc[min:]...), cyc[:min]...)
	t := classify(cyc)
	var sig strings.Builder
	sig.WriteString(string(t))
	for _, s := range cyc {
		fmt.Fprintf(&sig, " %d", s.from)
	}
	if c.cycleSeen[sig.String()] {
		return
	}
	c.cycleSeen[sig.String()] = true

	a := Anomaly{Type: t}
	var parts []string
	for _, s := range cyc {
		why := c.explain(c.edges[s.e.info])
		a.Txns = append(a.Txns, int(s.from))
		a.Cycle = append(a.Cycle, CycleStep{From: int(s.from), To: int(s.e.to), Kind: s.e.kind.String(), Why: why})
		parts = append(parts, fmt.Sprintf("T%d -%s-> T%d (%s)", s.from, s.e.kind, s.e.to, why))
	}
	a.Explanation = strings.Join(parts, "; ")
	c.add(a)
}
