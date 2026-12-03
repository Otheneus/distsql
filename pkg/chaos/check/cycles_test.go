package check

import (
	"math/rand"
	"testing"
)

// bruteCycles enumerates every simple cycle of a small graph and reports
// which classes exist. kind[u][v] == 0 means no edge.
type cycleClasses struct {
	any, g0, g1c, gsingle, nonadjacent, siForbidden bool
}

func bruteCycles(kind [][]edgeKind) cycleClasses {
	n := len(kind)
	var out cycleClasses
	var path []int
	var kinds []edgeKind
	used := make([]bool, n)
	record := func() {
		rw, wr, adj := 0, false, false
		for i, k := range kinds {
			if k == kRW {
				rw++
				if kinds[(i+1)%len(kinds)] == kRW {
					adj = true
				}
			}
			if k == kWR {
				wr = true
			}
		}
		out.any = true
		switch {
		case rw == 0 && !wr:
			out.g0 = true
		case rw == 0:
			out.g1c = true
		case rw == 1:
			out.gsingle = true
		case !adj:
			out.nonadjacent = true
		}
		if !adj {
			out.siForbidden = true
		}
	}
	var dfs func(start, u int)
	dfs = func(start, u int) {
		for v := start; v < n; v++ {
			k := kind[u][v]
			if k == 0 {
				continue
			}
			if v == start {
				kinds = append(kinds, k)
				record()
				kinds = kinds[:len(kinds)-1]
				continue
			}
			if used[v] {
				continue
			}
			used[v] = true
			path = append(path, v)
			kinds = append(kinds, k)
			dfs(start, v)
			kinds = kinds[:len(kinds)-1]
			path = path[:len(path)-1]
			used[v] = false
		}
	}
	for s := 0; s < n; s++ {
		used[s] = true
		dfs(s, s)
		used[s] = false
	}
	return out
}

// TestCycleSearchAgainstBruteForce checks the staged SCC search on random
// small graphs: each class is reported exactly when a simple cycle of that
// class exists, and every reported cycle is real and correctly classified.
func TestCycleSearchAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	kindsPool := []edgeKind{kWW, kWR, kRW, kRW, kRW}
	stats := map[AnomalyType]int{}
	for iter := 0; iter < 6000; iter++ {
		n := 2 + rng.Intn(6)
		density := 0.1 + rng.Float64()*0.4
		kind := make([][]edgeKind, n)
		for i := range kind {
			kind[i] = make([]edgeKind, n)
		}
		c := &checker{h: make(History, n), o: Opts{MaxPerType: 1 << 20}, counts: map[AnomalyType]int{}}
		for u := 0; u < n; u++ {
			for v := 0; v < n; v++ {
				if u != v && rng.Float64() < density {
					k := kindsPool[rng.Intn(len(kindsPool))]
					kind[u][v] = k
					c.edge(rawEdge{u: int32(u), v: int32(v), kind: k, key: "k"})
				}
			}
		}
		want := bruteCycles(kind)
		c.findCycles()

		var got cycleClasses
		for _, an := range c.anomalies {
			stats[an.Type]++
			got.any = true
			seen := map[int]bool{}
			var steps []step
			for _, s := range an.Cycle {
				if seen[s.From] {
					t.Fatalf("iter %d: reported cycle is not simple: %+v", iter, an.Cycle)
				}
				seen[s.From] = true
				k := kind[s.From][s.To]
				if k == 0 || k.String() != s.Kind {
					t.Fatalf("iter %d: reported edge %d-%s->%d does not exist", iter, s.From, s.Kind, s.To)
				}
				steps = append(steps, step{from: int32(s.From), e: gEdge{to: int32(s.To), kind: k}})
			}
			if len(steps) < 2 || classify(steps) != an.Type {
				t.Fatalf("iter %d: cycle %+v misclassified as %s", iter, an.Cycle, an.Type)
			}
			switch an.Type {
			case G0:
				got.g0 = true
			case G1c:
				got.g1c = true
			case GSingle:
				got.gsingle = true
			case GNonadjacent:
				got.nonadjacent = true
			}
			if SnapshotIsolation.Forbids(an.Type) {
				got.siForbidden = true
			}
		}
		if got.any != want.any || got.g0 != want.g0 || got.g1c != want.g1c ||
			got.gsingle != want.gsingle || got.siForbidden != want.siForbidden {
			t.Fatalf("iter %d (n=%d): got %+v, brute force %+v\nedges %v", iter, n, got, want, kind)
		}
		// G-nonadjacent may only be claimed when one exists; when one
		// exists the history must at least be SI-invalid (checked above).
		if got.nonadjacent && !want.nonadjacent {
			t.Fatalf("iter %d: spurious G-nonadjacent", iter)
		}
	}
	for _, typ := range []AnomalyType{G0, G1c, GSingle, GNonadjacent, G2Item} {
		if stats[typ] == 0 {
			t.Errorf("random graphs never produced %s; test is too weak", typ)
		}
	}
	t.Logf("anomalies seen: %v", stats)
}

func TestTarjanLongChain(t *testing.T) {
	// A 200k-node ring: must not blow the stack and must be one component.
	const n = 200_000
	adj := make([][]gEdge, n)
	for i := range adj {
		adj[i] = []gEdge{{to: int32((i + 1) % n), kind: kWW}}
	}
	comp, k := tarjan(adj)
	if k != 1 || comp[0] != 0 || comp[n-1] != 0 {
		t.Fatalf("ring: %d components", k)
	}
	adj[n-1] = nil // now a path: no cycle
	if _, k := tarjan(adj); k != 0 {
		t.Fatalf("path: %d components", k)
	}
}
