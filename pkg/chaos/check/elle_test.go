package check

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// tx builds a committed txn; all txns built this way are mutually concurrent
// (same wide interval), so realtime/process order adds nothing unless at()
// is used.
func tx(mops ...MicroOp) Op { return Op{Type: OK, Call: 0, Return: 1 << 40, Txn: mops} }

func at(op Op, proc int, call, ret int64) Op {
	op.Process, op.Call, op.Return = proc, call, ret
	return op
}

func typ(op Op, t OpType) Op { op.Type = t; return op }

func hist(ops ...Op) History {
	for i := range ops {
		ops[i].Index = i
	}
	return ops
}

func r(k string, vs ...int) MicroOp { return ReadList(k, vs) }
func a(k string, v int) MicroOp     { return Append(k, v) }

type elleCase struct {
	name  string
	h     History
	opts  Opts
	types []AnomalyType // exact set of anomaly types expected
	si    bool          // expected validity under SI
	ser   bool          // expected validity under serializable
}

func elleCases() []elleCase {
	rt := Opts{Realtime: true}
	return []elleCase{
		{name: "empty", h: hist(), si: true, ser: true},
		{name: "serial", opts: Opts{Realtime: true, Process: true}, si: true, ser: true, h: hist(
			at(tx(r("x"), a("x", 1)), 0, 0, 1),
			at(tx(r("x", 1), a("x", 2), a("y", 3)), 1, 2, 3),
			at(tx(r("x", 1, 2), r("y", 3)), 0, 4, 5),
			at(tx(a("y", 4)), 1, 6, 7),
			at(tx(r("y", 3, 4), r("z")), 0, 8, 9),
		)},
		{name: "concurrent-valid", opts: rt, si: true, ser: true, h: hist(
			at(tx(a("x", 1)), 0, 0, 10),
			at(tx(a("x", 2)), 1, 1, 9),
			at(tx(r("x", 2)), 2, 2, 8),
			at(tx(r("x", 2, 1)), 3, 11, 12),
			at(tx(r("x"), r("y")), 4, 0, 3),
		)},
		{name: "read-own-writes", si: true, ser: true, h: hist(
			tx(r("x"), a("x", 1), r("x", 1), a("x", 2), r("x", 1, 2)),
			tx(r("x", 1, 2)),
			tx(a("y", 5), a("y", 6), r("y", 5, 6)),
		)},
		{name: "G0", types: []AnomalyType{G0}, h: hist(
			tx(a("x", 1), a("y", 2)),
			tx(a("x", 3), a("y", 4)),
			tx(r("x", 1, 3), r("y", 4, 2)),
		)},
		{name: "G1a", types: []AnomalyType{G1a}, h: hist(
			typ(tx(a("x", 1)), Fail),
			tx(r("x", 1)),
		)},
		{name: "G1b", types: []AnomalyType{G1b}, h: hist(
			tx(a("x", 1), a("x", 2)),
			tx(r("x", 1)),
			tx(r("x", 1, 2)),
		)},
		{name: "G1c", types: []AnomalyType{G1c}, h: hist(
			tx(a("x", 1), r("y", 2)),
			tx(a("y", 2), r("x", 1)),
		)},
		{name: "G-single", types: []AnomalyType{GSingle}, h: hist(
			tx(r("x"), r("y", 2)),
			tx(a("x", 1), a("y", 2)),
			tx(r("x", 1)),
		)},
		{name: "G-single-unobserved-append", types: []AnomalyType{GSingle}, h: hist(
			tx(r("x"), r("y", 2)),
			tx(a("x", 1), a("y", 2)),
		)},
		{name: "G2-item-write-skew", types: []AnomalyType{G2Item}, si: true, h: hist(
			tx(r("x"), r("y"), a("x", 1)),
			tx(r("x"), r("y"), a("y", 2)),
			tx(r("x", 1), r("y", 2)),
		)},
		{name: "G2-item-three-txns", types: []AnomalyType{G2Item}, si: true, h: hist(
			// T0 -rw-> T1 -rw-> T2 -wr-> T0
			tx(r("x"), r("z", 3)),
			tx(a("x", 1), r("y")),
			tx(a("y", 2), a("z", 3)),
		)},
		{name: "G-nonadjacent", types: []AnomalyType{GNonadjacent}, h: hist(
			// T0 -rw-> T1 -wr-> T2 -rw-> T3 -wr-> T0
			tx(r("a"), r("d", 4)),
			tx(a("a", 1), a("b", 2)),
			tx(r("b", 2), r("c")),
			tx(a("c", 3), a("d", 4)),
		)},
		{name: "lost-update", types: []AnomalyType{GSingle, LostUpdate}, h: hist(
			tx(r("x"), a("x", 1)),
			tx(r("x"), a("x", 2)),
			tx(r("x", 1, 2)),
		)},
		{name: "duplicate-elements", types: []AnomalyType{DuplicateElems}, h: hist(
			tx(a("x", 1)),
			tx(r("x", 1, 1)),
		)},
		{name: "internal-missing-own-append", types: []AnomalyType{Internal}, h: hist(
			tx(a("x", 1), r("x")),
		)},
		{name: "internal-unrepeatable", types: []AnomalyType{Internal}, h: hist(
			tx(a("x", 5)),
			tx(r("x", 5), a("x", 1), r("x", 5)),
		)},
		{name: "garbage-read", types: []AnomalyType{GarbageRead}, h: hist(
			tx(r("x", 99)),
		)},
		{name: "incompatible-order", types: []AnomalyType{Incompatible}, h: hist(
			tx(a("x", 1)),
			tx(a("x", 2)),
			tx(r("x", 1, 2)),
			tx(r("x", 2, 1)),
		)},
		{name: "invalid-duplicate-append", types: []AnomalyType{InvalidHistory}, h: hist(
			tx(a("x", 1)),
			tx(a("x", 1)),
		)},
		{name: "invalid-register-op", types: []AnomalyType{InvalidHistory}, h: hist(
			tx(Write("x", 1)),
		)},
		// Indeterminate txns: their writes count when observed...
		{name: "info-observed", si: true, ser: true, h: hist(
			typ(tx(a("x", 1)), Info),
			tx(r("x", 1)),
		)},
		// ...and are ignored otherwise, also when never completed.
		{name: "info-unobserved", opts: rt, si: true, ser: true, h: hist(
			typ(at(tx(a("x", 1)), 0, 0, 0), Info),
			typ(at(tx(a("x", 2)), 1, 1, 0), Invoke),
			at(tx(r("x")), 2, 10, 20),
		)},
		// An indeterminate txn may take effect long after it was invoked.
		{name: "info-commits-late", opts: rt, si: true, ser: true, h: hist(
			typ(at(tx(a("x", 1)), 0, 0, 0), Info),
			at(tx(r("x")), 1, 10, 20),
			at(tx(r("x", 1)), 1, 30, 40),
		)},
		// An observed indeterminate txn takes part in cycles.
		{name: "info-in-G0", types: []AnomalyType{G0}, h: hist(
			typ(tx(a("x", 1), a("y", 2)), Info),
			tx(a("x", 3), a("y", 4)),
			tx(r("x", 1, 3), r("y", 4, 2)),
		)},
		// ...but its reads are not observations.
		{name: "info-reads-ignored", si: true, ser: true, h: hist(
			typ(tx(a("x", 1), r("y", 2), r("q", 99)), Info),
			tx(a("y", 2), r("x", 1)),
		)},
		// A failed txn's reads are not observations.
		{name: "failed-reads-ignored", si: true, ser: true, h: hist(
			typ(tx(r("x", 99), r("x", 1, 1)), Fail),
			tx(a("x", 1)),
		)},
		// Stale read: only wrong once realtime order is considered.
		{name: "stale-read-no-realtime", si: true, ser: true, h: hist(
			at(tx(a("x", 1)), 0, 0, 10),
			at(tx(r("x")), 1, 20, 30),
			at(tx(r("x", 1)), 2, 40, 50),
		)},
		{name: "stale-read-realtime", opts: rt, types: []AnomalyType{GSingle + realtimeSuffix}, h: hist(
			at(tx(a("x", 1)), 0, 0, 10),
			at(tx(r("x")), 1, 20, 30),
			at(tx(r("x", 1)), 2, 40, 50),
		)},
		{name: "stale-read-process", opts: Opts{Process: true}, types: []AnomalyType{GSingle + processSuffix}, h: hist(
			at(tx(a("x", 1)), 7, 0, 10),
			at(tx(r("x")), 7, 20, 30),
			at(tx(r("x", 1)), 2, 40, 50),
		)},
		// Touching intervals are concurrent, not ordered.
		{name: "touching-intervals", opts: rt, si: true, ser: true, h: hist(
			at(tx(a("x", 1)), 0, 0, 10),
			at(tx(r("x")), 1, 10, 30),
			at(tx(r("x", 1)), 2, 40, 50),
		)},
		// An acknowledged append that a later read does not contain.
		{name: "lost-acked-write", opts: rt, types: []AnomalyType{GSingle + realtimeSuffix}, h: hist(
			at(tx(a("x", 1)), 0, 0, 10),
			at(tx(r("x")), 1, 20, 30),
		)},
		{name: "G0-realtime", opts: rt, types: []AnomalyType{G0 + realtimeSuffix}, h: hist(
			at(tx(a("x", 1)), 0, 0, 10),
			at(tx(a("x", 2)), 1, 20, 30),
			at(tx(r("x", 2, 1)), 2, 40, 50),
		)},
		// Write skew stays allowed under strong SI.
		{name: "G2-item-with-realtime", opts: rt, types: []AnomalyType{G2Item}, si: true, h: hist(
			at(tx(r("x"), r("y"), a("x", 1)), 0, 0, 10),
			at(tx(r("x"), r("y"), a("y", 2)), 1, 1, 11),
			at(tx(r("x", 1), r("y", 2)), 2, 20, 30),
		)},
	}
}

func TestListAppendAnomalies(t *testing.T) {
	for _, tc := range elleCases() {
		t.Run(tc.name, func(t *testing.T) {
			si := CheckSI(tc.h, tc.opts)
			ser := CheckSerializable(tc.h, tc.opts)
			want := tc.types
			if want == nil {
				want = []AnomalyType{}
			}
			if got := si.Types(); !reflect.DeepEqual(got, want) {
				t.Errorf("anomaly types = %v, want %v\n%s", got, want, si)
			}
			if !reflect.DeepEqual(si.Types(), ser.Types()) {
				t.Errorf("SI and serializable disagree on findings: %v vs %v", si.Types(), ser.Types())
			}
			if si.Valid != tc.si {
				t.Errorf("SI valid = %v, want %v\n%s", si.Valid, tc.si, si)
			}
			if ser.Valid != tc.ser {
				t.Errorf("serializable valid = %v, want %v\n%s", ser.Valid, tc.ser, ser)
			}
			for _, res := range []Result{si, ser} {
				checkAnomalyShape(t, tc.h, res)
			}
		})
	}
}

// checkAnomalyShape verifies anomalies are well formed: txn ids in range,
// explanations present, cycles closed and consistent with Txns.
func checkAnomalyShape(t *testing.T, h History, res Result) {
	t.Helper()
	for _, an := range res.Anomalies {
		if an.Explanation == "" || len(an.Txns) == 0 {
			t.Errorf("anomaly %s lacks txns/explanation: %+v", an.Type, an)
		}
		for _, x := range an.Txns {
			if x < 0 || x >= len(h) {
				t.Errorf("anomaly %s names txn %d outside history", an.Type, x)
			}
		}
		for i, s := range an.Cycle {
			next := an.Cycle[(i+1)%len(an.Cycle)]
			if s.To != next.From || s.From != an.Txns[i] || s.Why == "" {
				t.Errorf("anomaly %s has a malformed cycle: %+v", an.Type, an.Cycle)
			}
		}
		if an.Forbidden != (res.Level == Serializable.String() || an.Type.Base() != G2Item) {
			t.Errorf("anomaly %s: Forbidden=%v at level %s", an.Type, an.Forbidden, res.Level)
		}
	}
}

func TestResultHelpers(t *testing.T) {
	h := hist(
		tx(r("x"), r("y"), a("x", 1)),
		tx(r("x"), r("y"), a("y", 2)),
		tx(r("x", 1), r("y", 2)),
		tx(r("q", 77)),
	)
	res := CheckSI(h, Opts{})
	if res.Valid || !res.Has(G2Item) || !res.Has(GarbageRead) || res.Has(G0) || !res.HasBase(G2Item) {
		t.Fatalf("unexpected result:\n%s", res)
	}
	if got := res.ForbiddenTypes(); !reflect.DeepEqual(got, []AnomalyType{GarbageRead}) {
		t.Fatalf("forbidden types = %v", got)
	}
	if res.Txns != 4 || res.OKTxns != 4 || res.Edges == 0 {
		t.Fatalf("bad stats: %+v", res)
	}
	s := res.String()
	if !strings.Contains(s, "[allowed] G2-item") || !strings.Contains(s, "[FORBIDDEN] garbage-read") {
		t.Fatalf("report:\n%s", s)
	}
	if (GSingle+realtimeSuffix).Base() != GSingle || (G0+processSuffix).Base() != G0 {
		t.Fatal("Base() broken")
	}
	if SnapshotIsolation.Forbids(G2Item) || !SnapshotIsolation.Forbids(GNonadjacent) || !Serializable.Forbids(G2Item) {
		t.Fatal("Forbids() broken")
	}
}

func TestMaxPerType(t *testing.T) {
	var ops []Op
	for i := 0; i < 20; i++ {
		ops = append(ops, tx(r(fmt.Sprintf("k%d", i), 1000+i)))
	}
	res := CheckSI(hist(ops...), Opts{MaxPerType: 3})
	if res.Counts[GarbageRead] != 20 || len(res.Anomalies) != 3 || res.Valid {
		t.Fatalf("counts=%v kept=%d", res.Counts, len(res.Anomalies))
	}
}

// The checker must not modify the history it is given.
func TestCheckerDoesNotMutateHistory(t *testing.T) {
	backing := make([]int, 1, 8) // spare capacity: an append would write into it
	backing[0] = 1
	h := hist(
		tx(a("x", 1)),
		tx(ReadList("x", backing), a("x", 2), r("x", 1, 2)),
	)
	CheckSerializable(h, Opts{Realtime: true, Process: true})
	if got := backing[:2]; got[1] != 0 {
		t.Fatalf("checker wrote into the history's read result: %v", got)
	}
}
