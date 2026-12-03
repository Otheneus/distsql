package exec

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

type source struct {
	bs []*Batch
	i  int
}

func (s *source) Next(*Ctx) (*Batch, error) {
	if s.i >= len(s.bs) {
		return nil, nil
	}
	s.i++
	return s.bs[s.i-1], nil
}

func src(ts []types.T, rows ...[]types.Datum) *source {
	// split into two batches to exercise batch boundaries
	h := len(rows) / 2
	return &source{bs: []*Batch{BatchFromRows(ts, rows[:h]), BatchFromRows(ts, rows[h:])}}
}

func dump(t *testing.T, op Operator) string {
	t.Helper()
	bs, err := Drain(&Ctx{Context: context.Background()}, op)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, b := range bs {
		for i := 0; i < b.N; i++ {
			out = append(out, strings.Trim(fmt.Sprint(b.Row(i)), "[]"))
		}
	}
	return strings.Join(out, "; ")
}

var (
	it  = []types.T{types.TInt8, types.TString}
	col = func(i int, t types.T) Expr { return &Col{Idx: i, T: t} }
)

func left() *source {
	return src(it, []types.Datum{int64(1), "a"}, []types.Datum{int64(2), "b"}, []types.Datum{nil, "n"}, []types.Datum{int64(2), "c"})
}
func right() *source {
	return src(it, []types.Datum{int64(2), "x"}, []types.Datum{int64(3), "y"}, []types.Datum{nil, "z"}, []types.Datum{int64(2), "w"})
}

func TestHashJoinKinds(t *testing.T) {
	for kind, want := range map[JoinKind]string{
		InnerJoin:      "2 b 2 x; 2 b 2 w; 2 c 2 x; 2 c 2 w",
		LeftOuterJoin:  "1 a <nil> <nil>; 2 b 2 x; 2 b 2 w; <nil> n <nil> <nil>; 2 c 2 x; 2 c 2 w",
		RightOuterJoin: "2 b 2 x; 2 b 2 w; 2 c 2 x; 2 c 2 w; <nil> <nil> 3 y; <nil> <nil> <nil> z",
		FullOuterJoin:  "1 a <nil> <nil>; 2 b 2 x; 2 b 2 w; <nil> n <nil> <nil>; 2 c 2 x; 2 c 2 w; <nil> <nil> 3 y; <nil> <nil> <nil> z",
	} {
		j := &HashJoin{Left: left(), Right: right(), Kind: kind, LeftT: it, RightT: it,
			LeftKeys: []Expr{col(0, types.TInt8)}, RightKeys: []Expr{col(0, types.TInt8)}}
		if got := dump(t, j); got != want {
			t.Errorf("%s join:\n got %s\nwant %s", kind, got, want)
		}
	}
	// residual ON condition: r.s <> 'x'; unmatched left rows stay in a left join
	on := &Cmp{Op: ast.OpNe, L: col(3, types.TString), R: &Const{T: types.TString, Val: "x"}}
	j := &HashJoin{Left: left(), Right: right(), Kind: LeftOuterJoin, LeftT: it, RightT: it, On: on,
		LeftKeys: []Expr{col(0, types.TInt8)}, RightKeys: []Expr{col(0, types.TInt8)}}
	if got, want := dump(t, j), "1 a <nil> <nil>; 2 b 2 w; <nil> n <nil> <nil>; 2 c 2 w"; got != want {
		t.Errorf("left join with residual:\n got %s\nwant %s", got, want)
	}
}

func TestAggSortLimit(t *testing.T) {
	agg := &HashAgg{Input: left(), GroupBy: []Expr{col(0, types.TInt8)}, Aggs: []AggSpec{
		{Fn: "count_rows", T: types.TInt8},
		{Fn: "max", Arg: col(1, types.TString), T: types.TString},
		{Fn: "count", Arg: col(0, types.TInt8), Distinct: true, T: types.TInt8},
		{Fn: "sum", Arg: col(0, types.TInt8), T: types.TInt8},
	}}
	if got, want := dump(t, agg), "1 1 a 1 1; 2 2 c 1 4; <nil> 1 n 0 <nil>"; got != want {
		t.Errorf("agg: got %s want %s", got, want)
	}
	empty := &HashAgg{Input: &source{}, Scalar: true, Aggs: []AggSpec{{Fn: "count_rows", T: types.TInt8}, {Fn: "sum", Arg: col(0, types.TInt8), T: types.TInt8}}}
	if got := dump(t, empty); got != "0 <nil>" {
		t.Errorf("scalar agg on empty input: %s", got)
	}
	keys := []SortKey{{Idx: 0, Desc: true}, {Idx: 1}}
	if got, want := dump(t, &Sort{Input: left(), Keys: keys, Types: it}), "2 b; 2 c; 1 a; <nil> n"; got != want {
		t.Errorf("sort: got %s want %s", got, want)
	}
	if got, want := dump(t, &Sort{Input: left(), Keys: keys, Types: it, TopK: 2}), "2 b; 2 c"; got != want {
		t.Errorf("top-k: got %s want %s", got, want)
	}
	if got, want := dump(t, &Limit{Input: left(), Limit: 2, Offset: 1}), "2 b; <nil> n"; got != want {
		t.Errorf("limit: got %s want %s", got, want)
	}
	// three-valued logic: NULL OR true = true, NULL AND true = NULL (filtered)
	isNull := &IsNull{E: col(0, types.TInt8)}
	gt1 := &Cmp{Op: ast.OpGt, L: col(0, types.TInt8), R: &Const{T: types.TInt8, Val: int64(1)}}
	if got, want := dump(t, &Filter{Input: left(), Pred: &Logic{Or: true, L: gt1, R: isNull}}), "2 b; <nil> n; 2 c"; got != want {
		t.Errorf("filter or: got %s want %s", got, want)
	}
	if got, want := dump(t, &Filter{Input: left(), Pred: &Not{E: gt1}}), "1 a"; got != want {
		t.Errorf("filter not: got %s want %s", got, want)
	}
}
