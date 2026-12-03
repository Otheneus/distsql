package exec

import (
	"encoding/binary"
	"math"
	"sort"
	"strings"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Filter keeps the rows for which Pred is true.
type Filter struct {
	Input Operator
	Pred  Expr
}

func (f *Filter) Next(ctx *Ctx) (*Batch, error) {
	for {
		b, err := f.Input.Next(ctx)
		if err != nil || b == nil {
			return nil, err
		}
		v, err := f.Pred.Eval(ctx, b)
		if err != nil {
			return nil, err
		}
		if v.T.Phys() != types.PhysBool {
			continue // untyped NULL predicate
		}
		sel := make([]int, 0, b.N)
		for i := 0; i < b.N; i++ {
			if v.Bool[i] && !v.Nulls.Get(i) {
				sel = append(sel, i)
			}
		}
		if len(sel) == b.N {
			return b, nil
		}
		if len(sel) > 0 {
			return b.Gather(sel), nil
		}
	}
}

// Project computes expressions over its input.
type Project struct {
	Input Operator
	Exprs []Expr
}

func (p *Project) Next(ctx *Ctx) (*Batch, error) {
	b, err := p.Input.Next(ctx)
	if err != nil || b == nil {
		return nil, err
	}
	out := &Batch{N: b.N, Cols: make([]*Vec, len(p.Exprs))}
	for i, e := range p.Exprs {
		if out.Cols[i], err = e.Eval(ctx, b); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Values produces constant rows.
type Values struct {
	Rows  [][]Expr
	Types []types.T
	done  bool
}

func (v *Values) Next(ctx *Ctx) (*Batch, error) {
	if v.done {
		return nil, nil
	}
	v.done = true
	out := NewBatch(v.Types, len(v.Rows))
	one := &Batch{N: 1}
	for _, r := range v.Rows {
		for i, e := range r {
			x, err := e.Eval(ctx, one)
			if err != nil {
				return nil, err
			}
			out.Cols[i].Append(x.Get(0))
		}
		out.N++
	}
	return out, nil
}

// Limit applies OFFSET / LIMIT (Limit < 0: no limit).
type Limit struct {
	Input  Operator
	Limit  int64
	Offset int64
	seen   int64
	out    int64
}

func (l *Limit) Next(ctx *Ctx) (*Batch, error) {
	for {
		if l.Limit >= 0 && l.out >= l.Limit {
			return nil, nil
		}
		b, err := l.Input.Next(ctx)
		if err != nil || b == nil {
			return nil, err
		}
		lo := int64(0)
		if l.seen < l.Offset {
			lo = min(l.Offset-l.seen, int64(b.N))
		}
		l.seen += int64(b.N)
		hi := int64(b.N)
		if l.Limit >= 0 {
			hi = min(hi, lo+l.Limit-l.out)
		}
		if hi <= lo {
			continue
		}
		l.out += hi - lo
		if lo == 0 && hi == int64(b.N) {
			return b, nil
		}
		sel := make([]int, 0, hi-lo)
		for i := lo; i < hi; i++ {
			sel = append(sel, int(i))
		}
		return b.Gather(sel), nil
	}
}

// Concat returns the rows of each input in turn (UNION ALL).
type Concat struct {
	Inputs []Operator
	i      int
}

func (c *Concat) Next(ctx *Ctx) (*Batch, error) {
	for c.i < len(c.Inputs) {
		b, err := c.Inputs[c.i].Next(ctx)
		if err != nil {
			return nil, err
		}
		if b != nil {
			return b, nil
		}
		c.i++
	}
	return nil, nil
}

// appendKey appends a self-delimiting encoding of row i of v, used as hash
// table keys (join, group by, distinct, set operations).
func appendKey(buf []byte, v *Vec, i int) []byte {
	if v.IsNull(i) {
		return append(buf, 0)
	}
	switch v.T.Phys() {
	case types.PhysI64:
		buf = append(buf, 1)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(v.I64[i]))
	case types.PhysF64:
		f := v.F64[i]
		if f == 0 {
			f = 0 // -0 == +0
		}
		buf = append(buf, 1)
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(f))
	case types.PhysStr:
		buf = append(buf, 1)
		buf = binary.AppendUvarint(buf, uint64(len(v.Str[i])))
		buf = append(buf, v.Str[i]...)
	case types.PhysBool:
		if v.Bool[i] {
			buf = append(buf, 2)
		} else {
			buf = append(buf, 1)
		}
	}
	return buf
}

func concatBatches(ts []types.T, bs []*Batch) *Batch {
	n := 0
	for _, b := range bs {
		n += b.N
	}
	out := NewBatch(ts, n)
	for _, b := range bs {
		for c, v := range b.Cols {
			o := out.Cols[c]
			for i := 0; i < b.N; i++ {
				o.AppendFrom(v, i)
			}
		}
		out.N += b.N
	}
	return out
}

func evalAll(ctx *Ctx, es []Expr, b *Batch) ([]*Vec, error) {
	vs := make([]*Vec, len(es))
	for i, e := range es {
		v, err := e.Eval(ctx, b)
		if err != nil {
			return nil, err
		}
		vs[i] = v
	}
	return vs, nil
}

type JoinKind int

const (
	InnerJoin JoinKind = iota
	LeftOuterJoin
	RightOuterJoin
	FullOuterJoin
)

func (k JoinKind) String() string {
	return [...]string{"inner", "left outer", "right outer", "full outer"}[k]
}

// HashJoin builds a hash table on its Right input and probes it with Left.
// Output columns are Left's followed by Right's. With no keys it is a cross
// (nested loop) join.
type HashJoin struct {
	Left, Right         Operator
	LeftKeys, RightKeys []Expr
	On                  Expr // residual over left ++ right columns
	Kind                JoinKind
	LeftT, RightT       []types.T

	built   bool
	build   *Batch
	head    map[string]int32
	next    []int32
	matched []bool
	drained bool
}

func (j *HashJoin) buildTable(ctx *Ctx) error {
	bs, err := Drain(ctx, j.Right)
	if err != nil {
		return err
	}
	j.build = concatBatches(j.RightT, bs)
	n := j.build.N
	j.head = make(map[string]int32, n)
	j.next = make([]int32, n)
	j.matched = make([]bool, n)
	keys, err := evalAll(ctx, j.RightKeys, j.build)
	if err != nil {
		return err
	}
	var buf []byte
rows:
	for i := n - 1; i >= 0; i-- { // reverse so chains run in build order
		buf = buf[:0]
		for _, k := range keys {
			if k.IsNull(i) {
				j.next[i] = -1
				continue rows
			}
			buf = appendKey(buf, k, i)
		}
		if h, ok := j.head[string(buf)]; ok {
			j.next[i] = h
		} else {
			j.next[i] = -1
		}
		j.head[string(buf)] = int32(i)
	}
	j.built = true
	return nil
}

func (j *HashJoin) Next(ctx *Ctx) (*Batch, error) {
	if !j.built {
		if err := j.buildTable(ctx); err != nil {
			return nil, err
		}
	}
	for !j.drained {
		in, err := j.Left.Next(ctx)
		if err != nil {
			return nil, err
		}
		if in == nil {
			j.drained = true
			break
		}
		if j.build.N == 0 && j.Kind == InnerJoin {
			continue
		}
		keys, err := evalAll(ctx, j.LeftKeys, in)
		if err != nil {
			return nil, err
		}
		var li, ri []int
		var buf []byte
	rows:
		for i := 0; i < in.N; i++ {
			buf = buf[:0]
			for _, k := range keys {
				if k.IsNull(i) {
					continue rows
				}
				buf = appendKey(buf, k, i)
			}
			h, ok := j.head[string(buf)]
			if !ok {
				continue
			}
			for r := h; r >= 0; r = j.next[r] {
				li = append(li, i)
				ri = append(ri, int(r))
			}
		}
		if ri == nil {
			ri = []int{}
		}
		outer := j.Kind == LeftOuterJoin || j.Kind == FullOuterJoin
		out, err := joinOutput(ctx, in, j.build, li, ri, j.On, outer, j.matched)
		if err != nil {
			return nil, err
		}
		if out.N > 0 {
			return out, nil
		}
	}
	if j.Kind == RightOuterJoin || j.Kind == FullOuterJoin {
		var sel []int
		for i, m := range j.matched {
			if !m {
				sel = append(sel, i)
			}
		}
		j.matched = nil
		if len(sel) > 0 {
			out := &Batch{N: len(sel)}
			for _, t := range j.LeftT {
				v := NewVec(t, len(sel))
				for range sel {
					v.AppendNull()
				}
				out.Cols = append(out.Cols, v)
			}
			for _, c := range j.build.Cols {
				out.Cols = append(out.Cols, c.Gather(sel))
			}
			return out, nil
		}
	}
	return nil, nil
}

// Distinct removes duplicate rows, emitting first occurrences in input order.
type Distinct struct {
	Input Operator
	seen  map[string]struct{}
}

func (d *Distinct) Next(ctx *Ctx) (*Batch, error) {
	if d.seen == nil {
		d.seen = map[string]struct{}{}
	}
	for {
		b, err := d.Input.Next(ctx)
		if err != nil || b == nil {
			return nil, err
		}
		var sel []int
		var buf []byte
		for i := 0; i < b.N; i++ {
			buf = buf[:0]
			for _, c := range b.Cols {
				buf = appendKey(buf, c, i)
			}
			if _, ok := d.seen[string(buf)]; !ok {
				d.seen[string(buf)] = struct{}{}
				sel = append(sel, i)
			}
		}
		if len(sel) == b.N {
			return b, nil
		}
		if len(sel) > 0 {
			return b.Gather(sel), nil
		}
	}
}

// HashSetOp implements INTERSECT [ALL] and EXCEPT [ALL].
type HashSetOp struct {
	Left, Right Operator
	Except      bool
	All         bool
	counts      map[string]int
	emitted     map[string]struct{}
}

func (s *HashSetOp) Next(ctx *Ctx) (*Batch, error) {
	if s.counts == nil {
		s.counts = map[string]int{}
		s.emitted = map[string]struct{}{}
		bs, err := Drain(ctx, s.Right)
		if err != nil {
			return nil, err
		}
		var buf []byte
		for _, b := range bs {
			for i := 0; i < b.N; i++ {
				buf = buf[:0]
				for _, c := range b.Cols {
					buf = appendKey(buf, c, i)
				}
				s.counts[string(buf)]++
			}
		}
	}
	for {
		b, err := s.Left.Next(ctx)
		if err != nil || b == nil {
			return nil, err
		}
		var sel []int
		var buf []byte
		for i := 0; i < b.N; i++ {
			buf = buf[:0]
			for _, c := range b.Cols {
				buf = appendKey(buf, c, i)
			}
			k := string(buf)
			n := s.counts[k]
			keep := false
			if s.All {
				// EXCEPT ALL: emit left occurrences beyond the right count;
				// INTERSECT ALL: emit up to the right count.
				if n > 0 {
					s.counts[k] = n - 1
				}
				keep = (n > 0) != s.Except
			} else if _, dup := s.emitted[k]; !dup {
				keep = (n > 0) != s.Except
				s.emitted[k] = struct{}{}
			}
			if keep {
				sel = append(sel, i)
			}
		}
		if len(sel) > 0 {
			return b.Gather(sel), nil
		}
	}
}

// SortKey orders by input column Idx.
type SortKey struct {
	Idx        int
	Desc       bool
	NullsFirst bool
}

func compareRows(b *Batch, keys []SortKey, x, y int) int {
	for _, k := range keys {
		v := b.Cols[k.Idx]
		xn, yn := v.IsNull(x), v.IsNull(y)
		if xn || yn {
			if xn && yn {
				continue
			}
			if xn == k.NullsFirst {
				return -1
			}
			return 1
		}
		c := 0
		switch v.T.Phys() {
		case types.PhysI64:
			a, b := v.I64[x], v.I64[y]
			if a < b {
				c = -1
			} else if a > b {
				c = 1
			}
		case types.PhysF64:
			c = types.Compare(v.F64[x], v.F64[y])
		case types.PhysStr:
			c = strings.Compare(v.Str[x], v.Str[y])
		case types.PhysBool:
			c = int(b2i(v.Bool[x])) - int(b2i(v.Bool[y]))
		}
		if c != 0 {
			if k.Desc {
				return -c
			}
			return c
		}
	}
	return 0
}

// Sort materializes and sorts its input. With TopK > 0 only the first TopK
// rows are kept (ORDER BY ... LIMIT), using bounded memory.
type Sort struct {
	Input Operator
	Keys  []SortKey
	Types []types.T
	TopK  int64
	out   *Batch
	pos   int
	done  bool
}

func (s *Sort) sortBatch(b *Batch) *Batch {
	idx := make([]int, b.N)
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(x, y int) bool { return compareRows(b, s.Keys, idx[x], idx[y]) < 0 })
	if s.TopK > 0 && int64(len(idx)) > s.TopK {
		idx = idx[:s.TopK]
	}
	return b.Gather(idx)
}

func (s *Sort) Next(ctx *Ctx) (*Batch, error) {
	if !s.done {
		s.done = true
		var acc []*Batch
		n := 0
		for {
			b, err := s.Input.Next(ctx)
			if err != nil {
				return nil, err
			}
			if b == nil {
				break
			}
			acc = append(acc, b)
			n += b.N
			if s.TopK > 0 && int64(n) > 2*s.TopK+4*BatchSize {
				t := s.sortBatch(concatBatches(s.Types, acc))
				acc, n = []*Batch{t}, t.N
			}
		}
		s.out = s.sortBatch(concatBatches(s.Types, acc))
	}
	if s.pos >= s.out.N {
		return nil, nil
	}
	if s.pos == 0 && s.out.N <= BatchSize {
		s.pos = s.out.N
		return s.out, nil
	}
	end := min(s.pos+BatchSize, s.out.N)
	sel := make([]int, 0, end-s.pos)
	for i := s.pos; i < end; i++ {
		sel = append(sel, i)
	}
	s.pos = end
	return s.out.Gather(sel), nil
}

// AggSpec is one aggregate function.
type AggSpec struct {
	Fn       string // count, count_rows, sum, avg, min, max, bool_and, bool_or
	Arg      Expr   // nil for count_rows
	Distinct bool
	T        types.T // result type
}

type aggState struct {
	count int64
	sumI  int64
	sumF  float64
	val   types.Datum
	seen  map[string]struct{}
}

// HashAgg groups by GroupBy and computes Aggs. Output: group columns, then
// aggregates. Groups are emitted in first-seen order. Scalar (no GROUP BY)
// aggregation yields one row even for empty input.
type HashAgg struct {
	Input   Operator
	GroupBy []Expr
	Aggs    []AggSpec
	Scalar  bool
	done    bool
	out     *Batch
	pos     int
}

func (a *HashAgg) Next(ctx *Ctx) (*Batch, error) {
	if !a.done {
		a.done = true
		if err := a.run(ctx); err != nil {
			return nil, err
		}
	}
	if a.pos >= a.out.N {
		return nil, nil
	}
	end := min(a.pos+BatchSize, a.out.N)
	if a.pos == 0 && end == a.out.N {
		a.pos = end
		return a.out, nil
	}
	sel := make([]int, 0, end-a.pos)
	for i := a.pos; i < end; i++ {
		sel = append(sel, i)
	}
	a.pos = end
	return a.out.Gather(sel), nil
}

func (a *HashAgg) run(ctx *Ctx) error {
	groups := map[string]int{}
	gts := make([]types.T, len(a.GroupBy))
	for i, g := range a.GroupBy {
		gts[i] = g.Type()
	}
	keys := NewBatch(gts, 0)
	states := make([][]aggState, len(a.Aggs))
	newGroup := func() int {
		g := keys.N
		keys.N++
		for i := range states {
			states[i] = append(states[i], aggState{})
		}
		return g
	}
	if a.Scalar {
		newGroup()
	}
	var buf []byte
	for {
		b, err := a.Input.Next(ctx)
		if err != nil {
			return err
		}
		if b == nil {
			break
		}
		gv, err := evalAll(ctx, a.GroupBy, b)
		if err != nil {
			return err
		}
		gidx := make([]int, b.N)
		if !a.Scalar {
			for i := 0; i < b.N; i++ {
				buf = buf[:0]
				for _, v := range gv {
					buf = appendKey(buf, v, i)
				}
				g, ok := groups[string(buf)]
				if !ok {
					for c, v := range gv {
						keys.Cols[c].AppendFrom(v, i)
					}
					g = newGroup()
					groups[string(buf)] = g
				}
				gidx[i] = g
			}
		}
		for ai := range a.Aggs {
			sp := &a.Aggs[ai]
			st := states[ai]
			if sp.Arg == nil {
				for _, g := range gidx {
					st[g].count++
				}
				continue
			}
			v, err := sp.Arg.Eval(ctx, b)
			if err != nil {
				return err
			}
			ph := v.T.Phys()
			for i, g := range gidx {
				if v.IsNull(i) {
					continue
				}
				s := &st[g]
				if sp.Distinct {
					buf = appendKey(buf[:0], v, i)
					if s.seen == nil {
						s.seen = map[string]struct{}{}
					}
					if _, dup := s.seen[string(buf)]; dup {
						continue
					}
					s.seen[string(buf)] = struct{}{}
				}
				s.count++
				switch sp.Fn {
				case "sum", "avg":
					if ph == types.PhysI64 {
						x := v.I64[i]
						sum := s.sumI + x
						if (sum > s.sumI) != (x > 0) && x != 0 {
							if sp.Fn == "sum" {
								return pgerr.New(pgerr.NumericValueOutOfRange, "bigint out of range")
							}
						}
						s.sumI = sum
						s.sumF += float64(x)
					} else {
						s.sumF += v.F64[i]
					}
				case "min", "max":
					d := v.Get(i)
					if s.val == nil {
						s.val = d
					} else if c := types.Compare(d, s.val); (sp.Fn == "min" && c < 0) || (sp.Fn == "max" && c > 0) {
						s.val = d
					}
				case "bool_and":
					if s.val == nil {
						s.val = true
					}
					s.val = s.val.(bool) && v.Bool[i]
				case "bool_or":
					if s.val == nil {
						s.val = false
					}
					s.val = s.val.(bool) || v.Bool[i]
				}
			}
		}
	}
	out := &Batch{N: keys.N, Cols: keys.Cols}
	for ai, sp := range a.Aggs {
		v := NewVec(sp.T, keys.N)
		for g := 0; g < keys.N; g++ {
			s := &states[ai][g]
			switch sp.Fn {
			case "count", "count_rows":
				v.Append(s.count)
			case "sum":
				if s.count == 0 {
					v.AppendNull()
				} else if sp.T.Phys() == types.PhysI64 {
					v.Append(s.sumI)
				} else {
					v.Append(s.sumF)
				}
			case "avg":
				if s.count == 0 {
					v.AppendNull()
				} else {
					v.Append(s.sumF / float64(s.count))
				}
			default:
				v.Append(s.val)
			}
		}
		out.Cols = append(out.Cols, v)
	}
	a.out = out
	return nil
}
