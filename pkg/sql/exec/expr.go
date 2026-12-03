package exec

import (
	"cmp"
	"math"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Expr is a compiled scalar expression evaluated one batch at a time.
type Expr interface {
	Type() types.T
	Eval(ctx *Ctx, b *Batch) (*Vec, error)
}

// Col reads input column Idx.
type Col struct {
	Idx int
	T   types.T
}

func (e *Col) Type() types.T                       { return e.T }
func (e *Col) Eval(_ *Ctx, b *Batch) (*Vec, error) { return b.Cols[e.Idx], nil }

// Const is a literal.
type Const struct {
	T     types.T
	Val   types.Datum
	cache *Vec
}

func (e *Const) Type() types.T { return e.T }
func (e *Const) Eval(_ *Ctx, b *Batch) (*Vec, error) {
	if e.cache != nil && e.cache.n >= b.N {
		return e.cache, nil
	}
	n := max(b.N, BatchSize)
	v := NewVec(e.T, n)
	for i := 0; i < n; i++ {
		v.Append(e.Val)
	}
	e.cache = v
	return v, nil
}

func orNulls(a, b *Vec, n int, out *Vec) {
	an, bn := a.T.Phys() == types.PhysNone, b.T.Phys() == types.PhysNone
	if !an && !bn && !a.Nulls.Any() && !b.Nulls.Any() {
		return
	}
	for i := 0; i < n; i++ {
		if an || bn || a.Nulls.Get(i) || b.Nulls.Get(i) {
			out.Nulls.Set(i)
		}
	}
}

func cmpLoop[E cmp.Ordered](op ast.BinaryOp, a, b []E, out []bool) {
	switch op {
	case ast.OpEq:
		for i := range out {
			out[i] = a[i] == b[i]
		}
	case ast.OpNe:
		for i := range out {
			out[i] = a[i] != b[i]
		}
	case ast.OpLt:
		for i := range out {
			out[i] = a[i] < b[i]
		}
	case ast.OpLe:
		for i := range out {
			out[i] = a[i] <= b[i]
		}
	case ast.OpGt:
		for i := range out {
			out[i] = a[i] > b[i]
		}
	case ast.OpGe:
		for i := range out {
			out[i] = a[i] >= b[i]
		}
	}
}

func b2i(b bool) int8 {
	if b {
		return 1
	}
	return 0
}

// Cmp is a comparison (= <> < <= > >=) of two operands with the same
// physical type; NULL if either side is NULL.
type Cmp struct {
	Op   ast.BinaryOp
	L, R Expr
}

func (e *Cmp) Type() types.T { return types.TBool }
func (e *Cmp) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	l, err := e.L.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	r, err := e.R.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	n := b.N
	out := &Vec{T: types.TBool, Bool: make([]bool, n), n: n}
	orNulls(l, r, n, out)
	lp, rp := l.T.Phys(), r.T.Phys()
	if lp == types.PhysNone || rp == types.PhysNone {
		return out, nil
	}
	if lp != rp {
		return nil, pgerr.New(pgerr.InternalError, "comparison of mismatched types %s and %s", l.T, r.T)
	}
	switch lp {
	case types.PhysI64:
		cmpLoop(e.Op, l.I64[:n], r.I64[:n], out.Bool)
	case types.PhysF64:
		cmpLoop(e.Op, l.F64[:n], r.F64[:n], out.Bool)
	case types.PhysStr:
		cmpLoop(e.Op, l.Str[:n], r.Str[:n], out.Bool)
	case types.PhysBool:
		x, y := make([]int8, n), make([]int8, n)
		for i := 0; i < n; i++ {
			x[i], y[i] = b2i(l.Bool[i]), b2i(r.Bool[i])
		}
		cmpLoop(e.Op, x, y, out.Bool)
	}
	return out, nil
}

var errOverflow = pgerr.New(pgerr.NumericValueOutOfRange, "integer out of range")
var errDivZero = pgerr.New(pgerr.DivisionByZero, "division by zero")

// Arith is + - * / % ^ over int64 or float64 operands (both operands and
// the result share one physical type).
type Arith struct {
	Op   ast.BinaryOp
	L, R Expr
	T    types.T
}

func (e *Arith) Type() types.T { return e.T }
func (e *Arith) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	l, err := e.L.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	r, err := e.R.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	n := b.N
	out := &Vec{T: e.T, n: n}
	orNulls(l, r, n, out)
	nulls := out.Nulls.Any()
	if l.T.Phys() == types.PhysNone || r.T.Phys() == types.PhysNone {
		if e.T.Phys() == types.PhysI64 {
			out.I64 = make([]int64, n)
		} else {
			out.F64 = make([]float64, n)
		}
		return out, nil
	}
	if e.T.Phys() == types.PhysI64 {
		x, y := l.I64, r.I64
		o := make([]int64, n)
		out.I64 = o
		for i := 0; i < n; i++ {
			if nulls && out.Nulls.Get(i) {
				continue
			}
			a, c := x[i], y[i]
			switch e.Op {
			case ast.OpAdd:
				s := a + c
				if (s > a) != (c > 0) && c != 0 {
					return nil, errOverflow
				}
				o[i] = s
			case ast.OpSub:
				s := a - c
				if (s < a) != (c > 0) && c != 0 {
					return nil, errOverflow
				}
				o[i] = s
			case ast.OpMul:
				s := a * c
				if a != 0 && (s/a != c || (a == -1 && c == math.MinInt64)) {
					return nil, errOverflow
				}
				o[i] = s
			case ast.OpDiv:
				if c == 0 {
					return nil, errDivZero
				}
				if a == math.MinInt64 && c == -1 {
					return nil, errOverflow
				}
				o[i] = a / c
			case ast.OpMod:
				if c == 0 {
					return nil, errDivZero
				}
				if c == -1 {
					o[i] = 0
				} else {
					o[i] = a % c
				}
			}
		}
		return out, nil
	}
	x, y := l.F64, r.F64
	o := make([]float64, n)
	out.F64 = o
	for i := 0; i < n; i++ {
		if nulls && out.Nulls.Get(i) {
			continue
		}
		a, c := x[i], y[i]
		switch e.Op {
		case ast.OpAdd:
			o[i] = a + c
		case ast.OpSub:
			o[i] = a - c
		case ast.OpMul:
			o[i] = a * c
		case ast.OpDiv:
			if c == 0 {
				return nil, errDivZero
			}
			o[i] = a / c
		case ast.OpMod:
			if c == 0 {
				return nil, errDivZero
			}
			o[i] = math.Mod(a, c)
		case ast.OpPow:
			o[i] = math.Pow(a, c)
		}
	}
	return out, nil
}

// Logic is three-valued AND / OR.
type Logic struct {
	Or   bool
	L, R Expr
}

func (e *Logic) Type() types.T { return types.TBool }
func (e *Logic) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	l, err := e.L.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	r, err := e.R.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	n := b.N
	out := &Vec{T: types.TBool, Bool: make([]bool, n), n: n}
	for i := 0; i < n; i++ {
		ln, rn := l.IsNull(i), r.IsNull(i)
		lv := !ln && l.Bool[i]
		rv := !rn && r.Bool[i]
		if e.Or {
			switch {
			case lv || rv:
				out.Bool[i] = true
			case ln || rn:
				out.Nulls.Set(i)
			}
		} else {
			switch {
			case (!ln && !lv) || (!rn && !rv):
			case ln || rn:
				out.Nulls.Set(i)
			default:
				out.Bool[i] = true
			}
		}
	}
	return out, nil
}

// Not is three-valued NOT.
type Not struct{ E Expr }

func (e *Not) Type() types.T { return types.TBool }
func (e *Not) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	v, err := e.E.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	out := &Vec{T: types.TBool, Bool: make([]bool, b.N), n: b.N}
	for i := 0; i < b.N; i++ {
		if v.IsNull(i) {
			out.Nulls.Set(i)
		} else {
			out.Bool[i] = !v.Bool[i]
		}
	}
	return out, nil
}

// IsNull is IS [NOT] NULL.
type IsNull struct {
	E      Expr
	Negate bool
}

func (e *IsNull) Type() types.T { return types.TBool }
func (e *IsNull) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	v, err := e.E.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	out := &Vec{T: types.TBool, Bool: make([]bool, b.N), n: b.N}
	for i := 0; i < b.N; i++ {
		out.Bool[i] = v.IsNull(i) != e.Negate
	}
	return out, nil
}

// RowFn is a scalar function applied row by row.
type RowFn func(ctx *Ctx, args []types.Datum) (types.Datum, error)

// Func applies Fn to each row. With NullOnNull the result is NULL whenever
// any argument is NULL and Fn is not called.
type Func struct {
	T          types.T
	Args       []Expr
	Fn         RowFn
	NullOnNull bool
}

func (e *Func) Type() types.T { return e.T }
func (e *Func) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	vs := make([]*Vec, len(e.Args))
	for i, a := range e.Args {
		v, err := a.Eval(ctx, b)
		if err != nil {
			return nil, err
		}
		vs[i] = v
	}
	out := NewVec(e.T, b.N)
	args := make([]types.Datum, len(vs))
rows:
	for i := 0; i < b.N; i++ {
		for j, v := range vs {
			args[j] = v.Get(i)
			if args[j] == nil && e.NullOnNull {
				out.AppendNull()
				continue rows
			}
		}
		d, err := e.Fn(ctx, args)
		if err != nil {
			return nil, err
		}
		out.Append(d)
	}
	return out, nil
}

// Case is a searched CASE; branches are only evaluated on the rows that
// reach them.
type Case struct {
	T     types.T
	Conds []Expr
	Thens []Expr
	Else  Expr // may be nil
}

func (e *Case) Type() types.T { return e.T }
func (e *Case) Eval(ctx *Ctx, b *Batch) (*Vec, error) {
	res := make([]types.Datum, b.N)
	remaining := make([]int, b.N)
	for i := range remaining {
		remaining[i] = i
	}
	sub := b
	apply := func(x Expr, rows []int) error {
		if len(rows) == 0 {
			return nil
		}
		v, err := x.Eval(ctx, b.Gather(rows))
		if err != nil {
			return err
		}
		for k, r := range rows {
			res[r] = v.Get(k)
		}
		return nil
	}
	for k, c := range e.Conds {
		if len(remaining) == 0 {
			break
		}
		if k > 0 {
			sub = b.Gather(remaining)
		}
		cv, err := c.Eval(ctx, sub)
		if err != nil {
			return nil, err
		}
		var hit, rest []int
		for j, r := range remaining {
			if !cv.IsNull(j) && cv.Bool[j] {
				hit = append(hit, r)
			} else {
				rest = append(rest, r)
			}
		}
		if err := apply(e.Thens[k], hit); err != nil {
			return nil, err
		}
		remaining = rest
	}
	if e.Else != nil {
		if err := apply(e.Else, remaining); err != nil {
			return nil, err
		}
	}
	out := NewVec(e.T, b.N)
	for _, d := range res {
		out.Append(d)
	}
	return out, nil
}

// Custom is an expression implemented by a closure (subqueries).
type Custom struct {
	T types.T
	F func(ctx *Ctx, b *Batch) (*Vec, error)
}

func (e *Custom) Type() types.T                         { return e.T }
func (e *Custom) Eval(ctx *Ctx, b *Batch) (*Vec, error) { return e.F(ctx, b) }

// EvalRow evaluates e against a single row of datums.
func EvalRow(ctx *Ctx, e Expr, ts []types.T, row []types.Datum) (types.Datum, error) {
	b := NewBatch(ts, 1)
	b.AppendRow(row)
	v, err := e.Eval(ctx, b)
	if err != nil {
		return nil, err
	}
	return v.Get(0), nil
}

// LikeMatch implements SQL LIKE (% and _, backslash escapes).
func LikeMatch(s, pat string) bool {
	sr, pr := []rune(s), []rune(pat)
	si, pi := 0, 0
	starP, starS := -1, 0
	for si < len(sr) {
		switch {
		case pi < len(pr) && pr[pi] == '%':
			starP, starS = pi, si
			pi++
			continue
		case pi < len(pr) && pr[pi] == '_':
			si++
			pi++
			continue
		case pi < len(pr) && pr[pi] == '\\' && pi+1 < len(pr) && pr[pi+1] == sr[si]:
			si++
			pi += 2
			continue
		case pi < len(pr) && pr[pi] != '\\' && pr[pi] == sr[si]:
			si++
			pi++
			continue
		}
		if starP < 0 {
			return false
		}
		starS++
		si, pi = starS, starP+1
	}
	for pi < len(pr) && pr[pi] == '%' {
		pi++
	}
	return pi == len(pr)
}
