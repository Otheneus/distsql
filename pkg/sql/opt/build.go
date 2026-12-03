package opt

import (
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Builder turns physical plans into operator trees.
type Builder struct {
	MD      *Metadata
	Opt     *Optimizer
	Analyze bool // wrap every operator to record actual rows/time
}

func ordsOf(cols []ColID) map[ColID]int {
	m := make(map[ColID]int, len(cols))
	for i, c := range cols {
		m[c] = i
	}
	return m
}

func (b *Builder) compile(s *Scalar, cols []ColID) (exec.Expr, error) {
	return Compile(s, ordsOf(cols), b.subquery)
}

func (b *Builder) compileAll(ss []*Scalar, cols []ColID) ([]exec.Expr, error) {
	out := make([]exec.Expr, len(ss))
	for i, s := range ss {
		e, err := b.compile(s, cols)
		if err != nil {
			return nil, err
		}
		out[i] = e
	}
	return out, nil
}

// CompileOver compiles a scalar against an explicit column layout.
func (b *Builder) CompileOver(s *Scalar, cols []ColID) (exec.Expr, error) { return b.compile(s, cols) }

// BuildOrdered builds p and makes its output columns exactly cols.
func (b *Builder) BuildOrdered(p *Plan, cols []ColID) (exec.Operator, error) {
	op, err := b.Build(p)
	if err != nil || sameCols(p.Cols, cols) {
		return op, err
	}
	exprs, err := b.compileAll(projExprs2(b.MD, cols), p.Cols)
	if err != nil {
		return nil, err
	}
	return &exec.Project{Input: op, Exprs: exprs}, nil
}

// Build builds the operator tree for p.
func (b *Builder) Build(p *Plan) (exec.Operator, error) {
	op, err := b.build(p)
	if err != nil {
		return nil, err
	}
	if b.Analyze {
		p.stats = &exec.Stats{Op: op}
		return p.stats, nil
	}
	return op, nil
}

func (b *Builder) build(p *Plan) (exec.Operator, error) {
	ins := make([]exec.Operator, len(p.In))
	for i, c := range p.In {
		op, err := b.Build(c)
		if err != nil {
			return nil, err
		}
		ins[i] = op
	}
	switch p.Op {
	case PScan:
		s := exec.NewScan(exec.ScanSpec{Table: p.Table, Index: p.Index, Cols: p.ScanCols, Spans: p.Spans,
			Reverse: p.Reverse, IndexJoin: p.IndexJoin, Limit: p.HardLimit, BatchHint: p.Hint})
		p.scan = s
		return s, nil
	case PFilter:
		pred, err := b.compile(andOf(p.Filters), p.In[0].Cols)
		if err != nil {
			return nil, err
		}
		return &exec.Filter{Input: ins[0], Pred: pred}, nil
	case PProject:
		exprs, err := b.compileAll(p.Exprs, p.In[0].Cols)
		if err != nil {
			return nil, err
		}
		return &exec.Project{Input: ins[0], Exprs: exprs}, nil
	case PHashJoin:
		lk, err := b.compileAll(p.LeftKeys, p.In[0].Cols)
		if err != nil {
			return nil, err
		}
		rk, err := b.compileAll(p.RightKeys, p.In[1].Cols)
		if err != nil {
			return nil, err
		}
		j := &exec.HashJoin{Left: ins[0], Right: ins[1], LeftKeys: lk, RightKeys: rk, Kind: p.JoinKind,
			LeftT: b.MD.Types(p.In[0].Cols), RightT: b.MD.Types(p.In[1].Cols)}
		if len(p.Filters) > 0 {
			if j.On, err = b.compile(andOf(p.Filters), p.Cols); err != nil {
				return nil, err
			}
		}
		return j, nil
	case PLookupJoin:
		keys, err := b.compileAll(p.LeftKeys, p.In[0].Cols)
		if err != nil {
			return nil, err
		}
		j := &exec.LookupJoin{Input: ins[0], LeftT: b.MD.Types(p.In[0].Cols), Table: p.Table, Index: p.Index,
			Cols: p.ScanCols, KeyExprs: keys, IndexJoin: p.IndexJoin, LeftOuter: p.JoinKind == exec.LeftOuterJoin}
		if len(p.Filters) > 0 {
			if j.On, err = b.compile(andOf(p.Filters), p.Cols); err != nil {
				return nil, err
			}
		}
		return j, nil
	case PHashAgg:
		g, err := b.compileAll(p.GroupExprs, p.In[0].Cols)
		if err != nil {
			return nil, err
		}
		a := &exec.HashAgg{Input: ins[0], GroupBy: g, Scalar: len(g) == 0}
		for _, ag := range p.Aggs {
			sp := exec.AggSpec{Fn: ag.Fn, Distinct: ag.Distinct, T: ag.T}
			if ag.Arg != nil {
				if sp.Arg, err = b.compile(ag.Arg, p.In[0].Cols); err != nil {
					return nil, err
				}
			}
			a.Aggs = append(a.Aggs, sp)
		}
		return a, nil
	case PDistinct:
		return &exec.Distinct{Input: ins[0]}, nil
	case PSort:
		ords := ordsOf(p.In[0].Cols)
		s := &exec.Sort{Input: ins[0], Types: b.MD.Types(p.In[0].Cols), TopK: p.TopK}
		for _, o := range p.SortOrder {
			i, ok := ords[o.Col]
			if !ok {
				return nil, pgerr.New(pgerr.InternalError, "sort column not available")
			}
			s.Keys = append(s.Keys, exec.SortKey{Idx: i, Desc: o.Desc, NullsFirst: o.NullsFirst})
		}
		return s, nil
	case PLimit:
		return &exec.Limit{Input: ins[0], Limit: p.Limit, Offset: p.Offset}, nil
	case PSetOp:
		if p.SetKind == ast.Union {
			var op exec.Operator = &exec.Concat{Inputs: ins}
			if !p.All {
				op = &exec.Distinct{Input: op}
			}
			return op, nil
		}
		return &exec.HashSetOp{Left: ins[0], Right: ins[1], Except: p.SetKind == ast.Except, All: p.All}, nil
	case PValues:
		v := &exec.Values{Types: b.MD.Types(p.Cols)}
		for _, r := range p.ValRows {
			row, err := b.compileAll(r, nil)
			if err != nil {
				return nil, err
			}
			v.Rows = append(v.Rows, row)
		}
		return v, nil
	}
	return nil, pgerr.New(pgerr.InternalError, "cannot build plan op %d", p.Op)
}

// subquery compiles an uncorrelated subquery: it is planned now and executed
// once, on first use.
func (b *Builder) subquery(s *Scalar, ords map[ColID]int) (exec.Expr, error) {
	if len(s.Sub.Outer) > 0 {
		return nil, pgerr.New(pgerr.FeatureNotSupported, "correlated subqueries are not supported")
	}
	sub := &Optimizer{Ctx: b.Opt.Ctx, MD: b.MD, Cat: b.Opt.Cat}
	plan, err := sub.Optimize(s.Sub.Rel)
	if err != nil {
		return nil, err
	}
	sb := &Builder{MD: b.MD, Opt: sub}
	op, err := sb.BuildOrdered(plan, s.Sub.Rel.Cols)
	if err != nil {
		return nil, err
	}
	var rows [][]types.Datum
	done := false
	run := func(ctx *exec.Ctx) error {
		if done {
			return nil
		}
		bs, err := exec.Drain(ctx, op)
		if err != nil {
			return err
		}
		for _, bt := range bs {
			for i := 0; i < bt.N; i++ {
				rows = append(rows, bt.Row(i))
			}
		}
		done = true
		return nil
	}
	fill := func(t types.T, n int, d types.Datum) *exec.Vec {
		v := exec.NewVec(t, n)
		for i := 0; i < n; i++ {
			v.Append(d)
		}
		return v
	}
	switch s.Op {
	case OpSubquery:
		return &exec.Custom{T: s.T, F: func(ctx *exec.Ctx, bt *exec.Batch) (*exec.Vec, error) {
			if err := run(ctx); err != nil {
				return nil, err
			}
			if len(rows) > 1 {
				return nil, pgerr.New(pgerr.CardinalityViolation, "more than one row returned by a subquery used as an expression")
			}
			var d types.Datum
			if len(rows) == 1 {
				d = rows[0][0]
			}
			return fill(s.T, bt.N, d), nil
		}}, nil
	case OpExists:
		return &exec.Custom{T: types.TBool, F: func(ctx *exec.Ctx, bt *exec.Batch) (*exec.Vec, error) {
			if err := run(ctx); err != nil {
				return nil, err
			}
			return fill(types.TBool, bt.N, (len(rows) > 0) != s.Not), nil
		}}, nil
	}
	lhs, err := Compile(s.Args[0], ords, b.subquery)
	if err != nil {
		return nil, err
	}
	var set map[types.Datum]struct{}
	hasNull := false
	return &exec.Custom{T: types.TBool, F: func(ctx *exec.Ctx, bt *exec.Batch) (*exec.Vec, error) {
		if err := run(ctx); err != nil {
			return nil, err
		}
		if set == nil {
			set = map[types.Datum]struct{}{}
			for _, r := range rows {
				if r[0] == nil {
					hasNull = true
				} else {
					set[r[0]] = struct{}{}
				}
			}
		}
		l, err := lhs.Eval(ctx, bt)
		if err != nil {
			return nil, err
		}
		out := exec.NewVec(types.TBool, bt.N)
		for i := 0; i < bt.N; i++ {
			d := l.Get(i)
			_, hit := set[d]
			switch {
			case len(rows) == 0:
				out.Append(s.Not)
			case d == nil:
				out.AppendNull()
			case hit:
				out.Append(!s.Not)
			case hasNull:
				out.AppendNull()
			default:
				out.Append(s.Not)
			}
		}
		return out, nil
	}}, nil
}
