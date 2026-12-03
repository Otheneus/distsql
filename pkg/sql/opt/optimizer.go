package opt

import (
	"context"
	"math"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

type PlanOp uint8

const (
	PScan PlanOp = iota
	PFilter
	PProject
	PHashJoin
	PLookupJoin
	PHashAgg
	PDistinct
	PSort
	PLimit
	PSetOp
	PValues
)

// Plan is a physical plan node with cost estimates.
type Plan struct {
	Op    PlanOp
	In    []*Plan
	Cols  []ColID
	Rows  float64
	Cost  float64
	Order []Ordering // ordering the output is known to have
	Const ColSet     // columns fixed to one value

	Table     *catalog.Table // PScan, PLookupJoin
	Index     *catalog.Index
	Alias     string
	ScanCols  []uint32
	Spans     []exec.Span
	Reverse   bool
	IndexJoin bool
	HardLimit int64
	Hint      int

	Filters             []*Scalar // PFilter; join residual
	Exprs               []*Scalar // PProject
	JoinKind            exec.JoinKind
	LeftKeys, RightKeys []*Scalar // hash join keys; lookup join: LeftKeys = key exprs
	GroupExprs          []*Scalar
	Aggs                []Agg
	SortOrder           []Ordering
	TopK                int64
	Limit, Offset       int64
	SetKind             ast.SetOpKind
	All                 bool
	ValRows             [][]*Scalar

	stats *exec.Stats
	scan  *exec.Scan
}

type colInfo struct {
	t  *catalog.Table
	id uint32
}

// Optimizer turns logical plans into physical plans.
type Optimizer struct {
	Ctx  context.Context
	MD   *Metadata
	Cat  Catalog
	used ColSet
	info map[ColID]colInfo
	st   map[uint64]*catalog.TableStats
}

func (o *Optimizer) collect(r *Rel) {
	for _, in := range r.In {
		o.collect(in)
	}
	switch r.Op {
	case RScan:
		for i, c := range r.Cols {
			o.info[c] = colInfo{r.Table, r.ColIDs[i]}
			if r.ForMutation {
				o.used.Add(c)
			}
		}
	case RSort:
		for _, x := range r.Order {
			o.used.Add(x.Col)
		}
	case RSetOp, RDistinct:
		for _, in := range r.In {
			for _, c := range in.Cols {
				o.used.Add(c)
			}
		}
	}
}

// Optimize produces the cheapest physical plan for rel.
func (o *Optimizer) Optimize(rel *Rel) (*Plan, error) {
	o.used, o.info, o.st = ColSet{}, map[ColID]colInfo{}, map[uint64]*catalog.TableStats{}
	o.collect(rel)
	rel.walkScalars(func(s *Scalar) { s.addCols(o.used) })
	for _, c := range rel.Cols {
		o.used.Add(c)
	}
	return o.opt(rel, nil, -1)
}

func (o *Optimizer) tableStats(t *catalog.Table) (float64, *catalog.TableStats) {
	s, ok := o.st[t.ID]
	if !ok {
		s = o.Cat.TableStats(o.Ctx, t.ID)
		o.st[t.ID] = s
	}
	if s == nil {
		return 1000, nil
	}
	return math.Max(s.RowCount, 1), s
}

func (o *Optimizer) colStats(c ColID) (float64, *catalog.ColStats, bool) {
	ci, ok := o.info[c]
	if !ok {
		return 0, nil, false
	}
	rows, s := o.tableStats(ci.t)
	if s != nil {
		return rows, s.Cols[ci.id], true
	}
	return rows, nil, true
}

func (o *Optimizer) ndv(c ColID) float64 {
	rows, cs, ok := o.colStats(c)
	if !ok {
		return 100
	}
	if cs != nil && cs.Distinct > 0 {
		return cs.Distinct
	}
	ci := o.info[c]
	if len(ci.t.PK.KeyCols) == 1 && ci.t.PK.KeyCols[0] == ci.id {
		return rows
	}
	return math.Max(rows/10, 1)
}

func flipOp(op ast.BinaryOp) ast.BinaryOp {
	switch op {
	case ast.OpLt:
		return ast.OpGt
	case ast.OpLe:
		return ast.OpGe
	case ast.OpGt:
		return ast.OpLt
	case ast.OpGe:
		return ast.OpLe
	}
	return op
}

// colCmpConst matches "col op const" (either operand order).
func colCmpConst(f *Scalar) (ColID, ast.BinaryOp, types.Datum, bool) {
	if f.Op != OpCmp {
		return 0, 0, nil, false
	}
	a, b := f.Args[0], f.Args[1]
	if a.Op == OpCol && b.Op == OpConst && b.Val != nil {
		return a.Col, f.BinOp, b.Val, true
	}
	if b.Op == OpCol && a.Op == OpConst && a.Val != nil {
		return b.Col, flipOp(f.BinOp), a.Val, true
	}
	return 0, 0, nil, false
}

// sel estimates the selectivity of a predicate from table statistics.
func (o *Optimizer) sel(f *Scalar) float64 {
	switch f.Op {
	case OpConst:
		if f.Val == true {
			return 1
		}
		return 0
	case OpAnd:
		s := 1.0
		for _, a := range f.Args {
			s *= o.sel(a)
		}
		return s
	case OpOr:
		s := 1.0
		for _, a := range f.Args {
			s *= 1 - o.sel(a)
		}
		return 1 - s
	case OpNot:
		return 1 - o.sel(f.Args[0])
	case OpIsNull:
		s := 0.02
		if f.Args[0].Op == OpCol {
			if rows, cs, ok := o.colStats(f.Args[0].Col); ok && cs != nil {
				s = cs.NullCount / rows
			}
		}
		if f.Not {
			return 1 - s
		}
		return s
	case OpIn:
		if f.Args[0].Op == OpCol && !f.Not {
			return math.Min(1, float64(len(f.Args)-1)/o.ndv(f.Args[0].Col))
		}
	case OpCmp:
		if c, op, v, ok := colCmpConst(f); ok {
			switch op {
			case ast.OpEq:
				return 1 / o.ndv(c)
			case ast.OpNe:
				return 1 - 1/o.ndv(c)
			}
			if _, cs, ok := o.colStats(c); ok && cs != nil {
				if fr, ok := cs.FracLE(v, op == ast.OpLe || op == ast.OpGt); ok {
					if op == ast.OpGt || op == ast.OpGe {
						fr = 1 - fr
					}
					return math.Max(fr, 0.0005)
				}
			}
			return 1.0 / 3
		}
		if f.BinOp == ast.OpEq && f.Args[0].Op == OpCol && f.Args[1].Op == OpCol {
			return 1 / math.Max(o.ndv(f.Args[0].Col), o.ndv(f.Args[1].Col))
		}
		if f.BinOp == ast.OpEq {
			return 0.1
		}
	}
	return 1.0 / 3
}

func (o *Optimizer) selAll(fs []*Scalar) float64 {
	s := 1.0
	for _, f := range fs {
		s *= o.sel(f)
	}
	return s
}

func satisfies(p *Plan, req []Ordering) bool {
	i := 0
	for _, r := range req {
		if p.Const != nil && p.Const.Has(r.Col) {
			continue
		}
		if i >= len(p.Order) || p.Order[i] != r {
			return false
		}
		i++
	}
	return true
}

func sortCost(rows float64) float64 { return rows * math.Log2(rows+2) * 0.05 }

// pick chooses between the cheapest plan and the cheapest plan that already
// has the required ordering, accounting for a LIMIT.
func pick(best, ordered *Plan, req []Ordering, limit float64) *Plan {
	if len(req) == 0 || ordered == nil || ordered == best {
		return best
	}
	cb := best.Cost + sortCost(best.Rows)
	co := ordered.Cost
	if limit >= 0 && ordered.Rows > limit {
		co = co*(limit/ordered.Rows) + 1
	}
	if co <= cb {
		return ordered
	}
	return best
}

func (o *Optimizer) filter(p *Plan, fs []*Scalar) *Plan {
	if len(fs) == 0 {
		return p
	}
	return &Plan{Op: PFilter, In: []*Plan{p}, Cols: p.Cols, Filters: fs, Order: p.Order, Const: p.Const,
		Rows: math.Max(p.Rows*o.selAll(fs), 0.01), Cost: p.Cost + p.Rows*0.1}
}

func (o *Optimizer) opt(r *Rel, req []Ordering, limit float64) (*Plan, error) {
	switch r.Op {
	case RScan, RSelect:
		return o.joinGroup(r, req, limit)
	case RJoin:
		if r.JoinKind == ast.JoinInner {
			return o.joinGroup(r, req, limit)
		}
		return o.outerJoin(r, req)
	case RProject:
		in := setOf(r.In[0].Cols)
		var creq []Ordering
		ok := true
		for _, x := range req {
			ok = ok && in.Has(x.Col)
		}
		if ok {
			creq = req
		}
		c, err := o.opt(r.In[0], creq, limit)
		if err != nil {
			return nil, err
		}
		p := &Plan{Op: PProject, In: []*Plan{c}, Cols: r.Cols, Exprs: r.Exprs, Rows: c.Rows, Cost: c.Cost + c.Rows*0.02, Const: c.Const}
		out := setOf(r.Cols)
		for _, x := range c.Order {
			if c.Const != nil && c.Const.Has(x.Col) {
				continue
			}
			if !out.Has(x.Col) {
				break
			}
			p.Order = append(p.Order, x)
		}
		return p, nil
	case RGroupBy:
		c, err := o.opt(r.In[0], nil, -1)
		if err != nil {
			return nil, err
		}
		rows := 1.0
		for _, g := range r.GroupExprs {
			if g.Op == OpCol {
				rows *= o.ndv(g.Col)
			} else {
				rows *= 10
			}
		}
		rows = math.Max(1, math.Min(rows, c.Rows))
		return &Plan{Op: PHashAgg, In: []*Plan{c}, Cols: r.Cols, GroupExprs: r.GroupExprs, Aggs: r.Aggs,
			Rows: rows, Cost: c.Cost + c.Rows*0.3 + rows*0.1}, nil
	case RDistinct:
		c, err := o.opt(r.In[0], req, -1)
		if err != nil {
			return nil, err
		}
		return &Plan{Op: PDistinct, In: []*Plan{c}, Cols: r.Cols, Order: c.Order, Const: c.Const,
			Rows: math.Max(1, c.Rows/2), Cost: c.Cost + c.Rows*0.3}, nil
	case RSort:
		c, err := o.opt(r.In[0], r.Order, limit)
		if err != nil {
			return nil, err
		}
		if satisfies(c, r.Order) {
			return c, nil
		}
		p := &Plan{Op: PSort, In: []*Plan{c}, Cols: c.Cols, SortOrder: r.Order, Order: r.Order, Const: c.Const,
			Rows: c.Rows, Cost: c.Cost + sortCost(c.Rows)}
		if limit >= 0 {
			p.TopK = int64(limit)
		}
		return p, nil
	case RLimit:
		lim := float64(-1)
		if r.Limit >= 0 {
			lim = float64(r.Limit + r.Offset)
		}
		c, err := o.opt(r.In[0], req, lim)
		if err != nil {
			return nil, err
		}
		rows := c.Rows
		if r.Limit >= 0 {
			rows = math.Min(rows, float64(r.Limit))
		}
		if lim >= 0 {
			pushLimit(c, int64(lim))
		}
		return &Plan{Op: PLimit, In: []*Plan{c}, Cols: c.Cols, Limit: r.Limit, Offset: r.Offset, Order: c.Order,
			Const: c.Const, Rows: rows, Cost: c.Cost}, nil
	case RSetOp:
		l, err := o.opt(r.In[0], nil, -1)
		if err != nil {
			return nil, err
		}
		rt, err := o.opt(r.In[1], nil, -1)
		if err != nil {
			return nil, err
		}
		return &Plan{Op: PSetOp, In: []*Plan{l, rt}, Cols: r.Cols, SetKind: r.SetKind, All: r.All,
			Rows: l.Rows + rt.Rows, Cost: l.Cost + rt.Cost + (l.Rows+rt.Rows)*0.3}, nil
	case RValues:
		n := float64(len(r.Rows))
		return &Plan{Op: PValues, Cols: r.Cols, ValRows: r.Rows, Rows: n, Cost: n * 0.01}, nil
	}
	return nil, pgerr.New(pgerr.InternalError, "optimizer: unknown operator %d", r.Op)
}

// pushLimit pushes a row limit towards the scan: a hard KV limit when
// nothing in between can drop or multiply rows, otherwise a batch-size hint
// so the scan does not read far past what the limit needs.
func pushLimit(p *Plan, n int64) {
	hard := true
	for {
		switch p.Op {
		case PScan:
			if hard {
				p.HardLimit = n
			}
			p.Hint = int(min(n, exec.BatchSize))
			return
		case PProject:
		case PFilter, PLookupJoin, PHashJoin:
			hard = false
		default:
			return
		}
		p = p.In[0]
	}
}

type leaf struct {
	rel     *Rel
	cols    ColSet
	filters []*Scalar
	best    *Plan
	ordered *Plan
}

func (o *Optimizer) gather(r *Rel, leaves *[]*leaf, filters *[]*Scalar) {
	switch {
	case r.Op == RSelect:
		*filters = append(*filters, r.Filters...)
		o.gather(r.In[0], leaves, filters)
	case r.Op == RJoin && r.JoinKind == ast.JoinInner:
		*filters = append(*filters, r.Filters...)
		o.gather(r.In[0], leaves, filters)
		o.gather(r.In[1], leaves, filters)
	default:
		*leaves = append(*leaves, &leaf{rel: r, cols: setOf(r.Cols)})
	}
}

type joinPred struct {
	f    *Scalar
	mask uint64
	sel  float64
}

type dpEntry struct {
	best, ordered *Plan
	rows          float64
}

// MaxDPTables bounds exhaustive (dynamic programming) join enumeration;
// larger joins are ordered greedily.
var MaxDPTables = 10

// joinGroup optimizes a maximal tree of inner joins and filters: predicates
// are pushed to the lowest possible point, access paths are chosen per base
// table and the join order is found by dynamic programming over subsets.
func (o *Optimizer) joinGroup(r *Rel, req []Ordering, limit float64) (*Plan, error) {
	var leaves []*leaf
	var filters []*Scalar
	o.gather(r, &leaves, &filters)
	if len(leaves) > 62 {
		return nil, pgerr.New(pgerr.ProgramLimitExceeded, "too many tables in join")
	}
	var preds []joinPred
	for _, f := range filters {
		var mask uint64
		for c := range f.cols() {
			for i, l := range leaves {
				if l.cols.Has(c) {
					mask |= 1 << uint(i)
				}
			}
		}
		switch bitsOn(mask) {
		case 0:
			leaves[0].filters = append(leaves[0].filters, f)
		case 1:
			l := leaves[trailing(mask)]
			l.filters = append(l.filters, f)
		default:
			preds = append(preds, joinPred{f, mask, o.sel(f)})
		}
	}
	single := len(leaves) == 1
	for _, l := range leaves {
		if l.rel.Op == RScan {
			o.scanPlans(l, req)
			continue
		}
		llimit := float64(-1)
		if single && len(l.filters) == 0 {
			llimit = limit
		}
		p, err := o.opt(l.rel, req, llimit)
		if err != nil {
			return nil, err
		}
		l.best = o.filter(p, l.filters)
		if len(req) > 0 && satisfies(l.best, req) {
			l.ordered = l.best
		}
	}
	if single {
		return pick(leaves[0].best, leaves[0].ordered, req, limit), nil
	}
	n := len(leaves)
	if n > MaxDPTables {
		return o.greedy(leaves, preds, req, limit)
	}
	full := uint64(1)<<uint(n) - 1
	for pass := 0; pass < 2; pass++ {
		dp := make([]*dpEntry, full+1)
		for i, l := range leaves {
			dp[1<<uint(i)] = &dpEntry{best: l.best, ordered: l.ordered, rows: l.best.Rows}
		}
		for mask := uint64(3); mask <= full; mask++ {
			if mask&(mask-1) == 0 {
				continue
			}
			for s1 := (mask - 1) & mask; s1 > 0; s1 = (s1 - 1) & mask {
				s2 := mask ^ s1
				if dp[s1] != nil && dp[s2] != nil {
					dp[mask] = o.joinPair(dp[s1], dp[s2], dp[mask], leaves, preds, s1, s2, req, pass == 1)
				}
			}
		}
		if e := dp[full]; e != nil {
			return pick(e.best, e.ordered, req, limit), nil
		}
	}
	return nil, pgerr.New(pgerr.InternalError, "optimizer: no join order found")
}

func bitsOn(m uint64) int {
	n := 0
	for ; m != 0; m &= m - 1 {
		n++
	}
	return n
}

func trailing(m uint64) int {
	i := 0
	for m&1 == 0 {
		m >>= 1
		i++
	}
	return i
}

func maskCols(leaves []*leaf, mask uint64) ColSet {
	s := ColSet{}
	for i, l := range leaves {
		if mask&(1<<uint(i)) != 0 {
			for c := range l.cols {
				s.Add(c)
			}
		}
	}
	return s
}

// joinPair considers joining e1 (tables s1; left/probe side) with e2 (tables
// s2; build side or lookup target) and merges the candidates into e (the
// entry for s1|s2, nil if none yet). Without cross, pairs that share no join
// predicate are skipped.
func (o *Optimizer) joinPair(e1, e2, e *dpEntry, leaves []*leaf, preds []joinPred, s1, s2 uint64, req []Ordering, cross bool) *dpEntry {
	mask := s1 | s2
	var on []*Scalar
	rows := e1.rows * e2.rows
	for _, p := range preds {
		if p.mask&mask == p.mask && p.mask&s1 != 0 && p.mask&s2 != 0 {
			on = append(on, p.f)
			rows *= p.sel
		}
	}
	if len(on) == 0 && !cross {
		return e
	}
	if e == nil {
		e = &dpEntry{rows: math.Max(rows, 0.01)}
	}
	rows = e.rows // the cardinality of a table set does not depend on join order
	add := func(p *Plan) {
		if e.best == nil || p.Cost < e.best.Cost {
			e.best = p
		}
		if len(req) > 0 && satisfies(p, req) && (e.ordered == nil || p.Cost < e.ordered.Cost) {
			e.ordered = p
		}
	}
	lc, rc := maskCols(leaves, s1), maskCols(leaves, s2)
	lefts := []*Plan{e1.best}
	if e1.ordered != nil && e1.ordered != e1.best {
		lefts = append(lefts, e1.ordered)
	}
	for _, l := range lefts {
		add(o.hashJoin(l, e2.best, on, lc, rc, exec.InnerJoin, rows))
		if bitsOn(s2) == 1 {
			if lf := leaves[trailing(s2)]; lf.rel.Op == RScan {
				for _, p := range o.lookupJoins(l, lf, on, lc, false, rows) {
					add(p)
				}
			}
		}
	}
	return e
}

// greedy orders joins of more than MaxDPTables tables: starting from the
// smallest input, repeatedly add the table whose join is cheapest.
func (o *Optimizer) greedy(leaves []*leaf, preds []joinPred, req []Ordering, limit float64) (*Plan, error) {
	start := 0
	for i, l := range leaves {
		if l.best.Rows < leaves[start].best.Rows {
			start = i
		}
	}
	mask := uint64(1) << uint(start)
	cur := &dpEntry{best: leaves[start].best, ordered: leaves[start].ordered, rows: leaves[start].best.Rows}
	for bitsOn(mask) < len(leaves) {
		var bestE *dpEntry
		var bestM uint64
		for pass := 0; pass < 2 && bestE == nil; pass++ {
			for i, l := range leaves {
				m := uint64(1) << uint(i)
				if mask&m != 0 {
					continue
				}
				e2 := &dpEntry{best: l.best, rows: l.best.Rows}
				e := o.joinPair(cur, e2, nil, leaves, preds, mask, m, req, pass == 1)
				if e != nil && (bestE == nil || e.best.Cost < bestE.best.Cost) {
					bestE, bestM = e, m
				}
			}
		}
		if bestE == nil {
			return nil, pgerr.New(pgerr.InternalError, "optimizer: greedy join ordering failed")
		}
		cur = bestE
		mask |= bestM
	}
	return pick(cur.best, cur.ordered, req, limit), nil
}

// splitEqui separates equi-join keys from residual predicates.
func splitEqui(on []*Scalar, lc, rc ColSet) (lk, rk, rest []*Scalar) {
	for _, f := range on {
		if f.Op == OpCmp && f.BinOp == ast.OpEq && !f.hasSubquery() {
			a, b := f.Args[0], f.Args[1]
			ac, bc := a.cols(), b.cols()
			if len(ac) > 0 && len(bc) > 0 {
				if ac.SubsetOf(lc) && bc.SubsetOf(rc) {
					lk, rk = append(lk, a), append(rk, b)
					continue
				}
				if ac.SubsetOf(rc) && bc.SubsetOf(lc) {
					lk, rk = append(lk, b), append(rk, a)
					continue
				}
			}
		}
		rest = append(rest, f)
	}
	return
}

// hashJoin builds on r and probes with l (probe order is preserved).
func (o *Optimizer) hashJoin(l, r *Plan, on []*Scalar, lc, rc ColSet, kind exec.JoinKind, rows float64) *Plan {
	lk, rk, rest := splitEqui(on, lc, rc)
	cost := l.Cost + r.Cost + r.Rows*2 + l.Rows + rows*0.2
	if len(lk) == 0 {
		cost += l.Rows * r.Rows * 0.5 // degenerates to a nested loop
	}
	return &Plan{Op: PHashJoin, In: []*Plan{l, r}, Cols: append(append([]ColID{}, l.Cols...), r.Cols...),
		JoinKind: kind, LeftKeys: lk, RightKeys: rk, Filters: rest, Order: l.Order, Const: l.Const, Rows: rows, Cost: cost}
}

func (o *Optimizer) outerJoin(r *Rel, req []Ordering) (*Plan, error) {
	lrel, rrel := r.In[0], r.In[1]
	lc, rc := setOf(lrel.Cols), setOf(rrel.Cols)
	on := r.Filters
	var rf []*Scalar
	if r.JoinKind == ast.JoinLeft {
		// ON conjuncts over the right side only can filter it before joining.
		var keep []*Scalar
		for _, f := range on {
			if cs := f.cols(); len(cs) > 0 && cs.SubsetOf(rc) && !f.hasSubquery() {
				rf = append(rf, f)
			} else {
				keep = append(keep, f)
			}
		}
		on = keep
	}
	l, err := o.opt(lrel, req, -1)
	if err != nil {
		return nil, err
	}
	rin := rrel
	if len(rf) > 0 {
		rin = &Rel{Op: RSelect, In: []*Rel{rrel}, Cols: rrel.Cols, Filters: rf}
	}
	rp, err := o.opt(rin, nil, -1)
	if err != nil {
		return nil, err
	}
	rows := math.Max(l.Rows, l.Rows*rp.Rows*o.selAll(on))
	kind := exec.LeftOuterJoin
	if r.JoinKind == ast.JoinFull {
		kind = exec.FullOuterJoin
		rows += rp.Rows
	}
	best := o.hashJoin(l, rp, on, lc, rc, kind, rows)
	if kind == exec.FullOuterJoin {
		best.Order, best.Const = nil, nil
	}
	if kind == exec.LeftOuterJoin && rrel.Op == RScan {
		lf := &leaf{rel: rrel, cols: rc, filters: rf}
		for _, p := range o.lookupJoins(l, lf, on, lc, true, rows) {
			if p.Cost < best.Cost {
				best = p
			}
		}
	}
	return best, nil
}
