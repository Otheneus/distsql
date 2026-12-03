package opt

import (
	"fmt"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

type aggCtx struct {
	groupASTs  []string
	groupCols  []ColID
	groupExprs []*Scalar
	aggs       []Agg
	aggCols    []ColID
	aggKeys    []string
}

func (a *aggCtx) isGroupCol(id ColID) bool {
	for _, c := range a.groupCols {
		if c == id {
			return true
		}
	}
	return false
}

// lookup replaces grouping expressions and aggregate calls by references to
// the GroupBy output columns.
func (a *aggCtx) lookup(b *Binder, e ast.Expr, s *scope) (*Scalar, bool, error) {
	str := e.String()
	for i, g := range a.groupASTs {
		if g == str {
			return colRef(a.groupCols[i], b.MD.Type(a.groupCols[i])), true, nil
		}
	}
	f, ok := e.(*ast.FuncExpr)
	if !ok || !f.IsAggregate() {
		return nil, false, nil
	}
	for i, k := range a.aggKeys {
		if k == str {
			return colRef(a.aggCols[i], a.aggs[i].T), true, nil
		}
	}
	ag := Agg{Fn: f.Name, Distinct: f.Distinct}
	if ag.Fn == "every" {
		ag.Fn = "bool_and"
	}
	switch {
	case f.Name == "string_agg" || f.Name == "array_agg":
		return nil, false, pgerr.New(pgerr.FeatureNotSupported, "aggregate %s is not supported", f.Name)
	case f.Star:
		if f.Name != "count" {
			return nil, false, pgerr.New(pgerr.SyntaxError, "%s(*) is not valid", f.Name)
		}
		ag.Fn, ag.T = "count_rows", types.TInt8
	case len(f.Args) != 1:
		return nil, false, pgerr.New(pgerr.UndefinedFunction, "aggregate %s() takes exactly one argument", f.Name)
	default:
		b.agg = nil
		x, err := b.exprTyped(f.Args[0], s)
		b.agg = a
		if err != nil {
			return nil, false, err
		}
		ag.Arg = x
		fam := x.T.Family
		switch ag.Fn {
		case "count":
			ag.T = types.TInt8
		case "sum", "avg":
			if !x.T.IsNumeric() {
				if fam != types.Unknown {
					return nil, false, pgerr.New(pgerr.UndefinedFunction, "function %s(%s) does not exist", f.Name, x.T)
				}
			}
			switch {
			case ag.Fn == "sum" && fam == types.Int:
				ag.T = types.TInt8
			case ag.Fn == "sum":
				ag.T = x.T
			case fam == types.Float:
				ag.T = types.TFloat
			default:
				ag.T = types.TDecimal
			}
		case "min", "max":
			ag.T = x.T
		case "bool_and", "bool_or":
			if fam != types.Bool {
				return nil, false, pgerr.New(pgerr.UndefinedFunction, "function %s(%s) does not exist", f.Name, x.T)
			}
			ag.T = types.TBool
		}
	}
	id := b.MD.Add(f.Name, ag.T)
	a.aggs = append(a.aggs, ag)
	a.aggCols = append(a.aggCols, id)
	a.aggKeys = append(a.aggKeys, str)
	return colRef(id, ag.T), true, nil
}

func hasAgg(e ast.Expr) bool {
	found := false
	ast.WalkExpr(e, func(x ast.Expr) bool {
		if f, ok := x.(*ast.FuncExpr); ok && f.IsAggregate() {
			found = true
		}
		return !found
	})
	return found
}

func sameCols(a, b []ColID) bool {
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

// selectStmt binds any SELECT-like statement; names are the output column
// names, parallel to rel.Cols.
func (b *Binder) selectStmt(st ast.SelectStatement, parent *scope) (*Rel, []string, error) {
	switch st := st.(type) {
	case *ast.Select:
		return b.selectClause(st, parent)
	case *ast.ValuesClause:
		return b.values(st, parent, nil)
	case *ast.SetOp:
		return b.setOp(st, parent)
	}
	return nil, nil, pgerr.New(pgerr.FeatureNotSupported, "unsupported statement %T", st)
}

func (b *Binder) limitVal(e ast.Expr, def int64) (int64, error) {
	if e == nil {
		return def, nil
	}
	x, err := b.expr(e, &scope{})
	if err != nil {
		return 0, err
	}
	if x, err = b.coerce(x, types.TInt8); err != nil {
		return 0, err
	}
	if x.Op != OpConst {
		if !b.HaveArgs {
			return def, nil
		}
		return 0, pgerr.New(pgerr.FeatureNotSupported, "LIMIT/OFFSET must be a constant")
	}
	if x.Val == nil {
		return def, nil
	}
	v, ok := x.Val.(int64)
	if !ok || v < 0 {
		return 0, pgerr.New(pgerr.InvalidParameterValue, "LIMIT/OFFSET must be a non-negative integer")
	}
	return v, nil
}

func (b *Binder) orderLimit(rel *Rel, order []Ordering, limit, offset ast.Expr) (*Rel, error) {
	if len(order) > 0 {
		rel = &Rel{Op: RSort, In: []*Rel{rel}, Cols: rel.Cols, Order: order}
	}
	if limit != nil || offset != nil {
		l, err := b.limitVal(limit, -1)
		if err != nil {
			return nil, err
		}
		o, err := b.limitVal(offset, 0)
		if err != nil {
			return nil, err
		}
		if l >= 0 || o > 0 {
			rel = &Rel{Op: RLimit, In: []*Rel{rel}, Cols: rel.Cols, Limit: l, Offset: o}
		}
	}
	return rel, nil
}

func mkOrdering(col ColID, o *ast.OrderBy) Ordering {
	desc := o.Direction == ast.Desc
	nf := !desc // NULLs sort first ascending (like the key encoding / CockroachDB)
	switch o.Nulls {
	case ast.NullsFirst:
		nf = true
	case ast.NullsLast:
		nf = false
	}
	return Ordering{Col: col, Desc: desc, NullsFirst: nf}
}

func ordinal(e ast.Expr, n int, what string) (int, bool, error) {
	nl, ok := e.(*ast.NumLit)
	if !ok || nl.IsFloat {
		return 0, false, nil
	}
	v, err := nl.Int64()
	if err != nil || v < 1 || int(v) > n {
		return 0, false, pgerr.New(pgerr.UndefinedColumn, "%s position %s is not in select list", what, nl.Text)
	}
	return int(v) - 1, true, nil
}

func exprName(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.ColumnRef:
		return e.Column
	case *ast.FuncExpr:
		return e.Name
	case *ast.CastExpr:
		return exprName(e.Expr)
	case *ast.CaseExpr:
		return "case"
	case *ast.ExistsExpr:
		return "exists"
	}
	return "?column?"
}

func (b *Binder) selectClause(sel *ast.Select, parent *scope) (*Rel, []string, error) {
	savedAgg := b.agg
	b.agg = nil
	defer func() { b.agg = savedAgg }()

	from := &scope{parent: parent}
	var rel *Rel
	for _, te := range sel.From {
		r, sc, err := b.tableExpr(te, parent)
		if err != nil {
			return nil, nil, err
		}
		if rel == nil {
			rel = r
		} else {
			rel = &Rel{Op: RJoin, JoinKind: ast.JoinInner, In: []*Rel{rel, r}, Cols: append(append([]ColID{}, rel.Cols...), r.Cols...)}
		}
		from.cols = append(from.cols, sc.cols...)
	}
	if rel == nil {
		rel = &Rel{Op: RValues, Rows: [][]*Scalar{{}}}
	}
	if sel.Where != nil {
		if hasAgg(sel.Where) {
			return nil, nil, pgerr.New(pgerr.GroupingError, "aggregate functions are not allowed in WHERE")
		}
		w, err := b.boolExpr(sel.Where, from)
		if err != nil {
			return nil, nil, err
		}
		rel = &Rel{Op: RSelect, In: []*Rel{rel}, Cols: rel.Cols, Filters: conjuncts(w, nil)}
	}

	needAgg := len(sel.GroupBy) > 0 || sel.Having != nil
	for _, se := range sel.Exprs {
		needAgg = needAgg || hasAgg(se.Expr)
	}
	for _, o := range sel.OrderBy {
		needAgg = needAgg || hasAgg(o.Expr)
	}
	var ac *aggCtx
	if needAgg {
		ac = &aggCtx{}
		for _, g := range sel.GroupBy {
			ge := g
			if i, ok, err := ordinal(g, len(sel.Exprs), "GROUP BY"); err != nil {
				return nil, nil, err
			} else if ok {
				ge = sel.Exprs[i].Expr
			} else if cr, ok := g.(*ast.ColumnRef); ok && cr.Table == "" {
				if c, _ := from.find("", cr.Column); c == nil {
					for _, se := range sel.Exprs {
						if se.As == cr.Column {
							ge = se.Expr
						}
					}
				}
			}
			if hasAgg(ge) {
				return nil, nil, pgerr.New(pgerr.GroupingError, "aggregate functions are not allowed in GROUP BY")
			}
			x, err := b.exprTyped(ge, from)
			if err != nil {
				return nil, nil, err
			}
			id := x.Col
			if x.Op != OpCol {
				id = b.MD.Add(exprName(ge), x.T)
			}
			ac.groupASTs = append(ac.groupASTs, ge.String())
			ac.groupCols = append(ac.groupCols, id)
			ac.groupExprs = append(ac.groupExprs, x)
		}
		b.agg = ac
	}

	var having *Scalar
	if sel.Having != nil {
		h, err := b.boolExpr(sel.Having, from)
		if err != nil {
			return nil, nil, err
		}
		having = h
	}

	var projCols []ColID
	var projExprs []*Scalar
	var names []string
	for _, se := range sel.Exprs {
		if st, ok := se.Expr.(*ast.Star); ok {
			n := 0
			for _, c := range from.cols {
				if c.hidden || c.usingHidden || (st.Table != "" && c.table != st.Table) {
					continue
				}
				if ac != nil && !ac.isGroupCol(c.id) {
					return nil, nil, pgerr.New(pgerr.GroupingError,
						"column %q must appear in the GROUP BY clause or be used in an aggregate function", c.name)
				}
				projCols = append(projCols, c.id)
				projExprs = append(projExprs, colRef(c.id, c.t))
				names = append(names, c.name)
				n++
			}
			if n == 0 {
				if st.Table != "" {
					return nil, nil, pgerr.New(pgerr.UndefinedTable, "missing FROM-clause entry for table %q", st.Table)
				}
				return nil, nil, pgerr.New(pgerr.SyntaxError, "SELECT * with no tables specified is not valid")
			}
			continue
		}
		x, err := b.exprTyped(se.Expr, from)
		if err != nil {
			return nil, nil, err
		}
		name := se.As
		if name == "" {
			name = exprName(se.Expr)
		}
		id := x.Col
		if x.Op != OpCol {
			id = b.MD.Add(name, x.T)
		}
		projCols = append(projCols, id)
		projExprs = append(projExprs, x)
		names = append(names, name)
	}

	// ORDER BY
	var order []Ordering
	allCols, allExprs := projCols, projExprs
	for _, o := range sel.OrderBy {
		col := ColID(0)
		if i, ok, err := ordinal(o.Expr, len(projCols), "ORDER BY"); err != nil {
			return nil, nil, err
		} else if ok {
			col = projCols[i]
		} else if cr, ok := o.Expr.(*ast.ColumnRef); ok && cr.Table == "" {
			for i, n := range names {
				if n == cr.Column {
					col = projCols[i]
					break
				}
			}
		}
		if col == 0 {
			x, err := b.exprTyped(o.Expr, from)
			if err != nil {
				return nil, nil, err
			}
			col = x.Col
			if x.Op != OpCol {
				col = b.MD.Add("order", x.T)
			}
			present := false
			for _, c := range allCols {
				present = present || c == col
			}
			if !present {
				if sel.Distinct {
					return nil, nil, pgerr.New(pgerr.InvalidColumnDefinition,
						"for SELECT DISTINCT, ORDER BY expressions must appear in select list")
				}
				allCols = append(allCols[:len(allCols):len(allCols)], col)
				allExprs = append(allExprs[:len(allExprs):len(allExprs)], x)
			}
		}
		order = append(order, mkOrdering(col, o))
	}

	if ac != nil {
		rel = &Rel{Op: RGroupBy, In: []*Rel{rel}, GroupExprs: ac.groupExprs, Aggs: ac.aggs,
			Cols: append(append([]ColID{}, ac.groupCols...), ac.aggCols...)}
		if having != nil {
			rel = &Rel{Op: RSelect, In: []*Rel{rel}, Cols: rel.Cols, Filters: conjuncts(having, nil)}
		}
	}
	b.agg = nil
	if !sameCols(rel.Cols, allCols) {
		rel = &Rel{Op: RProject, In: []*Rel{rel}, Cols: allCols, Exprs: allExprs}
	}
	if sel.Distinct {
		rel = &Rel{Op: RDistinct, In: []*Rel{rel}, Cols: rel.Cols}
	}
	rel, err := b.orderLimit(rel, order, sel.Limit, sel.Offset)
	if err != nil {
		return nil, nil, err
	}
	if len(allCols) != len(projCols) {
		rel = &Rel{Op: RProject, In: []*Rel{rel}, Cols: projCols, Exprs: projExprs2(b.MD, projCols)}
	}
	return rel, names, nil
}

func projExprs2(md *Metadata, cols []ColID) []*Scalar {
	out := make([]*Scalar, len(cols))
	for i, c := range cols {
		out[i] = colRef(c, md.Type(c))
	}
	return out
}

func (b *Binder) tableExpr(te ast.TableExpr, parent *scope) (*Rel, *scope, error) {
	switch te := te.(type) {
	case *ast.AliasedTable:
		if te.Name.Schema != "" && te.Name.Schema != "public" {
			return nil, nil, pgerr.New(pgerr.UndefinedTable, "relation \"%s.%s\" does not exist", te.Name.Schema, te.Name.Name)
		}
		t, err := b.Cat.ResolveTable(b.Ctx, te.Name.Name)
		if err != nil {
			return nil, nil, err
		}
		alias := te.As
		if alias == "" {
			alias = te.Name.Name
		}
		rel := &Rel{Op: RScan, Table: t, Alias: alias}
		sc := &scope{}
		for i := range t.Columns {
			c := &t.Columns[i]
			if c.State != 0 {
				continue
			}
			id := b.MD.Add(c.Name, c.Type)
			rel.Cols = append(rel.Cols, id)
			rel.ColIDs = append(rel.ColIDs, c.ID)
			sc.cols = append(sc.cols, scopeCol{table: alias, name: c.Name, id: id, t: c.Type, hidden: c.Hidden})
		}
		return rel, sc, nil
	case *ast.DerivedTable:
		rel, names, err := b.selectStmt(te.Select, nil)
		if err != nil {
			return nil, nil, err
		}
		if len(te.Columns) > len(names) {
			return nil, nil, pgerr.New(pgerr.SyntaxError, "table %q has %d columns available but %d columns specified",
				te.As, len(names), len(te.Columns))
		}
		sc := &scope{}
		for i, c := range rel.Cols {
			n := names[i]
			if i < len(te.Columns) {
				n = te.Columns[i]
			}
			sc.cols = append(sc.cols, scopeCol{table: te.As, name: n, id: c, t: b.MD.Type(c)})
		}
		return rel, sc, nil
	case *ast.JoinTable:
		l, ls, err := b.tableExpr(te.Left, parent)
		if err != nil {
			return nil, nil, err
		}
		r, rs, err := b.tableExpr(te.Right, parent)
		if err != nil {
			return nil, nil, err
		}
		js := &scope{parent: parent, cols: append(append([]scopeCol{}, ls.cols...), rs.cols...)}
		nl := len(ls.cols)
		var on []*Scalar
		using := te.Using
		if te.Natural {
			for _, lc := range ls.cols {
				if c, _ := rs.find("", lc.name); c != nil && !lc.hidden {
					using = append(using, lc.name)
				}
			}
		}
		for _, name := range using {
			lc, err := ls.find("", name)
			if err == nil && lc == nil {
				err = pgerr.New(pgerr.UndefinedColumn, "column %q specified in USING clause does not exist in left table", name)
			}
			if err != nil {
				return nil, nil, err
			}
			rc, err := rs.find("", name)
			if err == nil && rc == nil {
				err = pgerr.New(pgerr.UndefinedColumn, "column %q specified in USING clause does not exist in right table", name)
			}
			if err != nil {
				return nil, nil, err
			}
			xs := []*Scalar{colRef(lc.id, lc.t), colRef(rc.id, rc.t)}
			if _, err := b.unify(xs); err != nil {
				return nil, nil, err
			}
			on = append(on, &Scalar{Op: OpCmp, T: types.TBool, BinOp: ast.OpEq, Args: xs})
			for i := range js.cols {
				c := &js.cols[i]
				hideRight := te.Kind != ast.JoinRight
				if c.name == name && ((i >= nl) == hideRight) {
					c.usingHidden = true
				}
			}
		}
		if te.On != nil {
			x, err := b.boolExpr(te.On, js)
			if err != nil {
				return nil, nil, err
			}
			on = conjuncts(x, on)
		}
		kind := te.Kind
		if kind == ast.JoinCross {
			kind = ast.JoinInner
		}
		rel := &Rel{Op: RJoin, JoinKind: kind, In: []*Rel{l, r}, Filters: on,
			Cols: append(append([]ColID{}, l.Cols...), r.Cols...)}
		if kind == ast.JoinRight { // normalize to LEFT
			rel.JoinKind = ast.JoinLeft
			rel.In = []*Rel{r, l}
		}
		js.parent = nil
		return rel, js, nil
	}
	return nil, nil, pgerr.New(pgerr.FeatureNotSupported, "unsupported FROM item %T", te)
}

// values binds a VALUES clause. hints (optional) give the wanted type per
// column (INSERT targets).
func (b *Binder) values(v *ast.ValuesClause, parent *scope, hints []types.T) (*Rel, []string, error) {
	if len(v.Rows) == 0 {
		return nil, nil, pgerr.New(pgerr.SyntaxError, "VALUES requires at least one row")
	}
	n := len(v.Rows[0])
	sc := &scope{parent: parent}
	rows := make([][]*Scalar, len(v.Rows))
	for i, r := range v.Rows {
		if len(r) != n {
			return nil, nil, pgerr.New(pgerr.SyntaxError, "VALUES lists must all be the same length")
		}
		xs, err := b.exprs(r, sc)
		if err != nil {
			return nil, nil, err
		}
		rows[i] = xs
	}
	rel := &Rel{Op: RValues, Rows: rows}
	var names []string
	col := make([]*Scalar, len(rows))
	for c := 0; c < n; c++ {
		for i := range rows {
			col[i] = rows[i][c]
			if c < len(hints) && col[i].T.Family == types.Unknown {
				x, err := b.coerce(col[i], hints[c])
				if err != nil {
					return nil, nil, err
				}
				col[i] = x
			}
		}
		t, err := b.unify(col)
		if err != nil {
			return nil, nil, pgerr.New(pgerr.DatatypeMismatch, "VALUES types cannot be matched: %v", err)
		}
		for i := range rows {
			rows[i][c] = col[i]
		}
		name := fmt.Sprintf("column%d", c+1)
		rel.Cols = append(rel.Cols, b.MD.Add(name, t))
		names = append(names, name)
	}
	return rel, names, nil
}

func (b *Binder) setOp(s *ast.SetOp, parent *scope) (*Rel, []string, error) {
	l, names, err := b.selectStmt(s.Left, parent)
	if err != nil {
		return nil, nil, err
	}
	r, _, err := b.selectStmt(s.Right, parent)
	if err != nil {
		return nil, nil, err
	}
	if len(l.Cols) != len(r.Cols) {
		return nil, nil, pgerr.New(pgerr.SyntaxError, "each %s query must have the same number of columns", setOpName(s.Op))
	}
	out := make([]ColID, len(l.Cols))
	ts := make([]types.T, len(l.Cols))
	for i := range l.Cols {
		t, err := unifyTypes(b.MD.Type(l.Cols[i]), b.MD.Type(r.Cols[i]))
		if err != nil {
			return nil, nil, pgerr.New(pgerr.DatatypeMismatch, "set operation types cannot be matched: %v", err)
		}
		if t.Family == types.Unknown {
			t = types.TString
		}
		ts[i] = t
		out[i] = b.MD.Add(names[i], t)
	}
	cast := func(in *Rel) *Rel {
		need := false
		exprs := make([]*Scalar, len(in.Cols))
		cols := make([]ColID, len(in.Cols))
		for i, c := range in.Cols {
			ct := b.MD.Type(c)
			exprs[i] = colRef(c, ct)
			cols[i] = c
			if ct.Phys() != ts[i].Phys() {
				need = true
				exprs[i] = &Scalar{Op: OpCast, T: ts[i], Args: []*Scalar{exprs[i]}}
				cols[i] = b.MD.Add(b.MD.Col(c).Name, ts[i])
			}
		}
		if !need {
			return in
		}
		return &Rel{Op: RProject, In: []*Rel{in}, Cols: cols, Exprs: exprs}
	}
	rel := &Rel{Op: RSetOp, In: []*Rel{cast(l), cast(r)}, Cols: out, SetKind: s.Op, All: s.All}
	var order []Ordering
	for _, o := range s.OrderBy {
		col := ColID(0)
		if i, ok, err := ordinal(o.Expr, len(out), "ORDER BY"); err != nil {
			return nil, nil, err
		} else if ok {
			col = out[i]
		} else if cr, ok := o.Expr.(*ast.ColumnRef); ok && cr.Table == "" {
			for i, n := range names {
				if n == cr.Column {
					col = out[i]
					break
				}
			}
		}
		if col == 0 {
			return nil, nil, pgerr.New(pgerr.FeatureNotSupported,
				"ORDER BY on a set operation must use output column names or positions")
		}
		order = append(order, mkOrdering(col, o))
	}
	rel, err = b.orderLimit(rel, order, s.Limit, s.Offset)
	return rel, names, err
}

// Query is a bound row-returning statement.
type Query struct {
	Rel   *Rel
	Names []string
	MD    *Metadata
}

// BindQuery binds a SELECT / VALUES / set operation.
func (b *Binder) BindQuery(st ast.SelectStatement) (*Query, error) {
	rel, names, err := b.selectStmt(st, nil)
	if err != nil {
		return nil, err
	}
	b.finishPlaceholders()
	return &Query{Rel: rel, Names: names, MD: b.MD}, nil
}

func (b *Binder) finishPlaceholders() {
	for i, t := range b.PHTypes {
		if t.Family == types.Unknown {
			b.PHTypes[i] = types.TString
		}
	}
}

func setOpName(k ast.SetOpKind) string {
	switch k {
	case ast.Intersect:
		return "INTERSECT"
	case ast.Except:
		return "EXCEPT"
	}
	return "UNION"
}
