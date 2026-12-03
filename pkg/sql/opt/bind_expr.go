package opt

import (
	"context"
	"strings"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Catalog is what the binder/optimizer needs from the session.
type Catalog interface {
	ResolveTable(ctx context.Context, name string) (*catalog.Table, error)
	TableStats(ctx context.Context, id uint64) *catalog.TableStats
}

// Binder resolves names and types. With HaveArgs, placeholders are replaced
// by their values (plans are built per execution); without, only types are
// inferred (Prepare).
type Binder struct {
	Ctx      context.Context
	Cat      Catalog
	MD       *Metadata
	Eval     *exec.Ctx
	Args     []any
	HaveArgs bool
	PHTypes  []types.T

	agg *aggCtx
}

type scopeCol struct {
	table       string
	name        string
	id          ColID
	t           types.T
	hidden      bool
	usingHidden bool // merged away by JOIN ... USING; only reachable qualified
}

type scope struct {
	cols   []scopeCol
	parent *scope
	outer  *[]ColID // non-nil on a subquery boundary
}

func (s *scope) find(table, name string) (*scopeCol, error) {
	var hit *scopeCol
	for i := range s.cols {
		c := &s.cols[i]
		if c.name == name && ((table == "" && !c.usingHidden) || c.table == table) {
			if hit != nil && hit.id != c.id {
				return nil, pgerr.New(pgerr.AmbiguousColumn, "column reference %q is ambiguous", name)
			}
			hit = c
		}
	}
	return hit, nil
}

func (s *scope) hasTable(table string) bool {
	for i := range s.cols {
		if s.cols[i].table == table {
			return true
		}
	}
	return false
}

// resolve looks a column up through enclosing scopes; local reports whether
// it was found in the innermost query level.
func (b *Binder) resolve(s *scope, table, name string) (*scopeCol, bool, error) {
	var crossed []*[]ColID
	local := true
	for cur := s; cur != nil; cur = cur.parent {
		if cur.outer != nil {
			crossed = append(crossed, cur.outer)
			local = false
			continue
		}
		c, err := cur.find(table, name)
		if err != nil {
			return nil, false, err
		}
		if c != nil {
			for _, o := range crossed {
				*o = append(*o, c.id)
			}
			return c, local, nil
		}
	}
	if table != "" {
		found := false
		for cur := s; cur != nil; cur = cur.parent {
			found = found || cur.hasTable(table)
		}
		if !found {
			return nil, false, pgerr.New(pgerr.UndefinedTable, "missing FROM-clause entry for table %q", table)
		}
		return nil, false, pgerr.New(pgerr.UndefinedColumn, "column %s.%s does not exist", table, name)
	}
	return nil, false, pgerr.New(pgerr.UndefinedColumn, "column %q does not exist", name)
}

func unifyTypes(a, b types.T) (types.T, error) {
	switch {
	case a.Family == types.Unknown:
		return b, nil
	case b.Family == types.Unknown:
		return a, nil
	case a.Family == b.Family:
		if a == b {
			return a, nil
		}
		t := types.T{Family: a.Family, TZ: a.TZ || b.TZ}
		if a.Family == types.Int {
			t.Width = max(a.Width, b.Width)
		}
		return t, nil
	case a.IsNumeric() && b.IsNumeric():
		if a.Family == types.Float || b.Family == types.Float {
			return types.TFloat, nil
		}
		return types.TDecimal, nil
	case (a.Family == types.Date && b.Family == types.Timestamp) || (a.Family == types.Timestamp && b.Family == types.Date):
		return types.TTimestamp, nil
	}
	return types.T{}, pgerr.New(pgerr.DatatypeMismatch, "incompatible types %s and %s", a, b)
}

func (b *Binder) setPH(x *Scalar, t types.T) (*Scalar, error) {
	if x.Idx-1 < len(b.PHTypes) {
		b.PHTypes[x.Idx-1] = t
	}
	if !b.HaveArgs {
		return &Scalar{Op: OpPlaceholder, T: t, Idx: x.Idx}, nil
	}
	if x.Idx-1 >= len(b.Args) {
		return nil, pgerr.New(pgerr.UndefinedParameter, "there is no parameter $%d", x.Idx)
	}
	d, err := types.FromWire(b.Args[x.Idx-1], t)
	if err != nil {
		return nil, err
	}
	return constOf(d, t), nil
}

// coerce converts x to type t (implicit conversion).
func (b *Binder) coerce(x *Scalar, t types.T) (*Scalar, error) {
	if t.Family == types.Unknown {
		return x, nil
	}
	if x.T.Family == types.Unknown {
		switch {
		case x.Op == OpPlaceholder:
			return b.setPH(x, t)
		case x.Op == OpConst && x.Val == nil:
			return constOf(nil, t), nil
		case x.Op == OpConst:
			d, err := types.Parse(x.Val.(string), t)
			if err != nil {
				return nil, err
			}
			return constOf(d, t), nil
		}
	}
	if x.T.Family == t.Family {
		return x, nil
	}
	if !types.CanCast(x.T, t) {
		return nil, pgerr.New(pgerr.DatatypeMismatch, "cannot convert type %s to %s", x.T, t)
	}
	return b.fold(&Scalar{Op: OpCast, T: t, Args: []*Scalar{x}}), nil
}

// finalize gives untyped literals/placeholders the type TEXT.
func (b *Binder) finalize(x *Scalar) (*Scalar, error) {
	if x.T.Family != types.Unknown {
		return x, nil
	}
	if x.Op == OpPlaceholder && x.Idx-1 < len(b.PHTypes) && b.PHTypes[x.Idx-1].Family != types.Unknown {
		return b.setPH(x, b.PHTypes[x.Idx-1])
	}
	if x.Op == OpConst && x.Val == nil {
		return x, nil
	}
	return b.coerce(x, types.TString)
}

// fold evaluates constant expressions at bind time.
func (b *Binder) fold(x *Scalar) *Scalar {
	switch x.Op {
	case OpCol, OpConst, OpPlaceholder, OpSubquery, OpExists, OpInSubquery:
		return x
	case OpFunc:
		if x.Def.Volatile {
			return x
		}
	}
	for _, a := range x.Args {
		if a.Op != OpConst {
			return x
		}
	}
	if b.Eval == nil {
		return x
	}
	e, err := Compile(x, nil, nil)
	if err != nil {
		return x
	}
	d, err := exec.EvalRow(b.Eval, e, nil, nil)
	if err != nil {
		return x // surface the error at execution time
	}
	return constOf(d, x.T)
}

func (b *Binder) boolExpr(e ast.Expr, s *scope) (*Scalar, error) {
	x, err := b.expr(e, s)
	if err != nil {
		return nil, err
	}
	x, err = b.coerce(x, types.TBool)
	if err != nil {
		return nil, err
	}
	if x.T.Family != types.Bool {
		return nil, pgerr.New(pgerr.DatatypeMismatch, "argument must be type boolean, not type %s", x.T)
	}
	return x, nil
}

// unify coerces all expressions to one common type.
func (b *Binder) unify(xs []*Scalar) (types.T, error) {
	t := types.TUnknown
	var err error
	for _, x := range xs {
		if t, err = unifyTypes(t, x.T); err != nil {
			return t, err
		}
	}
	if t.Family == types.Unknown {
		// all untyped: are they all NULL?
		allNull := true
		for _, x := range xs {
			allNull = allNull && x.Op == OpConst && x.Val == nil
		}
		if allNull {
			return t, nil
		}
		t = types.TString
	}
	for i, x := range xs {
		if xs[i], err = b.coerce(x, t); err != nil {
			return t, err
		}
	}
	return t, nil
}

func (b *Binder) exprTyped(e ast.Expr, s *scope) (*Scalar, error) {
	x, err := b.expr(e, s)
	if err != nil {
		return nil, err
	}
	return b.finalize(x)
}

func (b *Binder) exprs(es []ast.Expr, s *scope) ([]*Scalar, error) {
	out := make([]*Scalar, len(es))
	for i, e := range es {
		x, err := b.expr(e, s)
		if err != nil {
			return nil, err
		}
		out[i] = x
	}
	return out, nil
}

func notOf(x *Scalar) *Scalar { return &Scalar{Op: OpNot, T: types.TBool, Args: []*Scalar{x}} }

func (b *Binder) expr(e ast.Expr, s *scope) (*Scalar, error) {
	if b.agg != nil {
		if x, ok, err := b.agg.lookup(b, e, s); err != nil || ok {
			return x, err
		}
	}
	switch e := e.(type) {
	case *ast.ColumnRef:
		c, local, err := b.resolve(s, e.Table, e.Column)
		if err != nil {
			return nil, err
		}
		if b.agg != nil && local && !b.agg.isGroupCol(c.id) {
			return nil, pgerr.New(pgerr.GroupingError,
				"column %q must appear in the GROUP BY clause or be used in an aggregate function", e.Column)
		}
		return colRef(c.id, c.t), nil
	case *ast.Star:
		return nil, pgerr.New(pgerr.SyntaxError, "* is not allowed here")
	case *ast.NumLit:
		if !e.IsFloat {
			if v, err := e.Int64(); err == nil {
				return constOf(v, types.TInt8), nil
			}
		}
		f, err := e.Float64()
		if err != nil {
			return nil, pgerr.New(pgerr.InvalidTextRepresentation, "invalid number %q", e.Text)
		}
		return constOf(f, types.TDecimal), nil
	case *ast.StrLit:
		return constOf(e.Value, types.TUnknown), nil
	case *ast.BoolLit:
		return constOf(e.Value, types.TBool), nil
	case *ast.NullLit:
		return constOf(nil, types.TUnknown), nil
	case *ast.DefaultVal:
		return nil, pgerr.New(pgerr.SyntaxError, "DEFAULT is not allowed in this context")
	case *ast.Placeholder:
		if e.Index < 1 || e.Index > len(b.PHTypes) {
			return nil, pgerr.New(pgerr.UndefinedParameter, "there is no parameter $%d", e.Index)
		}
		x := &Scalar{Op: OpPlaceholder, Idx: e.Index}
		if t := b.PHTypes[e.Index-1]; t.Family != types.Unknown {
			return b.setPH(x, t)
		}
		return x, nil
	case *ast.UnaryExpr:
		return b.unary(e, s)
	case *ast.BinaryExpr:
		return b.binary(e, s)
	case *ast.IsExpr:
		x, err := b.expr(e.Expr, s)
		if err != nil {
			return nil, err
		}
		var r *Scalar
		if e.What == ast.IsNull {
			if x, err = b.finalize(x); err != nil {
				return nil, err
			}
			return b.fold(&Scalar{Op: OpIsNull, T: types.TBool, Args: []*Scalar{x}, Not: e.Not}), nil
		}
		if x, err = b.coerce(x, types.TBool); err != nil {
			return nil, err
		}
		def, name := defIsTrue, "is_true"
		if e.What == ast.IsFalse {
			def, name = defIsFalse, "is_false"
		}
		r = b.fold(&Scalar{Op: OpFunc, T: types.TBool, Args: []*Scalar{x}, Def: def, Name: name})
		if e.Not {
			r = b.fold(notOf(r))
		}
		return r, nil
	case *ast.BetweenExpr:
		lo, err := b.cmp(ast.OpGe, e.Expr, e.Low, s)
		if err != nil {
			return nil, err
		}
		hi, err := b.cmp(ast.OpLe, e.Expr, e.High, s)
		if err != nil {
			return nil, err
		}
		r := b.fold(&Scalar{Op: OpAnd, T: types.TBool, Args: []*Scalar{lo, hi}})
		if e.Not {
			r = b.fold(notOf(r))
		}
		return r, nil
	case *ast.InExpr:
		return b.in(e, s)
	case *ast.ExistsExpr:
		sub, err := b.subquery(e.Subquery, s)
		if err != nil {
			return nil, err
		}
		return &Scalar{Op: OpExists, T: types.TBool, Sub: sub}, nil
	case *ast.SubqueryExpr:
		sub, err := b.subquery(e.Select, s)
		if err != nil {
			return nil, err
		}
		if len(sub.Rel.Cols) != 1 {
			return nil, pgerr.New(pgerr.SyntaxError, "subquery must return only one column")
		}
		return &Scalar{Op: OpSubquery, T: b.MD.Type(sub.Rel.Cols[0]), Sub: sub}, nil
	case *ast.CaseExpr:
		return b.caseExpr(e, s)
	case *ast.CastExpr:
		t, err := types.FromAST(e.Type)
		if err != nil {
			return nil, err
		}
		x, err := b.expr(e.Expr, s)
		if err != nil {
			return nil, err
		}
		if x.T.Family == types.Unknown {
			if x, err = b.coerce(x, t); err != nil {
				return nil, err
			}
		}
		if x.T == t {
			return x, nil
		}
		if !types.CanCast(x.T, t) {
			return nil, pgerr.New(pgerr.DatatypeMismatch, "cannot cast type %s to %s", x.T, t)
		}
		return b.fold(&Scalar{Op: OpCast, T: t, Args: []*Scalar{x}}), nil
	case *ast.FuncExpr:
		return b.funcExpr(e, s)
	case *ast.Tuple:
		if len(e.Exprs) == 1 {
			return b.expr(e.Exprs[0], s)
		}
		return nil, pgerr.New(pgerr.FeatureNotSupported, "row/tuple expressions are not supported")
	}
	return nil, pgerr.New(pgerr.FeatureNotSupported, "unsupported expression %T", e)
}

func (b *Binder) unary(e *ast.UnaryExpr, s *scope) (*Scalar, error) {
	if e.Op == ast.OpNot {
		x, err := b.boolExpr(e.Expr, s)
		if err != nil {
			return nil, err
		}
		return b.fold(notOf(x)), nil
	}
	x, err := b.expr(e.Expr, s)
	if err != nil {
		return nil, err
	}
	if x.T.Family == types.Unknown {
		if x, err = b.coerce(x, types.TDecimal); err != nil {
			return nil, err
		}
	}
	if !x.T.IsNumeric() {
		return nil, pgerr.New(pgerr.UndefinedFunction, "operator does not exist: -%s", x.T)
	}
	if e.Op == ast.OpPlus {
		return x, nil
	}
	var zero types.Datum = int64(0)
	if x.T.Phys() == types.PhysF64 {
		zero = float64(0)
	}
	t := x.T
	if t.Family == types.Int {
		t = types.TInt8
	}
	return b.fold(&Scalar{Op: OpArith, T: t, BinOp: ast.OpSub, Args: []*Scalar{constOf(zero, x.T), x}}), nil
}

func (b *Binder) cmp(op ast.BinaryOp, le, re ast.Expr, s *scope) (*Scalar, error) {
	xs, err := b.exprs([]ast.Expr{le, re}, s)
	if err != nil {
		return nil, err
	}
	if _, err := b.unify(xs); err != nil {
		return nil, pgerr.New(pgerr.UndefinedFunction, "operator does not exist: %s %s %s", xs[0].T, op, xs[1].T)
	}
	return b.fold(&Scalar{Op: OpCmp, T: types.TBool, BinOp: op, Args: xs}), nil
}

func (b *Binder) toString(x *Scalar) (*Scalar, error) {
	if x.T.Family == types.Unknown {
		return b.coerce(x, types.TString)
	}
	if x.T.Family == types.String {
		return x, nil
	}
	return b.fold(&Scalar{Op: OpCast, T: types.TString, Args: []*Scalar{x}}), nil
}

func (b *Binder) binary(e *ast.BinaryExpr, s *scope) (*Scalar, error) {
	switch e.Op {
	case ast.OpAnd, ast.OpOr:
		l, err := b.boolExpr(e.Left, s)
		if err != nil {
			return nil, err
		}
		r, err := b.boolExpr(e.Right, s)
		if err != nil {
			return nil, err
		}
		op := OpAnd
		if e.Op == ast.OpOr {
			op = OpOr
		}
		var args []*Scalar
		for _, x := range []*Scalar{l, r} {
			if x.Op == op {
				args = append(args, x.Args...)
			} else {
				args = append(args, x)
			}
		}
		return b.fold(&Scalar{Op: op, T: types.TBool, Args: args}), nil
	case ast.OpEq, ast.OpNe, ast.OpLt, ast.OpLe, ast.OpGt, ast.OpGe:
		return b.cmp(e.Op, e.Left, e.Right, s)
	}
	xs, err := b.exprs([]ast.Expr{e.Left, e.Right}, s)
	if err != nil {
		return nil, err
	}
	l, r := xs[0], xs[1]
	switch e.Op {
	case ast.OpIsDistinctFrom, ast.OpIsNotDistinctFrom:
		if _, err := b.unify(xs); err != nil {
			return nil, err
		}
		x := b.fold(&Scalar{Op: OpFunc, T: types.TBool, Args: xs, Def: defDistinct, Name: "is_distinct_from"})
		if e.Op == ast.OpIsNotDistinctFrom {
			x = b.fold(notOf(x))
		}
		return x, nil
	case ast.OpLike, ast.OpNotLike, ast.OpILike, ast.OpNotILike:
		for i := range xs {
			if xs[i], err = b.coerce(xs[i], types.TString); err != nil {
				return nil, err
			}
			if xs[i].T.Family != types.String {
				return nil, pgerr.New(pgerr.UndefinedFunction, "LIKE requires text operands")
			}
		}
		def, name := defLike, "like"
		if e.Op == ast.OpILike || e.Op == ast.OpNotILike {
			def, name = defILike, "ilike"
		}
		x := b.fold(&Scalar{Op: OpFunc, T: types.TBool, Args: xs, Def: def, Name: name})
		if e.Op == ast.OpNotLike || e.Op == ast.OpNotILike {
			x = b.fold(notOf(x))
		}
		return x, nil
	case ast.OpConcat:
		for i := range xs {
			if xs[i], err = b.toString(xs[i]); err != nil {
				return nil, err
			}
		}
		return b.fold(&Scalar{Op: OpFunc, T: types.TString, Args: xs, Def: defConcat, Name: "concat"}), nil
	}
	// arithmetic
	lf, rf := l.T.Family, r.T.Family
	var t types.T
	switch {
	case lf == types.Date && (rf == types.Int || rf == types.Unknown) && (e.Op == ast.OpAdd || e.Op == ast.OpSub):
		if xs[1], err = b.coerce(r, types.TInt8); err != nil {
			return nil, err
		}
		t = types.TDate
	case rf == types.Date && (lf == types.Int || lf == types.Unknown) && e.Op == ast.OpAdd:
		if xs[0], err = b.coerce(l, types.TInt8); err != nil {
			return nil, err
		}
		t = types.TDate
	case (lf == types.Date || lf == types.Timestamp) && (rf == lf || rf == types.Unknown) && e.Op == ast.OpSub && lf == types.Date:
		if xs[1], err = b.coerce(r, l.T); err != nil {
			return nil, err
		}
		t = types.TInt8
	default:
		if lf == types.Unknown && rf == types.Unknown {
			if xs[0], err = b.coerce(l, types.TDecimal); err != nil {
				return nil, err
			}
		}
		if t, err = b.unify(xs); err != nil || !t.IsNumeric() {
			return nil, pgerr.New(pgerr.UndefinedFunction, "operator does not exist: %s %s %s", l.T, e.Op, r.T)
		}
		switch t.Family {
		case types.Int:
			t = types.TInt8
			if e.Op == ast.OpPow {
				t = types.TFloat
				for i := range xs {
					if xs[i], err = b.coerce(xs[i], t); err != nil {
						return nil, err
					}
				}
			}
		case types.Decimal:
			t = types.TDecimal
		}
	}
	return b.fold(&Scalar{Op: OpArith, T: t, BinOp: e.Op, Args: xs}), nil
}

func (b *Binder) in(e *ast.InExpr, s *scope) (*Scalar, error) {
	l, err := b.expr(e.Expr, s)
	if err != nil {
		return nil, err
	}
	if e.Subquery != nil {
		sub, err := b.subquery(e.Subquery, s)
		if err != nil {
			return nil, err
		}
		if len(sub.Rel.Cols) != 1 {
			return nil, pgerr.New(pgerr.SyntaxError, "subquery has too many columns")
		}
		st := b.MD.Type(sub.Rel.Cols[0])
		if l.T.Family == types.Unknown {
			if l, err = b.coerce(l, st); err != nil {
				return nil, err
			}
		}
		if st.Family != types.Unknown && l.T.Phys() != st.Phys() {
			ut, err := unifyTypes(l.T, st)
			if err != nil {
				return nil, err
			}
			if l, err = b.coerce(l, ut); err != nil {
				return nil, err
			}
			if ut.Phys() != st.Phys() {
				// cast the subquery output
				c := sub.Rel.Cols[0]
				nc := b.MD.Add(b.MD.Col(c).Name, ut)
				sub.Rel = &Rel{Op: RProject, In: []*Rel{sub.Rel}, Cols: []ColID{nc},
					Exprs: []*Scalar{{Op: OpCast, T: ut, Args: []*Scalar{colRef(c, st)}}}}
			}
		}
		return &Scalar{Op: OpInSubquery, T: types.TBool, Args: []*Scalar{l}, Sub: sub, Not: e.Not}, nil
	}
	items, err := b.exprs(e.List, s)
	if err != nil {
		return nil, err
	}
	xs := append([]*Scalar{l}, items...)
	if _, err := b.unify(xs); err != nil {
		return nil, err
	}
	return b.fold(&Scalar{Op: OpIn, T: types.TBool, Args: xs, Not: e.Not}), nil
}

func (b *Binder) caseExpr(e *ast.CaseExpr, s *scope) (*Scalar, error) {
	var conds, results []*Scalar
	for _, w := range e.Whens {
		var c *Scalar
		var err error
		if e.Operand != nil {
			c, err = b.cmp(ast.OpEq, e.Operand, w.Cond, s)
		} else {
			c, err = b.boolExpr(w.Cond, s)
		}
		if err != nil {
			return nil, err
		}
		r, err := b.expr(w.Result, s)
		if err != nil {
			return nil, err
		}
		conds = append(conds, c)
		results = append(results, r)
	}
	if e.Else != nil {
		r, err := b.expr(e.Else, s)
		if err != nil {
			return nil, err
		}
		results = append(results, r)
	}
	t, err := b.unify(results)
	if err != nil {
		return nil, err
	}
	out := &Scalar{Op: OpCase, T: t}
	for i, c := range conds {
		out.Args = append(out.Args, c, results[i])
	}
	if e.Else != nil {
		out.Args = append(out.Args, results[len(results)-1])
	}
	return b.fold(out), nil
}

func (b *Binder) funcExpr(e *ast.FuncExpr, s *scope) (*Scalar, error) {
	if e.IsAggregate() {
		if e.Name == "string_agg" || e.Name == "array_agg" {
			return nil, pgerr.New(pgerr.FeatureNotSupported, "aggregate %s is not supported", e.Name)
		}
		return nil, pgerr.New(pgerr.GroupingError, "aggregate function %s() is not allowed here", e.Name)
	}
	def := exec.Funcs[e.Name]
	if def == nil {
		return nil, pgerr.New(pgerr.UndefinedFunction, "function %s() does not exist", e.Name)
	}
	if e.Star || e.Distinct {
		return nil, pgerr.New(pgerr.SyntaxError, "%s is not an aggregate function", e.Name)
	}
	if len(e.Args) < def.MinArgs || (def.MaxArgs >= 0 && len(e.Args) > def.MaxArgs) {
		return nil, pgerr.New(pgerr.UndefinedFunction, "function %s() does not accept %d arguments", e.Name, len(e.Args))
	}
	args, err := b.exprs(e.Args, s)
	if err != nil {
		return nil, err
	}
	argT := func(i int) types.T {
		if len(def.ArgT) == 0 {
			return types.TString
		}
		return def.ArgT[min(i, len(def.ArgT)-1)]
	}
	if def.Unify {
		if _, err := b.unify(args); err != nil {
			return nil, err
		}
	}
	ts := make([]types.T, len(args))
	for i := range args {
		switch {
		case def.Coerce:
			want := argT(i)
			if args[i].T.Family == types.Unknown || args[i].T.Family == want.Family {
				args[i], err = b.coerce(args[i], want)
			} else if types.CanCast(args[i].T, want) {
				args[i] = b.fold(&Scalar{Op: OpCast, T: want, Args: []*Scalar{args[i]}})
			} else {
				err = pgerr.New(pgerr.UndefinedFunction, "function %s(%s) does not exist", e.Name, args[i].T)
			}
		case args[i].T.Family == types.Unknown && !(args[i].Op == OpConst && args[i].Val == nil):
			args[i], err = b.coerce(args[i], argT(i))
		}
		if err != nil {
			return nil, err
		}
		ts[i] = args[i].T
	}
	name := strings.ToLower(e.Name)
	return b.fold(&Scalar{Op: OpFunc, T: def.Ret(ts), Args: args, Def: def, Name: name}), nil
}

func (b *Binder) subquery(sel ast.SelectStatement, s *scope) (*Subquery, error) {
	outer := &[]ColID{}
	saved := b.agg
	b.agg = nil
	rel, _, err := b.selectStmt(sel, &scope{parent: s, outer: outer})
	b.agg = saved
	if err != nil {
		return nil, err
	}
	sub := &Subquery{Rel: rel}
	seen := ColSet{}
	for _, c := range *outer {
		if !seen.Has(c) {
			seen.Add(c)
			sub.Outer = append(sub.Outer, c)
		}
	}
	return sub, nil
}
