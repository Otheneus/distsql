// Package opt binds SQL ASTs into a logical plan, optimizes it with a
// cost-based optimizer and builds vectorized operator trees (pkg/sql/exec).
package opt

import (
	"fmt"
	"strings"

	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// ColID identifies a column within one statement. Every table instance in
// FROM and every computed expression gets fresh IDs, so plans can be
// reordered freely without positional remapping.
type ColID int32

type ColMeta struct {
	Name string
	T    types.T
}

// Metadata holds the columns of a statement.
type Metadata struct{ cols []ColMeta }

func (m *Metadata) Add(name string, t types.T) ColID {
	m.cols = append(m.cols, ColMeta{name, t})
	return ColID(len(m.cols))
}
func (m *Metadata) Col(id ColID) *ColMeta { return &m.cols[id-1] }
func (m *Metadata) Type(id ColID) types.T { return m.cols[id-1].T }
func (m *Metadata) Types(ids []ColID) []types.T {
	ts := make([]types.T, len(ids))
	for i, id := range ids {
		ts[i] = m.Type(id)
	}
	return ts
}

// ColSet is a set of column IDs.
type ColSet map[ColID]struct{}

func (s ColSet) Add(c ColID)      { s[c] = struct{}{} }
func (s ColSet) Has(c ColID) bool { _, ok := s[c]; return ok }
func (s ColSet) SubsetOf(o ColSet) bool {
	for c := range s {
		if !o.Has(c) {
			return false
		}
	}
	return true
}
func setOf(cols []ColID) ColSet {
	s := make(ColSet, len(cols))
	for _, c := range cols {
		s.Add(c)
	}
	return s
}

type Op uint8

const (
	OpCol Op = iota
	OpConst
	OpPlaceholder
	OpCmp    // BinOp in {Eq,Ne,Lt,Le,Gt,Ge}
	OpAnd    // n-ary
	OpOr     // n-ary
	OpNot    // 1 arg
	OpIsNull // Not => IS NOT NULL
	OpIn     // Args[0] [NOT] IN (Args[1:])
	OpArith  // BinOp in {Add,Sub,Mul,Div,Mod,Pow}
	OpCase   // cond,then pairs, optional trailing else
	OpCast
	OpFunc       // Def.Fn applied row-wise; Name for display
	OpSubquery   // scalar subquery
	OpExists     // Not => NOT EXISTS
	OpInSubquery // Args[0] [NOT] IN (subquery)
)

// Scalar is a typed scalar expression.
type Scalar struct {
	Op    Op
	T     types.T
	Args  []*Scalar
	Col   ColID        // OpCol
	Val   types.Datum  // OpConst
	Idx   int          // OpPlaceholder (1-based)
	BinOp ast.BinaryOp // OpCmp, OpArith
	Not   bool
	Name  string
	Def   *exec.FuncDef
	Sub   *Subquery
}

// Subquery is a subquery used in an expression.
type Subquery struct {
	Rel   *Rel
	Outer []ColID // columns of enclosing queries referenced inside
}

func colRef(id ColID, t types.T) *Scalar { return &Scalar{Op: OpCol, T: t, Col: id} }
func constOf(d types.Datum, t types.T) *Scalar {
	return &Scalar{Op: OpConst, T: t, Val: d}
}

// addCols collects the columns referenced by s (including correlated
// references of subqueries).
func (s *Scalar) addCols(set ColSet) {
	if s == nil {
		return
	}
	if s.Op == OpCol {
		set.Add(s.Col)
	}
	if s.Sub != nil {
		for _, c := range s.Sub.Outer {
			set.Add(c)
		}
	}
	for _, a := range s.Args {
		a.addCols(set)
	}
}

func (s *Scalar) cols() ColSet {
	set := ColSet{}
	s.addCols(set)
	return set
}

func (s *Scalar) isConst() bool { return s.Op == OpConst }

// hasSubquery reports whether s contains a subquery.
func (s *Scalar) hasSubquery() bool {
	if s.Sub != nil {
		return true
	}
	for _, a := range s.Args {
		if a.hasSubquery() {
			return true
		}
	}
	return false
}

// conjuncts flattens nested ANDs.
func conjuncts(s *Scalar, out []*Scalar) []*Scalar {
	if s == nil {
		return out
	}
	if s.Op == OpAnd {
		for _, a := range s.Args {
			out = conjuncts(a, out)
		}
		return out
	}
	if s.Op == OpConst && s.Val == true {
		return out
	}
	return append(out, s)
}

func andOf(fs []*Scalar) *Scalar {
	switch len(fs) {
	case 0:
		return nil
	case 1:
		return fs[0]
	}
	return &Scalar{Op: OpAnd, T: types.TBool, Args: fs}
}

// subst returns a copy of s with columns replaced per repl (deep through
// subqueries).
func (s *Scalar) subst(repl map[ColID]*Scalar) *Scalar {
	if s == nil {
		return nil
	}
	if s.Op == OpCol {
		if r, ok := repl[s.Col]; ok {
			return r
		}
		return s
	}
	c := *s
	if len(s.Args) > 0 {
		c.Args = make([]*Scalar, len(s.Args))
		for i, a := range s.Args {
			c.Args[i] = a.subst(repl)
		}
	}
	if s.Sub != nil {
		sub := &Subquery{Rel: s.Sub.Rel.subst(repl)}
		for _, o := range s.Sub.Outer {
			if _, ok := repl[o]; !ok {
				sub.Outer = append(sub.Outer, o)
			}
		}
		c.Sub = sub
	}
	return &c
}

type RelOp uint8

const (
	RScan RelOp = iota
	RSelect
	RProject
	RJoin
	RGroupBy
	RDistinct
	RSort
	RLimit
	RSetOp
	RValues
)

type Agg struct {
	Fn       string
	Arg      *Scalar // nil for count(*)
	Distinct bool
	T        types.T
}

type Ordering struct {
	Col        ColID
	Desc       bool
	NullsFirst bool
}

// Rel is a logical relational expression.
type Rel struct {
	Op   RelOp
	In   []*Rel
	Cols []ColID // output columns

	// RScan
	Table       *catalog.Table
	Alias       string
	ColIDs      []uint32 // table column IDs, parallel to Cols
	ForMutation bool     // all columns are needed (UPDATE/DELETE)

	Filters  []*Scalar    // RSelect: conjuncts; RJoin: ON conjuncts
	JoinKind ast.JoinKind // RJoin: JoinInner/JoinLeft/JoinRight/JoinFull

	Exprs []*Scalar // RProject, parallel to Cols

	GroupExprs []*Scalar // RGroupBy: Cols[:len(GroupExprs)]
	Aggs       []Agg     // RGroupBy: Cols[len(GroupExprs):]

	Order []Ordering // RSort

	Limit, Offset int64 // RLimit; Limit < 0 = none

	SetKind ast.SetOpKind // RSetOp
	All     bool

	Rows [][]*Scalar // RValues
}

func substList(l []*Scalar, repl map[ColID]*Scalar) []*Scalar {
	if l == nil {
		return nil
	}
	out := make([]*Scalar, len(l))
	for i, s := range l {
		out[i] = s.subst(repl)
	}
	return out
}

// subst deep-copies r replacing column references (used to bind correlated
// subqueries to the current outer row).
func (r *Rel) subst(repl map[ColID]*Scalar) *Rel {
	c := *r
	c.In = make([]*Rel, len(r.In))
	for i, in := range r.In {
		c.In[i] = in.subst(repl)
	}
	c.Filters = substList(r.Filters, repl)
	c.Exprs = substList(r.Exprs, repl)
	c.GroupExprs = substList(r.GroupExprs, repl)
	if r.Aggs != nil {
		c.Aggs = make([]Agg, len(r.Aggs))
		for i, a := range r.Aggs {
			a.Arg = a.Arg.subst(repl)
			c.Aggs[i] = a
		}
	}
	if r.Rows != nil {
		c.Rows = make([][]*Scalar, len(r.Rows))
		for i, row := range r.Rows {
			c.Rows[i] = substList(row, repl)
		}
	}
	return &c
}

// walkScalars calls fn for every scalar directly owned by r and its inputs.
func (r *Rel) walkScalars(fn func(*Scalar)) {
	for _, in := range r.In {
		in.walkScalars(fn)
	}
	for _, s := range r.Filters {
		fn(s)
	}
	for _, s := range r.Exprs {
		fn(s)
	}
	for _, s := range r.GroupExprs {
		fn(s)
	}
	for _, a := range r.Aggs {
		if a.Arg != nil {
			fn(a.Arg)
		}
	}
	for _, row := range r.Rows {
		for _, s := range row {
			fn(s)
		}
	}
}

// Format renders a scalar for EXPLAIN.
func (s *Scalar) Format(md *Metadata) string {
	var b strings.Builder
	s.format(&b, md)
	return b.String()
}

func (s *Scalar) format(b *strings.Builder, md *Metadata) {
	list := func(args []*Scalar, sep string) {
		for i, a := range args {
			if i > 0 {
				b.WriteString(sep)
			}
			a.format(b, md)
		}
	}
	switch s.Op {
	case OpCol:
		b.WriteString(md.Col(s.Col).Name)
	case OpConst:
		switch {
		case s.Val == nil:
			b.WriteString("NULL")
		case s.T.Phys() == types.PhysStr || s.T.Family == types.Date || s.T.Family == types.Timestamp:
			b.WriteString(ast.QuoteString(types.Format(s.Val, s.T)))
		default:
			b.WriteString(types.Format(s.Val, s.T))
		}
	case OpPlaceholder:
		fmt.Fprintf(b, "$%d", s.Idx)
	case OpCmp, OpArith:
		b.WriteByte('(')
		s.Args[0].format(b, md)
		b.WriteString(" " + s.BinOp.String() + " ")
		s.Args[1].format(b, md)
		b.WriteByte(')')
	case OpAnd:
		b.WriteByte('(')
		list(s.Args, " AND ")
		b.WriteByte(')')
	case OpOr:
		b.WriteByte('(')
		list(s.Args, " OR ")
		b.WriteByte(')')
	case OpNot:
		b.WriteString("NOT ")
		s.Args[0].format(b, md)
	case OpIsNull:
		s.Args[0].format(b, md)
		if s.Not {
			b.WriteString(" IS NOT NULL")
		} else {
			b.WriteString(" IS NULL")
		}
	case OpIn:
		s.Args[0].format(b, md)
		if s.Not {
			b.WriteString(" NOT")
		}
		b.WriteString(" IN (")
		list(s.Args[1:], ", ")
		b.WriteByte(')')
	case OpCase:
		b.WriteString("CASE")
		for i := 0; i+1 < len(s.Args); i += 2 {
			b.WriteString(" WHEN ")
			s.Args[i].format(b, md)
			b.WriteString(" THEN ")
			s.Args[i+1].format(b, md)
		}
		if len(s.Args)%2 == 1 {
			b.WriteString(" ELSE ")
			s.Args[len(s.Args)-1].format(b, md)
		}
		b.WriteString(" END")
	case OpCast:
		s.Args[0].format(b, md)
		b.WriteString("::" + s.T.String())
	case OpFunc:
		b.WriteString(s.Name + "(")
		list(s.Args, ", ")
		b.WriteByte(')')
	case OpSubquery:
		b.WriteString("(subquery)")
	case OpExists:
		if s.Not {
			b.WriteString("NOT ")
		}
		b.WriteString("EXISTS (subquery)")
	case OpInSubquery:
		s.Args[0].format(b, md)
		if s.Not {
			b.WriteString(" NOT")
		}
		b.WriteString(" IN (subquery)")
	}
}
