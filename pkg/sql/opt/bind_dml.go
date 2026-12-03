package opt

import (
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/parser"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// SetItem assigns Expr to the table column at position Pos.
type SetItem struct {
	Pos  int
	Expr *Scalar
}

// Conflict is ON CONFLICT / UPSERT handling.
type Conflict struct {
	DoNothing bool
	Index     *catalog.Index // arbiter (PK or unique index); nil = any
	Excluded  []ColID        // one per table column: the proposed row
	Set       []SetItem      // over TableCols ++ Excluded
	Where     *Scalar
}

// Mutation is a bound INSERT / UPDATE / DELETE.
type Mutation struct {
	Table *catalog.Table
	MD    *Metadata
	// TableCols has one column ID per entry of Table.Columns (all states);
	// Set / Returning expressions are compiled against this layout.
	TableCols []ColID
	// Input: INSERT source rows (one column per InsertPos entry), or the
	// rows to UPDATE / DELETE (columns = TableCols).
	Input      *Rel
	InsertPos  []int
	Set        []SetItem
	OnConflict *Conflict
	Returning  []*Scalar
	RetNames   []string
}

func (b *Binder) tableScope(name ast.TableName, alias string) (*catalog.Table, []ColID, *scope, error) {
	if name.Schema != "" && name.Schema != "public" {
		return nil, nil, nil, pgerr.New(pgerr.UndefinedTable, "relation \"%s.%s\" does not exist", name.Schema, name.Name)
	}
	t, err := b.Cat.ResolveTable(b.Ctx, name.Name)
	if err != nil {
		return nil, nil, nil, err
	}
	if alias == "" {
		alias = name.Name
	}
	sc := &scope{}
	cols := make([]ColID, len(t.Columns))
	for i := range t.Columns {
		c := &t.Columns[i]
		cols[i] = b.MD.Add(c.Name, c.Type)
		if c.State == catalog.Public {
			sc.cols = append(sc.cols, scopeCol{table: alias, name: c.Name, id: cols[i], t: c.Type, hidden: c.Hidden})
		}
	}
	return t, cols, sc, nil
}

func (b *Binder) returning(m *Mutation, items []*ast.SelectExpr, sc *scope) error {
	for _, it := range items {
		if st, ok := it.Expr.(*ast.Star); ok {
			for _, c := range sc.cols {
				if !c.hidden && (st.Table == "" || st.Table == c.table) {
					m.Returning = append(m.Returning, colRef(c.id, c.t))
					m.RetNames = append(m.RetNames, c.name)
				}
			}
			continue
		}
		x, err := b.exprTyped(it.Expr, sc)
		if err != nil {
			return err
		}
		name := it.As
		if name == "" {
			name = exprName(it.Expr)
		}
		m.Returning = append(m.Returning, x)
		m.RetNames = append(m.RetNames, name)
	}
	return nil
}

func (b *Binder) setItems(t *catalog.Table, us []*ast.UpdateExpr, sc *scope) ([]SetItem, error) {
	var out []SetItem
	seen := map[int]bool{}
	for _, u := range us {
		c := t.PublicCol(u.Column)
		if c == nil {
			return nil, pgerr.New(pgerr.UndefinedColumn, "column %q of relation %q does not exist", u.Column, t.Name)
		}
		pos := t.ColPos(c.ID)
		if seen[pos] {
			return nil, pgerr.New(pgerr.SyntaxError, "multiple assignments to same column %q", u.Column)
		}
		seen[pos] = true
		e := u.Expr
		if _, ok := e.(*ast.DefaultVal); ok {
			e = &ast.NullLit{}
			if c.Default != "" {
				d, err := parser.ParseExpr(c.Default)
				if err != nil {
					return nil, err
				}
				e = d
			}
		}
		x, err := b.expr(e, sc)
		if err != nil {
			return nil, err
		}
		if x, err = b.assignable(x, c); err != nil {
			return nil, err
		}
		out = append(out, SetItem{Pos: pos, Expr: x})
	}
	return out, nil
}

// assignable types an untyped expression as the column type and checks that
// a typed one can be assigned to it (the cast itself happens per row).
func (b *Binder) assignable(x *Scalar, c *catalog.Column) (*Scalar, error) {
	if x.T.Family == types.Unknown {
		return b.coerce(x, c.Type)
	}
	if x.T.Family != c.Type.Family && !(x.T.IsNumeric() && c.Type.IsNumeric()) &&
		!(x.T.Family == types.String || c.Type.Family == types.String) &&
		!((x.T.Family == types.Date || x.T.Family == types.Timestamp) && (c.Type.Family == types.Date || c.Type.Family == types.Timestamp)) {
		return nil, pgerr.New(pgerr.DatatypeMismatch, "column %q is of type %s but expression is of type %s", c.Name, c.Type, x.T)
	}
	return x, nil
}

// BindInsert binds INSERT / UPSERT.
func (b *Binder) BindInsert(ins *ast.Insert) (*Mutation, error) {
	t, cols, sc, err := b.tableScope(ins.Table, ins.Alias)
	if err != nil {
		return nil, err
	}
	m := &Mutation{Table: t, MD: b.MD, TableCols: cols}
	var targets []*catalog.Column
	if ins.Columns != nil {
		seen := map[string]bool{}
		for _, n := range ins.Columns {
			c := t.PublicCol(n)
			if c == nil {
				return nil, pgerr.New(pgerr.UndefinedColumn, "column %q of relation %q does not exist", n, t.Name)
			}
			if seen[n] {
				return nil, pgerr.New(pgerr.DuplicateColumn, "column %q specified more than once", n)
			}
			seen[n] = true
			targets = append(targets, c)
		}
	} else {
		for i := range t.Columns {
			if c := &t.Columns[i]; c.State == catalog.Public && !c.Hidden {
				targets = append(targets, c)
			}
		}
	}
	switch rows := ins.Rows.(type) {
	case nil:
		m.Input = &Rel{Op: RValues, Rows: [][]*Scalar{{}}}
		targets = nil
	case *ast.ValuesClause:
		v := &ast.ValuesClause{Rows: make([][]ast.Expr, len(rows.Rows))}
		for i, r := range rows.Rows {
			if len(r) > len(targets) {
				return nil, pgerr.New(pgerr.SyntaxError, "INSERT has more expressions than target columns")
			}
			v.Rows[i] = make([]ast.Expr, len(r))
			for j, e := range r {
				if _, ok := e.(*ast.DefaultVal); ok {
					e = &ast.NullLit{}
					if d := targets[j].Default; d != "" {
						if e, err = parser.ParseExpr(d); err != nil {
							return nil, err
						}
					}
				}
				v.Rows[i][j] = e
			}
		}
		hints := make([]types.T, len(targets))
		for i, c := range targets {
			hints[i] = c.Type
		}
		if m.Input, _, err = b.values(v, nil, hints); err != nil {
			return nil, err
		}
	default:
		if m.Input, _, err = b.selectStmt(rows, nil); err != nil {
			return nil, err
		}
	}
	n := len(m.Input.Cols)
	if n > len(targets) {
		return nil, pgerr.New(pgerr.SyntaxError, "INSERT has more expressions than target columns")
	}
	if n < len(targets) {
		if ins.Columns != nil {
			return nil, pgerr.New(pgerr.SyntaxError, "INSERT has more target columns than expressions")
		}
		targets = targets[:n]
	}
	for i, c := range targets {
		st := b.MD.Type(m.Input.Cols[i])
		if _, err := b.assignable(&Scalar{Op: OpCol, T: st}, c); err != nil && st.Family != types.Unknown {
			return nil, err
		}
		m.InsertPos = append(m.InsertPos, t.ColPos(c.ID))
	}

	if ins.Upsert || ins.OnConflict != nil {
		cf := &Conflict{}
		m.OnConflict = cf
		esc := &scope{cols: append([]scopeCol{}, sc.cols...)}
		cf.Excluded = make([]ColID, len(t.Columns))
		for i := range t.Columns {
			c := &t.Columns[i]
			cf.Excluded[i] = b.MD.Add(c.Name, c.Type)
			if c.State == catalog.Public {
				esc.cols = append(esc.cols, scopeCol{table: "excluded", name: c.Name, id: cf.Excluded[i], t: c.Type, hidden: true})
			}
		}
		if ins.Upsert {
			cf.Index = &t.PK
			for _, pos := range m.InsertPos {
				c := &t.Columns[pos]
				if !t.IsPKCol(c.ID) {
					cf.Set = append(cf.Set, SetItem{Pos: pos, Expr: colRef(cf.Excluded[pos], c.Type)})
				}
			}
		} else {
			oc := ins.OnConflict
			cf.DoNothing = oc.DoNothing
			if len(oc.Columns) > 0 {
				var ids []uint32
				for _, n := range oc.Columns {
					c := t.PublicCol(n)
					if c == nil {
						return nil, pgerr.New(pgerr.UndefinedColumn, "column %q does not exist", n)
					}
					ids = append(ids, c.ID)
				}
				match := func(x *catalog.Index) bool {
					if len(x.KeyCols) != len(ids) {
						return false
					}
					for _, id := range ids {
						found := false
						for _, k := range x.KeyCols {
							found = found || k == id
						}
						if !found {
							return false
						}
					}
					return true
				}
				if match(&t.PK) {
					cf.Index = &t.PK
				}
				for i := range t.Indexes {
					if x := &t.Indexes[i]; cf.Index == nil && x.Unique && x.State == catalog.Public && match(x) {
						cf.Index = x
					}
				}
				if cf.Index == nil {
					return nil, pgerr.New(pgerr.InvalidColumnDefinition,
						"there is no unique or exclusion constraint matching the ON CONFLICT specification")
				}
			} else if !oc.DoNothing {
				return nil, pgerr.New(pgerr.SyntaxError, "ON CONFLICT DO UPDATE requires a conflict target")
			}
			if !oc.DoNothing {
				if cf.Set, err = b.setItems(t, oc.Updates, esc); err != nil {
					return nil, err
				}
				if oc.Where != nil {
					if cf.Where, err = b.boolExpr(oc.Where, esc); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if err := b.returning(m, ins.Returning, sc); err != nil {
		return nil, err
	}
	b.finishPlaceholders()
	return m, nil
}

func (b *Binder) mutationInput(m *Mutation, where ast.Expr, sc *scope) error {
	ids := make([]uint32, len(m.Table.Columns))
	for i := range m.Table.Columns {
		ids[i] = m.Table.Columns[i].ID
	}
	m.Input = &Rel{Op: RScan, Table: m.Table, Alias: m.Table.Name, Cols: m.TableCols, ColIDs: ids, ForMutation: true}
	if where != nil {
		w, err := b.boolExpr(where, sc)
		if err != nil {
			return err
		}
		m.Input = &Rel{Op: RSelect, In: []*Rel{m.Input}, Cols: m.TableCols, Filters: conjuncts(w, nil)}
	}
	return nil
}

// BindUpdate binds UPDATE.
func (b *Binder) BindUpdate(u *ast.Update) (*Mutation, error) {
	t, cols, sc, err := b.tableScope(u.Table, u.Alias)
	if err != nil {
		return nil, err
	}
	m := &Mutation{Table: t, MD: b.MD, TableCols: cols}
	if m.Set, err = b.setItems(t, u.Set, sc); err != nil {
		return nil, err
	}
	if err := b.mutationInput(m, u.Where, sc); err != nil {
		return nil, err
	}
	if err := b.returning(m, u.Returning, sc); err != nil {
		return nil, err
	}
	b.finishPlaceholders()
	return m, nil
}

// BindDelete binds DELETE.
func (b *Binder) BindDelete(d *ast.Delete) (*Mutation, error) {
	t, cols, sc, err := b.tableScope(d.Table, d.Alias)
	if err != nil {
		return nil, err
	}
	m := &Mutation{Table: t, MD: b.MD, TableCols: cols}
	if err := b.mutationInput(m, d.Where, sc); err != nil {
		return nil, err
	}
	if err := b.returning(m, d.Returning, sc); err != nil {
		return nil, err
	}
	b.finishPlaceholders()
	return m, nil
}

// BindDefault binds a column DEFAULT expression (no column references).
func (b *Binder) BindDefault(c *catalog.Column) (*Scalar, error) {
	if c.Default == "" {
		return constOf(nil, c.Type), nil
	}
	e, err := parser.ParseExpr(c.Default)
	if err != nil {
		return nil, err
	}
	x, err := b.expr(e, &scope{})
	if err != nil {
		return nil, err
	}
	if x.T.Family == types.Unknown {
		return b.coerce(x, c.Type)
	}
	return x, nil
}
