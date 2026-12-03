package sql

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/opt"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

func bindMutation(b *opt.Binder, stmt ast.Statement) (*opt.Mutation, error) {
	switch st := stmt.(type) {
	case *ast.Insert:
		return b.BindInsert(st)
	case *ast.Update:
		return b.BindUpdate(st)
	case *ast.Delete:
		return b.BindDelete(st)
	}
	return nil, pgerr.New(pgerr.InternalError, "not a mutation")
}

// writer applies row changes to the primary index and every secondary index
// according to the index/column states of the descriptor version in use:
//
//	PUBLIC, WRITE_ONLY: entries are inserted, updated and deleted
//	DELETE_ONLY:        entries are only deleted
//
// Deletes are issued even for entries that may not exist yet (index still
// being backfilled) so that they conflict with a concurrent backfill write.
type writer struct {
	ctx *exec.Ctx
	t   *catalog.Table
}

func uniqueErr(t *catalog.Table, x *catalog.Index) error {
	e := pgerr.New(pgerr.UniqueViolation, "duplicate key value violates unique constraint %q", x.Name)
	e.Constraint, e.Table = x.Name, t.Name
	return e
}

func (w *writer) putEntry(x *catalog.Index, k, v []byte) error {
	if !x.Unique {
		return w.ctx.Txn.Put(w.ctx, k, v)
	}
	err := w.ctx.Txn.CPut(w.ctx, k, v, nil)
	if errors.Is(err, kvapi.ErrConditionFailed) {
		return uniqueErr(w.t, x)
	}
	return err
}

func (w *writer) checkNotNull(row []types.Datum) error {
	for i := range w.t.Columns {
		c := &w.t.Columns[i]
		if row[i] == nil && !c.Nullable && c.State == catalog.Public {
			e := pgerr.New(pgerr.NotNullViolation, "null value in column %q violates not-null constraint", c.Name)
			e.Column, e.Table = c.Name, w.t.Name
			return e
		}
	}
	return nil
}

func (w *writer) insert(row []types.Datum) error {
	if err := w.checkNotNull(row); err != nil {
		return err
	}
	err := w.ctx.Txn.CPut(w.ctx, w.t.PrimaryKey(row), w.t.EncodeRowValue(row), nil)
	if errors.Is(err, kvapi.ErrConditionFailed) {
		return uniqueErr(w.t, &w.t.PK)
	}
	if err != nil {
		return err
	}
	for i := range w.t.Indexes {
		x := &w.t.Indexes[i]
		if x.State == catalog.DeleteOnly {
			continue
		}
		k, v := w.t.IndexEntry(x, row)
		if err := w.putEntry(x, k, v); err != nil {
			return err
		}
	}
	return nil
}

func (w *writer) delete(row []types.Datum) error {
	if err := w.ctx.Txn.Delete(w.ctx, w.t.PrimaryKey(row)); err != nil {
		return err
	}
	for i := range w.t.Indexes {
		k, _ := w.t.IndexEntry(&w.t.Indexes[i], row)
		if err := w.ctx.Txn.Delete(w.ctx, k); err != nil {
			return err
		}
	}
	return nil
}

func (w *writer) update(old, row []types.Datum) error {
	if err := w.checkNotNull(row); err != nil {
		return err
	}
	ok, nk := w.t.PrimaryKey(old), w.t.PrimaryKey(row)
	val := w.t.EncodeRowValue(row)
	if bytes.Equal(ok, nk) {
		if err := w.ctx.Txn.Put(w.ctx, nk, val); err != nil {
			return err
		}
	} else {
		if err := w.ctx.Txn.Delete(w.ctx, ok); err != nil {
			return err
		}
		err := w.ctx.Txn.CPut(w.ctx, nk, val, nil)
		if errors.Is(err, kvapi.ErrConditionFailed) {
			return uniqueErr(w.t, &w.t.PK)
		}
		if err != nil {
			return err
		}
	}
	for i := range w.t.Indexes {
		x := &w.t.Indexes[i]
		oek, oev := w.t.IndexEntry(x, old)
		nek, nev := w.t.IndexEntry(x, row)
		same := bytes.Equal(oek, nek)
		if same && bytes.Equal(oev, nev) {
			continue
		}
		if !same {
			if err := w.ctx.Txn.Delete(w.ctx, oek); err != nil {
				return err
			}
		}
		if x.State == catalog.DeleteOnly {
			continue
		}
		var err error
		if same {
			err = w.ctx.Txn.Put(w.ctx, nek, nev)
		} else {
			err = w.putEntry(x, nek, nev)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// fetchRow reads a full row (aligned with t.Columns) by primary key.
func fetchRow(ctx *exec.Ctx, t *catalog.Table, pk []byte) ([]types.Datum, error) {
	v, ok, err := ctx.Txn.Get(ctx, pk)
	if err != nil || !ok {
		return nil, err
	}
	ids := make([]uint32, len(t.Columns))
	for i := range t.Columns {
		ids[i] = t.Columns[i].ID
	}
	row := make([]types.Datum, len(ids))
	return row, catalog.NewFetcher(t, &t.PK, ids).Decode(pk, v, row)
}

// conflictRow finds an existing row that conflicts with row on index x.
func conflictRow(ctx *exec.Ctx, t *catalog.Table, x *catalog.Index, row []types.Datum) ([]types.Datum, error) {
	if x.ID == catalog.PrimaryIndexID {
		return fetchRow(ctx, t, t.PrimaryKey(row))
	}
	for _, id := range x.KeyCols {
		if row[t.ColPos(id)] == nil {
			return nil, nil // NULLs never conflict
		}
	}
	k, _ := t.IndexEntry(x, row)
	v, ok, err := ctx.Txn.Get(ctx, k)
	if err != nil || !ok {
		return nil, err
	}
	pk, _, err := catalog.EntryPK(v)
	if err != nil {
		return nil, err
	}
	return fetchRow(ctx, t, append(t.IndexPrefix(catalog.PrimaryIndexID), pk...))
}

func tableTypes(t *catalog.Table) []types.T {
	ts := make([]types.T, len(t.Columns))
	for i := range t.Columns {
		ts[i] = t.Columns[i].Type
	}
	return ts
}

func (s *session) runMutation(b *opt.Binder, stmt ast.Statement) (*result, error) {
	m, err := bindMutation(b, stmt)
	if err != nil {
		return nil, err
	}
	o := &opt.Optimizer{Ctx: b.Ctx, MD: b.MD, Cat: s}
	plan, err := o.Optimize(m.Input)
	if err != nil {
		return nil, err
	}
	bld := &opt.Builder{MD: b.MD, Opt: o}
	op, err := bld.BuildOrdered(plan, m.Input.Cols)
	if err != nil {
		return nil, err
	}
	ctx := b.Eval
	// Materialize the input first: the statement must not see its own writes.
	in, err := exec.Drain(ctx, op)
	if err != nil {
		return nil, err
	}
	t := m.Table
	w := &writer{ctx: ctx, t: t}
	tts := tableTypes(t)
	var affected [][]types.Datum
	tag := ""

	compileSet := func(set []opt.SetItem, layout []opt.ColID) ([]exec.Expr, error) {
		out := make([]exec.Expr, len(set))
		for i, it := range set {
			if out[i], err = bld.CompileOver(it.Expr, layout); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	assign := func(row []types.Datum, pos int, d types.Datum, from types.T) error {
		v, err := types.AssignCast(d, from, tts[pos])
		row[pos] = v
		return err
	}

	switch st := stmt.(type) {
	case *ast.Insert:
		srcT := b.MD.Types(m.Input.Cols)
		given := map[int]bool{}
		for _, p := range m.InsertPos {
			given[p] = true
		}
		defaults := make([]exec.Expr, len(t.Columns))
		for i := range t.Columns {
			c := &t.Columns[i]
			if given[i] || c.Default == "" || c.State == catalog.DeleteOnly {
				continue
			}
			d, err := b.BindDefault(c)
			if err != nil {
				return nil, err
			}
			if defaults[i], err = bld.CompileOver(d, nil); err != nil {
				return nil, err
			}
		}
		var cf *opt.Conflict
		var setExprs []exec.Expr
		var where exec.Expr
		var both []types.T
		if cf = m.OnConflict; cf != nil && !cf.DoNothing {
			layout := append(append([]opt.ColID{}, m.TableCols...), cf.Excluded...)
			if setExprs, err = compileSet(cf.Set, layout); err != nil {
				return nil, err
			}
			if cf.Where != nil {
				if where, err = bld.CompileOver(cf.Where, layout); err != nil {
					return nil, err
				}
			}
			both = append(append([]types.T{}, tts...), tts...)
		}
		for _, bt := range in {
			for r := 0; r < bt.N; r++ {
				row := make([]types.Datum, len(t.Columns))
				for c, pos := range m.InsertPos {
					if err := assign(row, pos, bt.Cols[c].Get(r), srcT[c]); err != nil {
						return nil, err
					}
				}
				for i, d := range defaults {
					if d == nil {
						continue
					}
					v, err := exec.EvalRow(ctx, d, nil, nil)
					if err != nil {
						return nil, err
					}
					if err := assign(row, i, v, d.Type()); err != nil {
						return nil, err
					}
				}
				if cf == nil {
					if err := w.insert(row); err != nil {
						return nil, err
					}
					affected = append(affected, row)
					continue
				}
				if err := w.checkNotNull(row); err != nil {
					return nil, err
				}
				var existing []types.Datum
				arbiters := []*catalog.Index{cf.Index}
				if cf.Index == nil {
					arbiters = []*catalog.Index{&t.PK}
					for i := range t.Indexes {
						if x := &t.Indexes[i]; x.Unique && x.State == catalog.Public {
							arbiters = append(arbiters, x)
						}
					}
				}
				for _, x := range arbiters {
					if existing, err = conflictRow(ctx, t, x, row); err != nil {
						return nil, err
					}
					if existing != nil {
						break
					}
				}
				switch {
				case existing == nil:
					if err := w.insert(row); err != nil {
						return nil, err
					}
					affected = append(affected, row)
				case cf.DoNothing:
				default:
					pair := exec.NewBatch(both, 1)
					pair.AppendRow(append(append([]types.Datum{}, existing...), row...))
					if where != nil {
						v, err := where.Eval(ctx, pair)
						if err != nil {
							return nil, err
						}
						if v.Get(0) != true {
							continue
						}
					}
					nrow := append([]types.Datum{}, existing...)
					for i, e := range setExprs {
						v, err := e.Eval(ctx, pair)
						if err != nil {
							return nil, err
						}
						if err := assign(nrow, cf.Set[i].Pos, v.Get(0), e.Type()); err != nil {
							return nil, err
						}
					}
					if err := w.update(existing, nrow); err != nil {
						return nil, err
					}
					affected = append(affected, nrow)
				}
			}
		}
		tag = fmt.Sprintf("INSERT 0 %d", len(affected))
		_ = st
	case *ast.Update:
		setExprs, err := compileSet(m.Set, m.TableCols)
		if err != nil {
			return nil, err
		}
		for _, bt := range in {
			vals := make([]*exec.Vec, len(setExprs))
			for i, e := range setExprs {
				if vals[i], err = e.Eval(ctx, bt); err != nil {
					return nil, err
				}
			}
			for r := 0; r < bt.N; r++ {
				old := bt.Row(r)
				row := append([]types.Datum{}, old...)
				for i, e := range setExprs {
					if err := assign(row, m.Set[i].Pos, vals[i].Get(r), e.Type()); err != nil {
						return nil, err
					}
				}
				if err := w.update(old, row); err != nil {
					return nil, err
				}
				affected = append(affected, row)
			}
		}
		tag = fmt.Sprintf("UPDATE %d", len(affected))
	case *ast.Delete:
		for _, bt := range in {
			for r := 0; r < bt.N; r++ {
				row := bt.Row(r)
				if err := w.delete(row); err != nil {
					return nil, err
				}
				affected = append(affected, row)
			}
		}
		tag = fmt.Sprintf("DELETE %d", len(affected))
	}
	res := &result{tag: tag}
	if m.Returning != nil {
		rts := retTypes(m)
		res.cols = colsOf(m.RetNames, rts)
		res.rows = [][]any{}
		bt := exec.BatchFromRows(tts, affected)
		vecs := make([]*exec.Vec, len(m.Returning))
		for i, r := range m.Returning {
			e, err := bld.CompileOver(r, m.TableCols)
			if err != nil {
				return nil, err
			}
			if vecs[i], err = e.Eval(ctx, bt); err != nil {
				return nil, err
			}
		}
		for r := 0; r < bt.N; r++ {
			row := make([]any, len(vecs))
			for i, v := range vecs {
				row[i] = types.ToWire(v.Get(r), rts[i])
			}
			res.rows = append(res.rows, row)
		}
	}
	return res, nil
}
