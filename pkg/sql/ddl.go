package sql

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/encoding"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/opt"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// DDL is not transactional: every statement runs in its own KV transactions.
//
// Online schema changes follow F1 / CockroachDB. An index or column moves
// through DELETE_ONLY -> WRITE_ONLY -> (backfill) -> PUBLIC (reverse order
// when dropped). Every state change is a new descriptor version, and before
// taking the next step the schema changer waits until no node holds a lease
// on an older version, so at most two adjacent versions are ever in use.

func checkSchema(n ast.TableName) error {
	if n.Schema != "" && n.Schema != "public" {
		return pgerr.New(pgerr.FeatureNotSupported, "schema %q is not supported", n.Schema)
	}
	return nil
}

func (s *Server) ddl(ctx context.Context, se *session, stmt ast.Statement) error {
	switch st := stmt.(type) {
	case *ast.CreateTable:
		return s.createTable(ctx, se, st)
	case *ast.DropTable:
		for _, tn := range st.Tables {
			if err := s.dropTable(ctx, tn, st.IfExists); err != nil {
				return err
			}
		}
		return nil
	case *ast.CreateIndex:
		return s.createIndex(ctx, st.Table, st.Name, st.Unique, st.IfNotExists, st.Columns, st.Storing)
	case *ast.DropIndex:
		for _, n := range st.Indexes {
			if err := s.dropIndex(ctx, n, st.IfExists); err != nil {
				return err
			}
		}
		return nil
	case *ast.AlterTable:
		for _, c := range st.Cmds {
			var err error
			switch c := c.(type) {
			case *ast.AlterAddColumn:
				err = s.addColumn(ctx, se, st.Table, c)
			case *ast.AlterDropColumn:
				err = s.dropColumn(ctx, st.Table, c)
			case *ast.AlterAddConstraint:
				k := c.Constraint
				if k.Kind == ast.ConstraintPrimaryKey {
					return pgerr.New(pgerr.FeatureNotSupported, "ALTER TABLE ADD PRIMARY KEY is not supported")
				}
				err = s.createIndex(ctx, st.Table, k.Name, k.Kind == ast.ConstraintUnique, false, k.Columns, k.Storing)
			}
			if err != nil {
				if st.IfExists && pgerr.CodeOf(err) == pgerr.UndefinedTable {
					return nil
				}
				return err
			}
		}
		return nil
	case *ast.Analyze:
		return s.analyze(ctx, st.Table)
	}
	return pgerr.New(pgerr.FeatureNotSupported, "unsupported DDL")
}

func (s *Server) columnDesc(ctx context.Context, se *session, id uint32, c *ast.ColumnDef) (catalog.Column, error) {
	t, err := types.FromAST(c.Type)
	if err != nil {
		return catalog.Column{}, err
	}
	col := catalog.Column{ID: id, Name: c.Name, Type: t, Nullable: !c.NotNull && !c.PrimaryKey}
	if c.Default != nil {
		col.Default = c.Default.String()
		b := se.binder(ctx, nil, nil, nil, true)
		d, err := b.BindDefault(&col)
		if err != nil {
			return col, err
		}
		if !types.CanCast(d.T, t) {
			return col, pgerr.New(pgerr.DatatypeMismatch, "column %q is of type %s but default expression is of type %s", c.Name, t, d.T)
		}
	}
	return col, nil
}

func indexDesc(t *catalog.Table, id uint32, name string, unique bool, cols []ast.IndexElem, storing []string) (catalog.Index, error) {
	x := catalog.Index{ID: id, Name: name, Unique: unique}
	seen := map[uint32]bool{}
	for _, e := range cols {
		c := t.PublicCol(e.Column)
		if c == nil {
			return x, pgerr.New(pgerr.UndefinedColumn, "column %q does not exist", e.Column)
		}
		if seen[c.ID] {
			return x, pgerr.New(pgerr.DuplicateColumn, "column %q appears twice in index", e.Column)
		}
		seen[c.ID] = true
		x.KeyCols = append(x.KeyCols, c.ID)
		x.Desc = append(x.Desc, e.Desc)
	}
	for _, n := range storing {
		c := t.PublicCol(n)
		if c == nil {
			return x, pgerr.New(pgerr.UndefinedColumn, "column %q does not exist", n)
		}
		if !seen[c.ID] && !t.IsPKCol(c.ID) {
			seen[c.ID] = true
			x.Storing = append(x.Storing, c.ID)
		}
	}
	return x, nil
}

func autoIndexName(t *catalog.Table, cols []ast.IndexElem, unique bool) string {
	n := t.Name
	for _, c := range cols {
		n += "_" + c.Column
	}
	if unique {
		n += "_key"
	} else {
		n += "_idx"
	}
	base := n
	for i := 1; t.IndexByName(n) != nil || n == t.PK.Name; i++ {
		n = fmt.Sprintf("%s%d", base, i)
	}
	return n
}

func (s *Server) createTable(ctx context.Context, se *session, st *ast.CreateTable) error {
	if err := checkSchema(st.Table); err != nil {
		return err
	}
	t := &catalog.Table{Name: st.Table.Name, Version: 1, NextIndexID: 2}
	var pk []ast.IndexElem
	names := map[string]bool{}
	for i, c := range st.Columns {
		if names[c.Name] {
			return pgerr.New(pgerr.DuplicateColumn, "column %q specified more than once", c.Name)
		}
		names[c.Name] = true
		col, err := s.columnDesc(ctx, se, uint32(i+1), c)
		if err != nil {
			return err
		}
		t.Columns = append(t.Columns, col)
		if c.PrimaryKey {
			if pk != nil {
				return pgerr.New(pgerr.InvalidTableDefinition, "multiple primary keys for table %q are not allowed", t.Name)
			}
			pk = []ast.IndexElem{{Column: c.Name}}
		}
	}
	for _, k := range st.Constraints {
		if k.Kind == ast.ConstraintPrimaryKey {
			if pk != nil {
				return pgerr.New(pgerr.InvalidTableDefinition, "multiple primary keys for table %q are not allowed", t.Name)
			}
			pk = k.Columns
		}
	}
	t.NextColID = uint32(len(t.Columns) + 1)
	if pk == nil {
		t.Columns = append(t.Columns, catalog.Column{ID: t.NextColID, Name: "rowid", Type: types.TInt8,
			Default: "unique_rowid()", Hidden: true})
		t.NextColID++
		pk = []ast.IndexElem{{Column: "rowid"}}
	}
	t.Init()
	x, err := indexDesc(t, catalog.PrimaryIndexID, "primary", true, pk, nil)
	if err != nil {
		return err
	}
	t.PK = x
	for _, id := range x.KeyCols {
		t.Col(id).Nullable = false
	}
	addIndex := func(name string, unique bool, cols []ast.IndexElem, storing []string) error {
		if name == "" {
			name = autoIndexName(t, cols, unique)
		} else if t.IndexByName(name) != nil {
			return pgerr.New(pgerr.DuplicateTable, "index %q already exists", name)
		}
		x, err := indexDesc(t, t.NextIndexID, name, unique, cols, storing)
		if err != nil {
			return err
		}
		t.NextIndexID++
		t.Indexes = append(t.Indexes, x)
		return nil
	}
	for _, c := range st.Columns {
		if c.Unique {
			if err := addIndex("", true, []ast.IndexElem{{Column: c.Name}}, nil); err != nil {
				return err
			}
		}
	}
	for _, k := range st.Constraints {
		if k.Kind != ast.ConstraintPrimaryKey {
			if err := addIndex(k.Name, k.Kind == ast.ConstraintUnique, k.Columns, k.Storing); err != nil {
				return err
			}
		}
	}
	exists := false
	err = catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
		_, found, err := catalog.LookupName(ctx, txn, t.Name)
		if err != nil {
			return err
		}
		if exists = found; found {
			return nil
		}
		if t.ID, err = catalog.AllocID(ctx, txn); err != nil {
			return err
		}
		if err := catalog.PutDesc(ctx, txn, t); err != nil {
			return err
		}
		return catalog.PutName(ctx, txn, t.Name, t.ID)
	})
	if err == nil && exists && !st.IfNotExists {
		return pgerr.New(pgerr.DuplicateTable, "relation %q already exists", t.Name)
	}
	return err
}

func (s *Server) tableID(ctx context.Context, tn ast.TableName) (uint64, error) {
	if err := checkSchema(tn); err != nil {
		return 0, err
	}
	var id uint64
	var found bool
	err := catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
		var err error
		id, found, err = catalog.LookupName(ctx, txn, tn.Name)
		return err
	})
	if err == nil && !found {
		err = pgerr.New(pgerr.UndefinedTable, "relation %q does not exist", tn.Name)
	}
	return id, err
}

// publish applies fn as a new descriptor version and waits until every node
// has stopped using older versions.
func (s *Server) publish(ctx context.Context, id uint64, fn func(t *catalog.Table) error) (*catalog.Table, error) {
	t, err := catalog.UpdateDesc(ctx, s.db, id, fn)
	if err != nil {
		return nil, err
	}
	s.leases.Refresh(ctx, id)
	return t, catalog.WaitForOneVersion(ctx, s.db, id, t.Version)
}

// begin publishes the first step of a schema change; it waits while another
// schema change on the table is in flight.
func (s *Server) begin(ctx context.Context, id uint64, fn func(t *catalog.Table) error) (*catalog.Table, error) {
	errBusy := pgerr.New("55006", "another schema change is in progress on this table")
	deadline := time.Now().Add(60 * time.Second)
	for {
		t, err := s.publish(ctx, id, func(t *catalog.Table) error {
			if t.HasMutation() {
				return errBusy
			}
			return fn(t)
		})
		if err != errBusy || time.Now().After(deadline) {
			return t, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(5+rand.Intn(10)) * time.Millisecond):
		}
	}
}

func (s *Server) dropTable(ctx context.Context, tn ast.TableName, ifExists bool) error {
	id, err := s.tableID(ctx, tn)
	if err != nil {
		if ifExists && pgerr.CodeOf(err) == pgerr.UndefinedTable {
			return nil
		}
		return err
	}
	var version uint64
	err = catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
		t, err := catalog.GetDesc(ctx, txn, id)
		if err != nil || t == nil {
			return err
		}
		t.Dropped = true
		t.Version++
		version = t.Version
		if err := catalog.PutDesc(ctx, txn, t); err != nil {
			return err
		}
		return catalog.DeleteName(ctx, txn, t.Name)
	})
	if err != nil {
		return err
	}
	s.leases.ForgetName(tn.Name)
	s.leases.Refresh(ctx, id)
	if err := catalog.WaitForOneVersion(ctx, s.db, id, version); err != nil {
		return err
	}
	return catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
		p := catalog.TablePrefix(id)
		if err := txn.DeleteRange(ctx, p, encoding.PrefixEnd(p)); err != nil {
			return err
		}
		if err := catalog.ClearLeases(ctx, txn, id); err != nil {
			return err
		}
		return catalog.DeleteDesc(ctx, txn, id)
	})
}

func setIndexState(id uint32, st catalog.State, dropping bool) func(t *catalog.Table) error {
	return func(t *catalog.Table) error {
		x := t.IndexByID(id)
		if x == nil {
			return pgerr.New(pgerr.InternalError, "index disappeared during schema change")
		}
		x.State, x.Dropping = st, dropping
		return nil
	}
}

func removeIndex(id uint32) func(t *catalog.Table) error {
	return func(t *catalog.Table) error {
		for i := range t.Indexes {
			if t.Indexes[i].ID == id {
				t.Indexes = append(t.Indexes[:i], t.Indexes[i+1:]...)
				break
			}
		}
		return nil
	}
}

func (s *Server) clearIndex(ctx context.Context, tableID uint64, indexID uint32) error {
	p := catalog.IndexPrefix(tableID, indexID)
	return catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
		return txn.DeleteRange(ctx, p, encoding.PrefixEnd(p))
	})
}

func (s *Server) createIndex(ctx context.Context, tn ast.TableName, name string, unique, ifNotExists bool,
	cols []ast.IndexElem, storing []string) error {
	id, err := s.tableID(ctx, tn)
	if err != nil {
		return err
	}
	var xid uint32
	exists := false
	// Step 1: DELETE_ONLY.
	_, err = s.begin(ctx, id, func(t *catalog.Table) error {
		n := name
		if n == "" {
			n = autoIndexName(t, cols, unique)
		} else if t.IndexByName(n) != nil || n == t.PK.Name {
			exists = true
			return pgerr.New(pgerr.DuplicateTable, "relation %q already exists", n)
		}
		x, err := indexDesc(t, t.NextIndexID, n, unique, cols, storing)
		if err != nil {
			return err
		}
		x.State = catalog.DeleteOnly
		xid = x.ID
		t.NextIndexID++
		t.Indexes = append(t.Indexes, x)
		return nil
	})
	if err != nil {
		if exists && ifNotExists {
			return nil
		}
		return err
	}
	// Step 2: WRITE_ONLY; once every node is here, all new writes maintain
	// the index and the backfill can run.
	if _, err = s.publish(ctx, id, setIndexState(xid, catalog.WriteOnly, false)); err == nil {
		err = s.backfillIndex(ctx, id, xid)
	}
	if err == nil {
		// Step 3: PUBLIC.
		_, err = s.publish(ctx, id, setIndexState(xid, catalog.Public, false))
		return err
	}
	// Roll back: WRITE_ONLY -> DELETE_ONLY -> gone, then clear the entries.
	bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
	defer cancel()
	if _, e := s.publish(bg, id, setIndexState(xid, catalog.DeleteOnly, true)); e == nil {
		if _, e = s.publish(bg, id, removeIndex(xid)); e == nil {
			_ = s.clearIndex(bg, id, xid)
		}
	}
	return err
}

func (s *Server) dropIndex(ctx context.Context, n ast.IndexName, ifExists bool) error {
	var id uint64
	var err error
	if n.Table.Name != "" {
		id, err = s.tableID(ctx, n.Table)
	} else {
		err = catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
			ts, err := catalog.ListTables(ctx, txn)
			id = 0
			for _, t := range ts {
				if t.IndexByName(n.Index) != nil {
					id = t.ID
				}
			}
			return err
		})
		if err == nil && id == 0 {
			err = pgerr.New(pgerr.UndefinedObject, "index %q does not exist", n.Index)
		}
	}
	var xid uint32
	if err == nil {
		_, err = s.begin(ctx, id, func(t *catalog.Table) error {
			x := t.IndexByName(n.Index)
			if x == nil {
				return pgerr.New(pgerr.UndefinedObject, "index %q does not exist", n.Index)
			}
			xid = x.ID
			x.State, x.Dropping = catalog.WriteOnly, true
			return nil
		})
	}
	if err != nil {
		if ifExists && (pgerr.CodeOf(err) == pgerr.UndefinedObject || pgerr.CodeOf(err) == pgerr.UndefinedTable) {
			return nil
		}
		return err
	}
	if _, err := s.publish(ctx, id, setIndexState(xid, catalog.DeleteOnly, true)); err != nil {
		return err
	}
	if _, err := s.publish(ctx, id, removeIndex(xid)); err != nil {
		return err
	}
	return s.clearIndex(ctx, id, xid)
}

// backfillChunks walks the primary index in chunks, each in its own txn, and
// calls fn with the latest descriptor and the decoded rows. A chunk is
// retried on write conflicts with concurrent writers, so fn must be
// idempotent. Each chunk reads at the snapshot of the txn that also writes
// the derived data, so a concurrent change to any of its rows conflicts.
func (s *Server) backfillChunks(ctx context.Context, id uint64,
	fn func(txn kvapi.Txn, t *catalog.Table, key []byte, row []types.Datum) error) error {
	start := catalog.IndexPrefix(id, catalog.PrimaryIndexID)
	end := encoding.PrefixEnd(start)
	for {
		var next []byte
		n := 0
		err := catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
			t, err := catalog.GetDesc(ctx, txn, id)
			if err != nil {
				return err
			}
			if t == nil || t.Dropped {
				return pgerr.New(pgerr.UndefinedTable, "table was dropped during schema change")
			}
			kvs, err := txn.Scan(ctx, start, end, s.opts.BackfillChunk)
			if err != nil {
				return err
			}
			ids := make([]uint32, len(t.Columns))
			for i := range t.Columns {
				ids[i] = t.Columns[i].ID
			}
			f := catalog.NewFetcher(t, &t.PK, ids)
			row := make([]types.Datum, len(ids))
			for _, kv := range kvs {
				if err := f.Decode(kv.Key, kv.Value, row); err != nil {
					return err
				}
				if err := fn(txn, t, kv.Key, row); err != nil {
					return err
				}
			}
			if n = len(kvs); n > 0 {
				next = append(append([]byte(nil), kvs[n-1].Key...), 0)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if n < s.opts.BackfillChunk {
			return nil
		}
		start = next
		if s.backfillHook != nil {
			s.backfillHook()
		}
	}
}

func (s *Server) backfillIndex(ctx context.Context, id uint64, xid uint32) error {
	return s.backfillChunks(ctx, id, func(txn kvapi.Txn, t *catalog.Table, _ []byte, row []types.Datum) error {
		x := t.IndexByID(xid)
		if x == nil {
			return pgerr.New(pgerr.InternalError, "index disappeared during backfill")
		}
		k, v := t.IndexEntry(x, row)
		cur, found, err := txn.Get(ctx, k)
		if err != nil {
			return err
		}
		if found {
			if bytes.Equal(cur, v) {
				return nil
			}
			if x.Unique {
				a, _, _ := catalog.EntryPK(cur)
				b, _, _ := catalog.EntryPK(v)
				if !bytes.Equal(a, b) {
					e := pgerr.New(pgerr.UniqueViolation, "could not create unique index %q: duplicate key", x.Name)
					e.Constraint, e.Table = x.Name, t.Name
					return e
				}
			}
		}
		return txn.Put(ctx, k, v)
	})
}

func setColState(id uint32, st catalog.State, dropping bool) func(t *catalog.Table) error {
	return func(t *catalog.Table) error {
		c := t.Col(id)
		if c == nil {
			return pgerr.New(pgerr.InternalError, "column disappeared during schema change")
		}
		c.State, c.Dropping = st, dropping
		return nil
	}
}

func removeCol(id uint32) func(t *catalog.Table) error {
	return func(t *catalog.Table) error {
		if p := t.ColPos(id); p >= 0 {
			t.Columns = append(t.Columns[:p], t.Columns[p+1:]...)
		}
		return nil
	}
}

func (s *Server) addColumn(ctx context.Context, se *session, tn ast.TableName, c *ast.AlterAddColumn) error {
	id, err := s.tableID(ctx, tn)
	if err != nil {
		return err
	}
	if c.Column.PrimaryKey || c.Column.Unique {
		return pgerr.New(pgerr.FeatureNotSupported, "ADD COLUMN with PRIMARY KEY / UNIQUE is not supported")
	}
	var cid uint32
	var col catalog.Column
	exists := false
	_, err = s.begin(ctx, id, func(t *catalog.Table) error {
		if t.ColByName(c.Column.Name) != nil {
			exists = true
			return pgerr.New(pgerr.DuplicateColumn, "column %q of relation %q already exists", c.Column.Name, t.Name)
		}
		var err error
		if col, err = s.columnDesc(ctx, se, t.NextColID, c.Column); err != nil {
			return err
		}
		col.State = catalog.DeleteOnly
		cid = col.ID
		t.NextColID++
		t.Columns = append(t.Columns, col)
		return nil
	})
	if err != nil {
		if exists && c.IfNotExists {
			return nil
		}
		return err
	}
	if _, err = s.publish(ctx, id, setColState(cid, catalog.WriteOnly, false)); err == nil {
		var def types.Datum
		b := se.binder(ctx, nil, nil, nil, true)
		d, e := b.BindDefault(&col)
		if e == nil && col.Default != "" {
			var ex exec.Expr
			if ex, e = opt.Compile(d, nil, nil); e == nil {
				if def, e = exec.EvalRow(b.Eval, ex, nil, nil); e == nil {
					def, e = types.AssignCast(def, d.T, col.Type)
				}
			}
		}
		if err = e; err == nil {
			err = s.backfillChunks(ctx, id, func(txn kvapi.Txn, t *catalog.Table, key []byte, row []types.Datum) error {
				p := t.ColPos(cid)
				if row[p] != nil {
					return nil
				}
				if def == nil {
					if !col.Nullable {
						return pgerr.New(pgerr.NotNullViolation, "column %q contains null values", col.Name)
					}
					return nil
				}
				row[p] = def
				return txn.Put(ctx, key, t.EncodeRowValue(row))
			})
		}
	}
	if err == nil {
		_, err = s.publish(ctx, id, setColState(cid, catalog.Public, false))
		return err
	}
	bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
	defer cancel()
	if _, e := s.publish(bg, id, setColState(cid, catalog.DeleteOnly, true)); e == nil {
		_, _ = s.publish(bg, id, removeCol(cid))
	}
	return err
}

func (s *Server) dropColumn(ctx context.Context, tn ast.TableName, c *ast.AlterDropColumn) error {
	id, err := s.tableID(ctx, tn)
	if err != nil {
		return err
	}
	var cid uint32
	missing := false
	_, err = s.begin(ctx, id, func(t *catalog.Table) error {
		col := t.PublicCol(c.Column)
		if col == nil {
			missing = true
			return pgerr.New(pgerr.UndefinedColumn, "column %q of relation %q does not exist", c.Column, t.Name)
		}
		if t.IsPKCol(col.ID) {
			return pgerr.New(pgerr.InvalidTableDefinition, "cannot drop column %q: it is part of the primary key", c.Column)
		}
		for _, x := range t.Indexes {
			for _, k := range append(append([]uint32{}, x.KeyCols...), x.Storing...) {
				if k == col.ID {
					return pgerr.New("2BP01", "cannot drop column %q: index %q depends on it (drop the index first)", c.Column, x.Name)
				}
			}
		}
		cid = col.ID
		col.State, col.Dropping = catalog.WriteOnly, true
		return nil
	})
	if err != nil {
		if missing && c.IfExists {
			return nil
		}
		return err
	}
	if _, err := s.publish(ctx, id, setColState(cid, catalog.DeleteOnly, true)); err != nil {
		return err
	}
	// Remove the column's data: re-encoding a row omits DELETE_ONLY columns.
	err = s.backfillChunks(ctx, id, func(txn kvapi.Txn, t *catalog.Table, key []byte, row []types.Datum) error {
		if row[t.ColPos(cid)] == nil {
			return nil
		}
		return txn.Put(ctx, key, t.EncodeRowValue(row))
	})
	if err != nil {
		return err
	}
	_, err = s.publish(ctx, id, removeCol(cid))
	return err
}

// analyze collects table statistics: row count and, per column, distinct
// count, NULL count and an equi-depth histogram from a reservoir sample.
func (s *Server) analyze(ctx context.Context, tn ast.TableName) error {
	id, err := s.tableID(ctx, tn)
	if err != nil {
		return err
	}
	const sampleSize, buckets = 10000, 100
	err = catalog.Txn(ctx, s.db, func(txn kvapi.Txn) error {
		t, err := catalog.GetDesc(ctx, txn, id)
		if err != nil || t == nil {
			return err
		}
		ids := make([]uint32, len(t.Columns))
		for i := range t.Columns {
			ids[i] = t.Columns[i].ID
		}
		p := t.IndexPrefix(catalog.PrimaryIndexID)
		sc := exec.NewScan(exec.ScanSpec{Table: t, Index: &t.PK, Cols: ids,
			Spans: []exec.Span{{Start: p, End: encoding.PrefixEnd(p)}}})
		st := &catalog.TableStats{Cols: map[uint32]*catalog.ColStats{}}
		distinct := make([]map[types.Datum]struct{}, len(ids))
		samples := make([][]types.Datum, len(ids))
		nonNull := make([]int, len(ids))
		for i, cid := range ids {
			st.Cols[cid] = &catalog.ColStats{}
			distinct[i] = map[types.Datum]struct{}{}
		}
		rng := rand.New(rand.NewSource(1))
		ectx := &exec.Ctx{Context: ctx, Txn: txn}
		for {
			bt, err := sc.Next(ectx)
			if err != nil {
				return err
			}
			if bt == nil {
				break
			}
			st.RowCount += float64(bt.N)
			for c, v := range bt.Cols {
				cs := st.Cols[ids[c]]
				for i := 0; i < bt.N; i++ {
					d := v.Get(i)
					if d == nil {
						cs.NullCount++
						continue
					}
					distinct[c][d] = struct{}{}
					nonNull[c]++
					if len(samples[c]) < sampleSize {
						samples[c] = append(samples[c], d)
					} else if j := rng.Intn(nonNull[c]); j < sampleSize {
						samples[c][j] = d
					}
				}
			}
		}
		for c, cid := range ids {
			st.Cols[cid].Distinct = float64(len(distinct[c]))
			st.Cols[cid].Bounds = catalog.BuildHistogram(samples[c], buckets)
		}
		return catalog.PutStats(ctx, txn, id, st)
	})
	s.leases.InvalidateStats(id)
	return err
}
