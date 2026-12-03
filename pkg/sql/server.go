// Package sql is the SQL layer of distsql: it implements pgwire.Executor on
// top of a kvapi.DB. One Server is one SQL "node"; several Servers may share
// a kvapi.DB (descriptor leases keep their schema versions compatible).
//
//	srv := sql.NewServer(db, sql.Options{NodeID: 1})
//	defer srv.Close()
//	pg := pgwire.NewServer(srv, pgwire.Config{})
package sql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/exec"
	"github.com/Otheneus/distsql/pkg/sql/opt"
	"github.com/Otheneus/distsql/pkg/sql/parser"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// Options configure a Server.
type Options struct {
	// NodeID distinguishes SQL nodes sharing a DB (lease owner, rowid
	// generation). Default 1.
	NodeID int
	// LeaseDuration is how long a descriptor lease is valid (default 10s).
	LeaseDuration time.Duration
	// LeaseRefresh is how often a node re-checks descriptor versions
	// (default 50ms); online schema changes take a few multiples of it.
	LeaseRefresh time.Duration
	// BackfillChunk is the number of rows per backfill txn (default 200).
	BackfillChunk int
	// MaxRetries bounds automatic retries of implicit txns (default 100).
	MaxRetries int
}

var instanceSeq atomic.Uint64

// Server implements pgwire.Executor.
type Server struct {
	db     kvapi.DB
	opts   Options
	leases *catalog.Manager
	rowid  atomic.Int64
	// test hook: called between backfill chunks
	backfillHook func()
}

var _ pgwire.Executor = (*Server)(nil)

// NewServer creates a SQL node over db. Call Close when done.
func NewServer(db kvapi.DB, opts Options) *Server {
	if opts.NodeID == 0 {
		opts.NodeID = 1
	}
	if opts.BackfillChunk <= 0 {
		opts.BackfillChunk = 200
	}
	if opts.MaxRetries <= 0 {
		opts.MaxRetries = 100
	}
	s := &Server{db: db, opts: opts}
	s.leases = catalog.NewManager(db, catalog.ManagerOptions{
		InstanceID:      fmt.Sprintf("n%d-%d-%d", opts.NodeID, time.Now().UnixNano(), instanceSeq.Add(1)),
		LeaseDuration:   opts.LeaseDuration,
		RefreshInterval: opts.LeaseRefresh,
	})
	return s
}

// Close stops background work and releases descriptor leases.
func (s *Server) Close() { s.leases.Close() }

// uniqueRowID returns increasing IDs unique across nodes: microsecond
// timestamp in the high bits, node ID in the low 10 bits.
func (s *Server) uniqueRowID() int64 {
	for {
		prev := s.rowid.Load()
		next := (time.Now().UnixMicro()<<10 | int64(s.opts.NodeID&0x3ff))
		if next <= prev {
			next = prev + 1024
		}
		if s.rowid.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// NewSession implements pgwire.Executor. Any database name is accepted (there
// is a single logical database).
func (s *Server) NewSession(_ context.Context, args pgwire.SessionArgs) (pgwire.Session, error) {
	se := &session{srv: s, args: args, leased: map[uint64]*catalog.Leased{}, changes: map[string]string{}}
	se.vars = map[string]string{}
	for k, v := range defaultVars {
		se.vars[k] = v
	}
	if a := args.Params["application_name"]; a != "" {
		se.vars["application_name"] = a
	}
	return se, nil
}

var defaultVars = map[string]string{
	"server_version":                "14.0",
	"server_encoding":               "UTF8",
	"client_encoding":               "UTF8",
	"application_name":              "",
	"datestyle":                     "ISO, MDY",
	"timezone":                      "UTC",
	"intervalstyle":                 "postgres",
	"standard_conforming_strings":   "on",
	"extra_float_digits":            "1",
	"search_path":                   "public",
	"default_transaction_isolation": "snapshot",
	"transaction_isolation":         "snapshot",
	"integer_datetimes":             "on",
	"max_identifier_length":         "63",
	"client_min_messages":           "notice",
	"bytea_output":                  "hex",
	"statement_timeout":             "0",
	"lock_timeout":                  "0",
	"is_superuser":                  "on",
	"session_authorization":         "",
}

type txnState int

const (
	txnNone txnState = iota
	txnOpen
	txnFailed
)

type session struct {
	srv     *Server
	args    pgwire.SessionArgs
	vars    map[string]string
	changes map[string]string

	state  txnState
	txn    kvapi.Txn // nil until the first statement of an explicit txn
	iso    kvapi.Isolation
	leased map[uint64]*catalog.Leased // descriptor versions pinned by the current txn
}

var (
	_ pgwire.Session       = (*session)(nil)
	_ pgwire.ParamReporter = (*session)(nil)
)

func (s *session) TxnStatus() pgwire.TxnStatus {
	switch s.state {
	case txnOpen:
		return pgwire.TxnInBlock
	case txnFailed:
		return pgwire.TxnFailed
	}
	return pgwire.TxnIdle
}

func (s *session) TakeParamChanges() map[string]string {
	if len(s.changes) == 0 {
		return nil
	}
	c := s.changes
	s.changes = map[string]string{}
	return c
}

func (s *session) Close() error {
	s.endTxn(context.Background(), false)
	return nil
}

func (s *session) releaseLeases() {
	for id, l := range s.leased {
		s.srv.leases.Release(l)
		delete(s.leased, id)
	}
}

// ResolveTable implements opt.Catalog: the descriptor version is leased and
// pinned until the end of the transaction.
func (s *session) ResolveTable(ctx context.Context, name string) (*catalog.Table, error) {
	l, err := s.srv.leases.AcquireByName(ctx, name)
	if err != nil {
		return nil, err
	}
	if old, ok := s.leased[l.Desc.ID]; ok {
		s.srv.leases.Release(l)
		return old.Desc, nil
	}
	s.leased[l.Desc.ID] = l
	return l.Desc, nil
}

func (s *session) TableStats(ctx context.Context, id uint64) *catalog.TableStats {
	return s.srv.leases.Stats(ctx, id)
}

// leasesValid is the commit deadline check: every descriptor version used by
// the txn must still be under an unexpired lease.
func (s *session) leasesValid() bool {
	for _, l := range s.leased {
		if !l.Valid() {
			return false
		}
	}
	return true
}

func (s *session) evalCtx(ctx context.Context, txn kvapi.Txn) *exec.Ctx {
	return &exec.Ctx{Context: ctx, Txn: txn, Now: time.Now(), Database: s.args.Database, User: s.args.User,
		PID: s.args.ProcessID, UniqueRowID: s.srv.uniqueRowID,
		Setting: func(n string) (string, bool) { v, ok := s.vars[n]; return v, ok }}
}

func retryErr(err error) error {
	return &pgerr.Error{Code: pgerr.SerializationFailure, Message: "restart transaction: " + err.Error(),
		Hint: "retry the transaction", Cause: err}
}

// endTxn finishes the explicit transaction.
func (s *session) endTxn(ctx context.Context, commit bool) error {
	var err error
	if s.txn != nil {
		if commit && s.state == txnOpen {
			if !s.leasesValid() {
				_ = s.txn.Rollback(ctx)
				err = retryErr(errors.New("schema lease expired"))
			} else if err = s.txn.Commit(ctx); err != nil && kvapi.IsRetryable(err) {
				err = retryErr(err)
			}
		} else {
			_ = s.txn.Rollback(ctx)
		}
	}
	s.txn = nil
	s.state = txnNone
	s.releaseLeases()
	return err
}

func isoOf(l ast.IsolationLevel, def kvapi.Isolation) kvapi.Isolation {
	switch l {
	case ast.Serializable:
		return kvapi.Serializable
	case ast.IsolationUnspecified:
		return def
	}
	return kvapi.Snapshot
}

func (s *session) defaultIso() kvapi.Isolation {
	if strings.EqualFold(s.vars["default_transaction_isolation"], "serializable") {
		return kvapi.Serializable
	}
	return kvapi.Snapshot
}

// inTxn runs fn in the session's explicit transaction, or in an implicit
// auto-commit transaction that is retried on retryable KV errors.
func (s *session) inTxn(ctx context.Context, fn func(txn kvapi.Txn) error) error {
	if s.state == txnOpen {
		if s.txn == nil {
			t, err := s.srv.db.Begin(ctx, s.iso)
			if err != nil {
				s.state = txnFailed
				return err
			}
			s.txn = t
		}
		err := fn(s.txn)
		if err != nil {
			s.state = txnFailed
			if kvapi.IsRetryable(err) {
				return retryErr(err)
			}
		}
		return err
	}
	for attempt := 0; ; attempt++ {
		txn, err := s.srv.db.Begin(ctx, s.defaultIso())
		if err != nil {
			return err
		}
		err = fn(txn)
		if err == nil && !s.leasesValid() {
			err = fmt.Errorf("schema lease expired: %w", kvapi.ErrTxnRetry)
		}
		if err == nil {
			err = txn.Commit(ctx)
		} else {
			_ = txn.Rollback(ctx)
		}
		s.releaseLeases()
		if err == nil {
			return nil
		}
		if !kvapi.IsRetryable(err) {
			return err
		}
		if attempt >= s.srv.opts.MaxRetries {
			return retryErr(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(min(attempt+1, 20)) * 200 * time.Microsecond):
		}
	}
}

// result is a fully materialized statement result.
type result struct {
	cols []pgwire.Column
	rows [][]any
	tag  string
}

func (r *result) toWire() pgwire.Result {
	if r.cols == nil {
		return pgwire.NewTagResult(r.tag)
	}
	return &pgwire.RowsResult{Cols: r.cols, Rows: r.rows, Tag: r.tag}
}

func textResult(name string, lines []string, tag string) *result {
	r := &result{cols: []pgwire.Column{{Name: name, TypeOID: pgwire.OIDText}}, tag: tag}
	for _, l := range lines {
		r.rows = append(r.rows, []any{l})
	}
	return r
}

// Query implements pgwire.Session. Each statement of a multi-statement
// string runs (lazily) as its own implicit transaction unless BEGIN is used.
func (s *session) Query(_ context.Context, sql string) (pgwire.Results, error) {
	ps, err := parser.ParseWithInfo(sql)
	if err != nil {
		return nil, err
	}
	res := &pgwire.SliceResults{}
	for _, p := range ps {
		p := p
		res.Funcs = append(res.Funcs, func(ctx context.Context) (pgwire.Result, error) {
			if p.NumPlaceholders > 0 {
				return nil, pgerr.New(pgerr.UndefinedParameter, "there is no parameter $1")
			}
			r, err := s.execute(ctx, p.AST, nil, nil)
			if err != nil {
				return nil, err
			}
			return r.toWire(), nil
		})
	}
	return res, nil
}

type prepared struct {
	s    *session
	stmt ast.Statement // nil for an empty statement
	pht  []types.T
	cols []pgwire.Column
}

func (p *prepared) ParamOIDs() []uint32 {
	out := make([]uint32, len(p.pht))
	for i, t := range p.pht {
		out[i] = t.OID()
	}
	return out
}
func (p *prepared) Columns() []pgwire.Column { return p.cols }
func (p *prepared) Close() error             { return nil }
func (p *prepared) Execute(ctx context.Context, args []any) (pgwire.Result, error) {
	if p.stmt == nil {
		return pgwire.NewTagResult(""), nil
	}
	r, err := p.s.execute(ctx, p.stmt, args, p.pht)
	if err != nil {
		return nil, err
	}
	return r.toWire(), nil
}

// Prepare implements pgwire.Session.
func (s *session) Prepare(ctx context.Context, sql string, oids []uint32) (pgwire.Statement, error) {
	ps, err := parser.ParseWithInfo(sql)
	if err != nil {
		return nil, err
	}
	if len(ps) == 0 {
		return &prepared{s: s}, nil
	}
	if len(ps) > 1 {
		return nil, pgerr.New(pgerr.SyntaxError, "cannot insert multiple commands into a prepared statement")
	}
	p := &prepared{s: s, stmt: ps[0].AST, pht: make([]types.T, max(ps[0].NumPlaceholders, len(oids)))}
	for i, o := range oids {
		p.pht[i] = types.FromOID(o)
	}
	if s.state != txnOpen {
		defer s.releaseLeases()
	}
	if s.state == txnFailed {
		// cannot consult the catalog; describe lazily (COMMIT/ROLLBACK need nothing)
		return p, nil
	}
	if p.cols, err = s.describe(ctx, p.stmt, p.pht); err != nil {
		return nil, err
	}
	return p, nil
}

func (s *session) binder(ctx context.Context, txn kvapi.Txn, args []any, pht []types.T, haveArgs bool) *opt.Binder {
	return &opt.Binder{Ctx: ctx, Cat: s, MD: &opt.Metadata{}, Eval: s.evalCtx(ctx, txn), Args: args,
		HaveArgs: haveArgs, PHTypes: pht}
}

func colsOf(names []string, ts []types.T) []pgwire.Column {
	out := make([]pgwire.Column, len(names))
	for i, n := range names {
		out[i] = pgwire.Column{Name: n, TypeOID: ts[i].OID()}
	}
	return out
}

func retTypes(m *opt.Mutation) []types.T {
	ts := make([]types.T, len(m.Returning))
	for i, r := range m.Returning {
		ts[i] = r.T
	}
	return ts
}

// describe infers parameter types (into pht) and result columns.
func (s *session) describe(ctx context.Context, stmt ast.Statement, pht []types.T) ([]pgwire.Column, error) {
	b := s.binder(ctx, nil, nil, pht, false)
	text := func(n string) []pgwire.Column { return []pgwire.Column{{Name: n, TypeOID: pgwire.OIDText}} }
	mut := func(m *opt.Mutation, err error) ([]pgwire.Column, error) {
		if err != nil || m.Returning == nil {
			return nil, err
		}
		return colsOf(m.RetNames, retTypes(m)), nil
	}
	switch st := stmt.(type) {
	case ast.SelectStatement:
		q, err := b.BindQuery(st)
		if err != nil {
			return nil, err
		}
		return colsOf(q.Names, q.MD.Types(q.Rel.Cols)), nil
	case *ast.Insert:
		return mut(b.BindInsert(st))
	case *ast.Update:
		return mut(b.BindUpdate(st))
	case *ast.Delete:
		return mut(b.BindDelete(st))
	case *ast.Explain:
		if _, err := s.describe(ctx, st.Stmt, pht); err != nil {
			return nil, err
		}
		return text("info"), nil
	case *ast.ShowVar:
		if st.Name == "all" {
			return []pgwire.Column{{Name: "name", TypeOID: pgwire.OIDText}, {Name: "setting", TypeOID: pgwire.OIDText}}, nil
		}
		return text(st.Name), nil
	case *ast.ShowTables:
		return text("table_name"), nil
	case *ast.ShowColumns:
		return showColumnsCols, nil
	}
	for i, t := range pht {
		if t.Family == types.Unknown {
			pht[i] = types.TString
		}
	}
	return nil, nil
}

// execute runs one statement and returns its materialized result.
func (s *session) execute(ctx context.Context, stmt ast.Statement, args []any, pht []types.T) (*result, error) {
	switch st := stmt.(type) {
	case *ast.BeginTxn:
		if s.state != txnNone {
			return nil, pgerr.New(pgerr.ActiveSQLTransaction, "there is already a transaction in progress")
		}
		s.state, s.iso = txnOpen, isoOf(st.Modes.Isolation, s.defaultIso())
		s.vars["transaction_isolation"] = strings.ToLower(s.iso.String())
		return &result{tag: "BEGIN"}, nil
	case *ast.CommitTxn:
		tag := "COMMIT"
		if s.state == txnFailed {
			tag = "ROLLBACK"
		}
		if err := s.endTxn(ctx, true); err != nil {
			return nil, err
		}
		return &result{tag: tag}, nil
	case *ast.RollbackTxn:
		_ = s.endTxn(ctx, false)
		return &result{tag: "ROLLBACK"}, nil
	}
	if s.state == txnFailed {
		return nil, pgerr.New(pgerr.InFailedSQLTransaction,
			"current transaction is aborted, commands ignored until end of transaction block")
	}
	switch st := stmt.(type) {
	case *ast.SetTransaction:
		if s.state == txnOpen && s.txn == nil {
			s.iso = isoOf(st.Modes.Isolation, s.iso)
		}
		return &result{tag: "SET"}, nil
	case *ast.SetVar:
		return s.setVar(st)
	case *ast.ResetVar:
		for k, v := range defaultVars {
			if st.Name == "all" || st.Name == k {
				s.vars[k] = v
			}
		}
		return &result{tag: "RESET"}, nil
	case *ast.ShowVar:
		return s.showVar(st)
	case *ast.ShowTables:
		var names []string
		err := catalog.Txn(ctx, s.srv.db, func(txn kvapi.Txn) error {
			ts, err := catalog.ListTables(ctx, txn)
			names = names[:0]
			for _, t := range ts {
				names = append(names, t.Name)
			}
			return err
		})
		if err != nil {
			return nil, err
		}
		return textResult("table_name", names, fmt.Sprintf("SHOW %d", len(names))), nil
	case *ast.CreateTable, *ast.DropTable, *ast.CreateIndex, *ast.DropIndex, *ast.AlterTable, *ast.Analyze:
		if s.state == txnOpen && (s.txn != nil || len(s.leased) > 0) {
			return nil, pgerr.New(pgerr.FeatureNotSupported,
				"schema changes are not transactional and cannot run inside a transaction that has already executed statements")
		}
		if err := s.srv.ddl(ctx, s, stmt); err != nil {
			return nil, err
		}
		return &result{tag: stmt.StatementTag()}, nil
	}
	var res *result
	err := s.inTxn(ctx, func(txn kvapi.Txn) error {
		var err error
		res, err = s.runStmt(ctx, txn, stmt, args, pht)
		return err
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (s *session) setVar(st *ast.SetVar) (*result, error) {
	val := ""
	for i, v := range st.Values {
		if i > 0 {
			val += ", "
		}
		switch x := v.(type) {
		case *ast.StrLit:
			val += x.Value
		case *ast.ColumnRef:
			val += x.Column
		default:
			val += strings.Trim(v.String(), "'")
		}
	}
	if st.Values == nil {
		val = defaultVars[st.Name]
	}
	switch st.Name {
	case "transaction_isolation", "default_transaction_isolation":
		switch strings.ToLower(val) {
		case "serializable":
			val = "serializable"
		default:
			val = "snapshot"
		}
		if st.Name == "transaction_isolation" && s.state == txnOpen && s.txn == nil && val == "serializable" {
			s.iso = kvapi.Serializable
		}
	case "server_version", "server_encoding", "integer_datetimes":
		return nil, pgerr.New("55P02", "parameter %q cannot be changed", st.Name)
	}
	s.vars[st.Name] = val
	switch st.Name {
	case "application_name", "client_encoding", "datestyle", "timezone", "standard_conforming_strings", "intervalstyle":
		names := map[string]string{"datestyle": "DateStyle", "timezone": "TimeZone", "intervalstyle": "IntervalStyle"}
		n := st.Name
		if x, ok := names[n]; ok {
			n = x
		}
		s.changes[n] = val
	}
	return &result{tag: "SET"}, nil
}

func (s *session) showVar(st *ast.ShowVar) (*result, error) {
	if st.Name == "all" {
		r := &result{cols: []pgwire.Column{{Name: "name", TypeOID: pgwire.OIDText}, {Name: "setting", TypeOID: pgwire.OIDText}}, tag: "SHOW"}
		for k, v := range s.vars {
			r.rows = append(r.rows, []any{k, v})
		}
		return r, nil
	}
	v, ok := s.vars[st.Name]
	if !ok {
		return nil, pgerr.New(pgerr.UndefinedObject, "unrecognized configuration parameter %q", st.Name)
	}
	if st.Name == "transaction_isolation" && s.state == txnNone {
		v = s.vars["default_transaction_isolation"]
	}
	return textResult(st.Name, []string{v}, "SHOW"), nil
}

var showColumnsCols = []pgwire.Column{{Name: "column_name", TypeOID: pgwire.OIDText},
	{Name: "data_type", TypeOID: pgwire.OIDText}, {Name: "is_nullable", TypeOID: pgwire.OIDBool},
	{Name: "column_default", TypeOID: pgwire.OIDText}}

// runStmt executes a row-returning or DML statement inside txn.
func (s *session) runStmt(ctx context.Context, txn kvapi.Txn, stmt ast.Statement, args []any, pht []types.T) (*result, error) {
	b := s.binder(ctx, txn, args, append([]types.T(nil), pht...), true)
	switch st := stmt.(type) {
	case ast.SelectStatement:
		q, plan, err := s.planQuery(b, st)
		if err != nil {
			return nil, err
		}
		rows, err := s.runPlan(b, plan, q.Rel.Cols, false)
		if err != nil {
			return nil, err
		}
		return &result{cols: colsOf(q.Names, q.MD.Types(q.Rel.Cols)), rows: rows}, nil
	case *ast.Insert, *ast.Update, *ast.Delete:
		return s.runMutation(b, stmt)
	case *ast.Explain:
		return s.explain(b, st)
	case *ast.ShowColumns:
		t, err := s.ResolveTable(ctx, st.Table.Name)
		if err != nil {
			return nil, err
		}
		r := &result{cols: showColumnsCols, tag: "SHOW"}
		for _, c := range t.Columns {
			if c.State == catalog.Public && !c.Hidden {
				var def any
				if c.Default != "" {
					def = c.Default
				}
				r.rows = append(r.rows, []any{c.Name, c.Type.String(), c.Nullable, def})
			}
		}
		return r, nil
	}
	return nil, pgerr.New(pgerr.FeatureNotSupported, "unsupported statement %s", stmt.StatementTag())
}

func (s *session) planQuery(b *opt.Binder, st ast.SelectStatement) (*opt.Query, *opt.Plan, error) {
	q, err := b.BindQuery(st)
	if err != nil {
		return nil, nil, err
	}
	o := &opt.Optimizer{Ctx: b.Ctx, MD: b.MD, Cat: s}
	plan, err := o.Optimize(q.Rel)
	return q, plan, err
}

// runPlan executes a plan and returns wire-ready rows in cols order.
func (s *session) runPlan(b *opt.Binder, plan *opt.Plan, cols []opt.ColID, analyze bool) ([][]any, error) {
	bld := &opt.Builder{MD: b.MD, Opt: &opt.Optimizer{Ctx: b.Ctx, MD: b.MD, Cat: s}, Analyze: analyze}
	op, err := bld.BuildOrdered(plan, cols)
	if err != nil {
		return nil, err
	}
	ts := b.MD.Types(cols)
	var rows [][]any
	for {
		if err := b.Ctx.Err(); err != nil {
			return nil, pgerr.Wrap(err, pgerr.QueryCanceled, "query canceled")
		}
		bt, err := op.Next(b.Eval)
		if err != nil {
			return nil, err
		}
		if bt == nil {
			return rows, nil
		}
		for i := 0; i < bt.N; i++ {
			row := make([]any, len(ts))
			for c := range ts {
				row[c] = types.ToWire(bt.Cols[c].Get(i), ts[c])
			}
			rows = append(rows, row)
		}
	}
}

func (s *session) explain(b *opt.Binder, st *ast.Explain) (*result, error) {
	var plan *opt.Plan
	var cols []opt.ColID
	var err error
	analyze := st.Analyze
	switch in := st.Stmt.(type) {
	case ast.SelectStatement:
		var q *opt.Query
		if q, plan, err = s.planQuery(b, in); err == nil {
			cols = q.Rel.Cols
		}
	case *ast.Insert, *ast.Update, *ast.Delete:
		var m *opt.Mutation
		if m, err = bindMutation(b, in); err == nil {
			o := &opt.Optimizer{Ctx: b.Ctx, MD: b.MD, Cat: s}
			plan, err = o.Optimize(m.Input)
			cols = m.Input.Cols
			analyze = false // EXPLAIN ANALYZE of DML shows the row source plan only
		}
	default:
		return nil, pgerr.New(pgerr.FeatureNotSupported, "EXPLAIN is not supported for %s", st.Stmt.StatementTag())
	}
	if err != nil {
		return nil, err
	}
	if analyze {
		if _, err := s.runPlan(b, plan, cols, true); err != nil {
			return nil, err
		}
	}
	return textResult("info", plan.Explain(b.MD, analyze), "EXPLAIN"), nil
}

var _ = io.EOF
