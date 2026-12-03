package pgwire_test

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/Otheneus/distsql/pkg/pgwire"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/ast"
	"github.com/Otheneus/distsql/pkg/sql/parser"
)

// fakeExecutor is a tiny SQL "engine" for protocol tests. It uses the real
// parser and evaluates constant SELECT lists (literals, placeholders, casts,
// + - * / ||, a few functions), tracks transaction state for BEGIN / COMMIT /
// ROLLBACK, accepts SET/SHOW, and counts VALUES rows for INSERT. Special
// functions:
//
//	generate_series(a, b)  one int8 row per value (must be the only column)
//	fail('SQLSTATE')       returns an error with that code
//	pg_sleep(seconds)      sleeps, honouring context cancellation
type fakeExecutor struct {
	mu       sync.Mutex
	sessions []*fakeSession
}

func (e *fakeExecutor) NewSession(ctx context.Context, args pgwire.SessionArgs) (pgwire.Session, error) {
	if args.Database == "nodb" {
		return nil, pgerr.New(pgerr.InvalidCatalogName, "database %q does not exist", args.Database)
	}
	s := &fakeSession{args: args, txn: pgwire.TxnIdle, vars: map[string]string{}, changes: map[string]string{}}
	e.mu.Lock()
	e.sessions = append(e.sessions, s)
	e.mu.Unlock()
	return s, nil
}

type fakeSession struct {
	args    pgwire.SessionArgs
	txn     pgwire.TxnStatus
	vars    map[string]string
	changes map[string]string
	syncs   int
	closed  bool
}

func (s *fakeSession) Query(ctx context.Context, sql string) (pgwire.Results, error) {
	stmts, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	rs := &pgwire.SliceResults{}
	for _, st := range stmts {
		st := st
		rs.Funcs = append(rs.Funcs, func(ctx context.Context) (pgwire.Result, error) {
			return s.exec(ctx, st, nil, nil)
		})
	}
	return rs, nil
}

func (s *fakeSession) Prepare(ctx context.Context, sql string, oids []uint32) (pgwire.Statement, error) {
	ps, err := parser.ParseWithInfo(sql)
	if err != nil {
		return nil, err
	}
	if len(ps) != 1 {
		return nil, pgerr.New(pgerr.SyntaxError, "cannot insert multiple commands into a prepared statement")
	}
	st := &fakeStmt{s: s, ast: ps[0].AST, params: make([]uint32, ps[0].NumPlaceholders)}
	copy(st.params, oids)
	// Infer placeholder types from casts: $1::int8.
	forEachExpr(st.ast, func(e ast.Expr) {
		ast.WalkExpr(e, func(x ast.Expr) bool {
			if c, ok := x.(*ast.CastExpr); ok {
				if p, ok := c.Expr.(*ast.Placeholder); ok && st.params[p.Index-1] == 0 {
					st.params[p.Index-1] = oidOf(c.Type)
				}
			}
			return true
		})
	})
	st.cols, err = columnsOf(st.ast, st.params)
	if err != nil {
		return nil, err
	}
	return st, nil
}

func (s *fakeSession) TxnStatus() pgwire.TxnStatus { return s.txn }
func (s *fakeSession) Close() error                { s.closed = true; return nil }

func (s *fakeSession) Sync(ctx context.Context) error { s.syncs++; return nil }

func (s *fakeSession) TakeParamChanges() map[string]string {
	c := s.changes
	s.changes = map[string]string{}
	return c
}

type fakeStmt struct {
	s      *fakeSession
	ast    ast.Statement
	params []uint32
	cols   []pgwire.Column
}

func (st *fakeStmt) ParamOIDs() []uint32      { return st.params }
func (st *fakeStmt) Columns() []pgwire.Column { return st.cols }
func (st *fakeStmt) Close() error             { return nil }
func (st *fakeStmt) Execute(ctx context.Context, args []any) (pgwire.Result, error) {
	return st.s.exec(ctx, st.ast, args, st.params)
}

func forEachExpr(st ast.Statement, fn func(ast.Expr)) {
	switch t := st.(type) {
	case *ast.Select:
		for _, se := range t.Exprs {
			fn(se.Expr)
		}
	case *ast.Insert:
		if v, ok := t.Rows.(*ast.ValuesClause); ok {
			for _, r := range v.Rows {
				for _, e := range r {
					fn(e)
				}
			}
		}
	}
}

func oidOf(t *ast.Type) uint32 {
	switch t.Kind {
	case ast.TypeInt2:
		return pgwire.OIDInt2
	case ast.TypeInt4:
		return pgwire.OIDInt4
	case ast.TypeInt8:
		return pgwire.OIDInt8
	case ast.TypeFloat4:
		return pgwire.OIDFloat4
	case ast.TypeFloat8:
		return pgwire.OIDFloat8
	case ast.TypeDecimal:
		return pgwire.OIDNumeric
	case ast.TypeBool:
		return pgwire.OIDBool
	case ast.TypeDate:
		return pgwire.OIDDate
	case ast.TypeTimestamp:
		return pgwire.OIDTimestamp
	case ast.TypeTimestampTZ:
		return pgwire.OIDTimestampTZ
	case ast.TypeBytes:
		return pgwire.OIDBytea
	case ast.TypeVarchar:
		return pgwire.OIDVarchar
	}
	return pgwire.OIDText
}

func typeOfExpr(e ast.Expr, params []uint32) uint32 {
	switch t := e.(type) {
	case *ast.NumLit:
		if t.IsFloat {
			return pgwire.OIDFloat8
		}
		return pgwire.OIDInt8
	case *ast.BoolLit:
		return pgwire.OIDBool
	case *ast.Placeholder:
		if t.Index <= len(params) && params[t.Index-1] != 0 {
			return params[t.Index-1]
		}
		return pgwire.OIDText
	case *ast.CastExpr:
		return oidOf(t.Type)
	case *ast.UnaryExpr:
		return typeOfExpr(t.Expr, params)
	case *ast.BinaryExpr:
		if t.Op == ast.OpConcat {
			return pgwire.OIDText
		}
		if t.Op.IsComparison() {
			return pgwire.OIDBool
		}
		return typeOfExpr(t.Left, params)
	case *ast.FuncExpr:
		switch t.Name {
		case "generate_series", "fail":
			return pgwire.OIDInt8
		case "now":
			return pgwire.OIDTimestampTZ
		}
	}
	return pgwire.OIDText
}

func columnsOf(st ast.Statement, params []uint32) ([]pgwire.Column, error) {
	switch t := st.(type) {
	case *ast.Select:
		if len(t.From) > 0 {
			return nil, pgerr.New(pgerr.UndefinedTable, "relation %q does not exist", t.From[0].String())
		}
		cols := []pgwire.Column{}
		for _, se := range t.Exprs {
			name := se.As
			if name == "" {
				switch x := se.Expr.(type) {
				case *ast.FuncExpr:
					name = x.Name
				case *ast.ColumnRef:
					name = x.Column
				default:
					name = "?column?"
				}
			}
			cols = append(cols, pgwire.Column{Name: name, TypeOID: typeOfExpr(se.Expr, params)})
		}
		return cols, nil
	case *ast.ShowVar:
		return []pgwire.Column{{Name: t.Name, TypeOID: pgwire.OIDText}}, nil
	}
	return nil, nil
}

func (s *fakeSession) exec(ctx context.Context, st ast.Statement, args []any, params []uint32) (res pgwire.Result, err error) {
	defer func() {
		if err != nil && s.txn == pgwire.TxnInBlock {
			s.txn = pgwire.TxnFailed
		}
	}()
	if s.txn == pgwire.TxnFailed {
		switch st.(type) {
		case *ast.CommitTxn, *ast.RollbackTxn:
		default:
			return nil, pgerr.New(pgerr.InFailedSQLTransaction,
				"current transaction is aborted, commands ignored until end of transaction block")
		}
	}
	switch t := st.(type) {
	case *ast.BeginTxn:
		s.txn = pgwire.TxnInBlock
		return pgwire.NewTagResult("BEGIN"), nil
	case *ast.CommitTxn:
		tag := "COMMIT"
		if s.txn == pgwire.TxnFailed {
			tag = "ROLLBACK"
		}
		s.txn = pgwire.TxnIdle
		return pgwire.NewTagResult(tag), nil
	case *ast.RollbackTxn:
		s.txn = pgwire.TxnIdle
		return pgwire.NewTagResult("ROLLBACK"), nil
	case *ast.SetVar:
		v := ""
		for i, e := range t.Values {
			if i > 0 {
				v += ", "
			}
			if sl, ok := e.(*ast.StrLit); ok {
				v += sl.Value
			} else {
				v += e.String()
			}
		}
		s.vars[t.Name] = v
		if t.Name == "application_name" {
			s.changes[t.Name] = v
		}
		return pgwire.NewTagResult("SET"), nil
	case *ast.ShowVar:
		v, ok := s.vars[t.Name]
		if !ok {
			return nil, pgerr.New(pgerr.UndefinedObject, "unrecognized configuration parameter %q", t.Name)
		}
		return pgwire.NewRowsResult([]pgwire.Column{{Name: t.Name, TypeOID: pgwire.OIDText}}, [][]any{{v}}), nil
	case *ast.Insert:
		n := 0
		if v, ok := t.Rows.(*ast.ValuesClause); ok {
			n = len(v.Rows)
			for _, r := range v.Rows {
				for _, e := range r {
					if _, err := eval(ctx, e, args); err != nil {
						return nil, err
					}
				}
			}
		}
		return pgwire.NewTagResult(fmt.Sprintf("INSERT 0 %d", n)), nil
	case *ast.Select:
		if params == nil {
			params = make([]uint32, 0)
		}
		cols, err := columnsOf(t, params)
		if err != nil {
			return nil, err
		}
		if len(t.Exprs) == 1 {
			if f, ok := t.Exprs[0].Expr.(*ast.FuncExpr); ok && f.Name == "generate_series" {
				lo, err := eval(ctx, f.Args[0], args)
				if err != nil {
					return nil, err
				}
				hi, err := eval(ctx, f.Args[1], args)
				if err != nil {
					return nil, err
				}
				return &seriesResult{cols: cols, next: lo.(int64), hi: hi.(int64)}, nil
			}
		}
		row := make([]any, len(t.Exprs))
		for i, se := range t.Exprs {
			if row[i], err = eval(ctx, se.Expr, args); err != nil {
				return nil, err
			}
		}
		return pgwire.NewRowsResult(cols, [][]any{row}), nil
	}
	return nil, pgerr.New(pgerr.FeatureNotSupported, "fake executor does not support %s", st.StatementTag())
}

// seriesResult streams generate_series rows lazily.
type seriesResult struct {
	cols     []pgwire.Column
	next, hi int64
	n        int
	closed   bool
}

func (r *seriesResult) Columns() []pgwire.Column { return r.cols }
func (r *seriesResult) Next(context.Context) ([]any, error) {
	if r.next > r.hi {
		return nil, io.EOF
	}
	r.next++
	r.n++
	return []any{r.next - 1}, nil
}
func (r *seriesResult) CommandTag() string { return "SELECT " + strconv.Itoa(r.n) }
func (r *seriesResult) Close() error       { r.closed = true; return nil }

func eval(ctx context.Context, e ast.Expr, args []any) (any, error) {
	switch t := e.(type) {
	case *ast.NumLit:
		if t.IsFloat {
			return t.Float64()
		}
		return t.Int64()
	case *ast.StrLit:
		return t.Value, nil
	case *ast.BoolLit:
		return t.Value, nil
	case *ast.NullLit:
		return nil, nil
	case *ast.Placeholder:
		if t.Index > len(args) {
			return nil, pgerr.New(pgerr.UndefinedParameter, "there is no parameter $%d", t.Index)
		}
		return args[t.Index-1], nil
	case *ast.UnaryExpr:
		v, err := eval(ctx, t.Expr, args)
		if err != nil {
			return nil, err
		}
		switch x := v.(type) {
		case int64:
			return -x, nil
		case float64:
			return -x, nil
		}
	case *ast.CastExpr:
		v, err := eval(ctx, t.Expr, args)
		if err != nil || v == nil {
			return v, err
		}
		return castTo(v, t.Type)
	case *ast.BinaryExpr:
		l, err := eval(ctx, t.Left, args)
		if err != nil {
			return nil, err
		}
		r, err := eval(ctx, t.Right, args)
		if err != nil {
			return nil, err
		}
		if l == nil || r == nil {
			return nil, nil
		}
		if t.Op == ast.OpConcat {
			return fmt.Sprint(l) + fmt.Sprint(r), nil
		}
		if t.Op == ast.OpEq {
			return fmt.Sprint(l) == fmt.Sprint(r), nil
		}
		li, lok := l.(int64)
		ri, rok := r.(int64)
		if lok && rok {
			switch t.Op {
			case ast.OpAdd:
				return li + ri, nil
			case ast.OpSub:
				return li - ri, nil
			case ast.OpMul:
				return li * ri, nil
			case ast.OpDiv:
				if ri == 0 {
					return nil, pgerr.New(pgerr.DivisionByZero, "division by zero")
				}
				return li / ri, nil
			}
		}
		lf, _ := toF(l)
		rf, _ := toF(r)
		switch t.Op {
		case ast.OpAdd:
			return lf + rf, nil
		case ast.OpSub:
			return lf - rf, nil
		case ast.OpMul:
			return lf * rf, nil
		case ast.OpDiv:
			return lf / rf, nil
		}
	case *ast.FuncExpr:
		switch t.Name {
		case "version":
			return "PostgreSQL 16.0 (distsql fake executor)", nil
		case "now":
			return time.Now().UTC(), nil
		case "fail":
			code, _ := eval(ctx, t.Args[0], args)
			return nil, pgerr.New(fmt.Sprint(code), "injected failure %v", code).WithDetail("from fail()")
		case "pg_sleep":
			v, err := eval(ctx, t.Args[0], args)
			if err != nil {
				return nil, err
			}
			secs, _ := toF(v)
			select {
			case <-time.After(time.Duration(secs * float64(time.Second))):
				return "", nil
			case <-ctx.Done():
				return nil, pgerr.Wrap(ctx.Err(), pgerr.QueryCanceled, "canceling statement due to user request")
			}
		}
		return nil, pgerr.New(pgerr.UndefinedFunction, "function %s does not exist", t.Name)
	}
	return nil, pgerr.New(pgerr.FeatureNotSupported, "fake executor cannot evaluate %s", e.String())
}

func toF(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	return 0, false
}

func castTo(v any, t *ast.Type) (any, error) {
	switch {
	case t.IsInteger():
		switch x := v.(type) {
		case int64:
			return x, nil
		case float64:
			return int64(x), nil
		case string:
			n, err := strconv.ParseInt(x, 10, 64)
			if err != nil {
				return nil, pgerr.New(pgerr.InvalidTextRepresentation, "invalid input syntax for type integer: %q", x)
			}
			return n, nil
		}
	case t.Kind == ast.TypeFloat8 || t.Kind == ast.TypeFloat4:
		if f, ok := toF(v); ok {
			return f, nil
		}
	case t.Kind == ast.TypeDecimal:
		return fmt.Sprint(v), nil
	case t.Kind == ast.TypeBool:
		switch x := v.(type) {
		case bool:
			return x, nil
		case string:
			return x == "t" || x == "true", nil
		}
	case t.IsString():
		return fmt.Sprint(v), nil
	default:
		return v, nil
	}
	return nil, pgerr.New(pgerr.DatatypeMismatch, "cannot cast %T to %s", v, t)
}
