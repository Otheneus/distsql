package pgwire

import (
	"context"
	"io"
	"net"
	"strconv"
)

// This file defines the contract between the wire protocol server and the
// SQL layer. pgwire never parses or executes SQL itself; it translates
// protocol messages into calls on these interfaces.
//
// Call sequence per connection:
//
//	Executor.NewSession                       after startup/auth
//	  Session.Query(sql)                      simple 'Q' message
//	    Results.NextResult -> Result          one Result per statement
//	      Result.Columns / Next... / CommandTag / Close
//	    Results.Close
//	  Session.Prepare(sql, oids) -> Statement extended 'P' (Parse)
//	    Statement.ParamOIDs / Columns         'D' (Describe), 'B' (Bind)
//	    Statement.Execute(args) -> Result     first 'E' (Execute) of a portal
//	      Result.Next...                      may span several 'E' messages
//	                                          when the client sets a row limit
//	    Statement.Close                       'C' (Close) or connection end
//	  Syncer.Sync (optional)                  'S' (Sync)
//	  Session.TxnStatus                       before every ReadyForQuery
//	Session.Close                             connection end
//
// All calls for one Session come from a single goroutine (the connection's),
// so a Session needs no internal locking. Different sessions run
// concurrently. The ctx passed to a call is cancelled if the client sends a
// CancelRequest or the server shuts down; it must not be retained after the
// call returns.
//
// Queries drivers send on connect. pgwire routes everything to the session,
// so the SQL layer should handle at least these gracefully (none of them are
// sent by pgx by default; psql and JDBC/ORMs send some):
//
//	SELECT version()                          -> one text row
//	SET extra_float_digits = 3                -> accept (pgjdbc, psycopg)
//	SET application_name = '...'              -> accept, ideally report via ParamReporter
//	SET client_encoding = 'UTF8', SET datestyle = ..., SET TimeZone = ...
//	SHOW transaction_isolation, SHOW server_version, SHOW standard_conforming_strings
//	SELECT current_setting('...'), current_database(), current_schema()
//	BEGIN / COMMIT / ROLLBACK (pgx BeginTx sends "begin isolation level ...")
//	queries against pg_catalog / information_schema (psql \d, ORMs): it is
//	fine to return 42P01/0A000 errors for those.
//
// Empty queries: pgwire itself answers a simple query that yields no Result
// and an extended Parse of a blank string with EmptyQueryResponse. A Result
// whose CommandTag is "" and Columns is nil is also reported as
// EmptyQueryResponse (e.g. a prepared statement consisting only of comments).

// TxnStatus is the transaction status reported in ReadyForQuery.
type TxnStatus byte

const (
	TxnIdle    TxnStatus = 'I' // not in a transaction block
	TxnInBlock TxnStatus = 'T' // in a transaction block (after BEGIN)
	TxnFailed  TxnStatus = 'E' // in a failed transaction block (until ROLLBACK)
)

// SessionArgs are the connection parameters passed to NewSession.
type SessionArgs struct {
	User     string
	Database string // defaults to User if the client did not send one
	// Params holds every startup parameter the client sent (user, database,
	// application_name, client_encoding, options, ...).
	Params     map[string]string
	RemoteAddr net.Addr
	// ProcessID is the backend "pid" reported to the client (BackendKeyData);
	// handy for SELECT pg_backend_pid() and logging.
	ProcessID uint32
}

// Executor creates sessions. It is implemented by the SQL layer.
type Executor interface {
	// NewSession is called once per connection after authentication. An
	// error is reported to the client as FATAL and the connection is closed
	// (e.g. 3D000 invalid_catalog_name for an unknown database).
	NewSession(ctx context.Context, args SessionArgs) (Session, error)
}

// Session is the per-connection SQL state: current transaction, session
// variables, prepared statements' backing plans.
type Session interface {
	// Query runs a simple-protocol query string, which may contain several
	// ';'-separated statements. Postgres runs such a string as one implicit
	// transaction unless it contains explicit BEGIN/COMMIT; the session is
	// responsible for that.
	//
	// Statements must execute lazily: statement k+1 should run only when
	// NextResult is called after the Result of statement k was consumed.
	// A syntax error in the string can be returned directly from Query (then
	// nothing executes) or from the first NextResult.
	Query(ctx context.Context, sql string) (Results, error)

	// Prepare parses and plans one statement for the extended protocol.
	// paramOIDs are the types the client specified (may be shorter than the
	// number of placeholders; 0 means "unspecified, infer it"). The returned
	// Statement's ParamOIDs must have one entry per placeholder; entries the
	// SQL layer could not infer may be 0 and are then treated as text.
	// Multiple statements must be rejected with 42601 ("cannot insert multiple
	// commands into a prepared statement").
	Prepare(ctx context.Context, sql string, paramOIDs []uint32) (Statement, error)

	// TxnStatus reports the current transaction state.
	TxnStatus() TxnStatus

	// Close releases the session (rolling back any open transaction).
	Close() error
}

// Results iterates over the per-statement results of a simple query.
type Results interface {
	// NextResult executes the next statement and returns its Result, or
	// io.EOF when there are no more statements. If it returns an error other
	// than io.EOF, the error is sent to the client and the remaining
	// statements are skipped. pgwire fully consumes and closes each Result
	// before calling NextResult again.
	NextResult(ctx context.Context) (Result, error)
	// Close is called once, after NextResult returned io.EOF or an error (or
	// if the connection breaks); it should release resources and finish the
	// implicit transaction if any.
	Close() error
}

// Statement is a prepared statement.
type Statement interface {
	// ParamOIDs returns the type of each placeholder $1..$n.
	ParamOIDs() []uint32
	// Columns describes the result rows, or nil if the statement returns no
	// rows (INSERT without RETURNING, DDL, SET, ...). Must be non-nil
	// (possibly empty) for row-returning statements.
	Columns() []Column
	// Execute runs the statement with decoded arguments (one per placeholder;
	// see decodeParam in types.go for the Go types: int64, float64, bool,
	// string, []byte, time.Time, time.Duration or nil). The returned Result
	// streams rows.
	Execute(ctx context.Context, args []any) (Result, error)
	// Close releases the statement.
	Close() error
}

// Result is the outcome of one statement. Rows are pulled one at a time so
// large results stream and portals can be suspended.
type Result interface {
	// Columns describes the rows; nil for statements that return no rows.
	// For prepared statements it must match Statement.Columns.
	Columns() []Column
	// Next returns the next row (one value per column; see types.go for the
	// accepted Go types) or io.EOF when done. Statements without rows return
	// io.EOF immediately. The row slice may be reused by the next call.
	Next(ctx context.Context) ([]any, error)
	// CommandTag is the Postgres command tag, valid after Next returned io.EOF:
	// "SELECT 5", "INSERT 0 3", "UPDATE 2", "DELETE 1", "CREATE TABLE",
	// "BEGIN", "COMMIT", "ROLLBACK", "SET", "SHOW" ...
	CommandTag() string
	// Close releases resources; called exactly once, possibly before all rows
	// were read (portal closed, connection dropped).
	Close() error
}

// Syncer may optionally be implemented by a Session. pgwire calls Sync when
// the client sends a Sync message in the extended protocol, before
// ReadyForQuery. Postgres commits an implicit transaction at Sync; a session
// that wraps extended-protocol statements in an implicit transaction can
// commit it here. A returned error is sent as ErrorResponse.
type Syncer interface {
	Sync(ctx context.Context) error
}

// ParamReporter may optionally be implemented by a Session. After each
// statement pgwire calls TakeParamChanges and sends a ParameterStatus message
// for each returned entry (Postgres reports e.g. application_name, TimeZone,
// DateStyle, standard_conforming_strings when they change via SET).
type ParamReporter interface {
	TakeParamChanges() map[string]string
}

// ---------------------------------------------------------------------------
// Helpers for implementing the interfaces.

// RowsResult is a Result backed by an in-memory slice of rows.
type RowsResult struct {
	Cols []Column
	Rows [][]any
	// Tag is the command tag; if empty and Cols is non-nil, "SELECT <n>" is
	// used.
	Tag string
	i   int
}

// NewRowsResult returns a Result producing rows with the "SELECT n" tag.
func NewRowsResult(cols []Column, rows [][]any) *RowsResult {
	if cols == nil {
		cols = []Column{}
	}
	return &RowsResult{Cols: cols, Rows: rows}
}

// NewTagResult returns a row-less Result with the given command tag.
func NewTagResult(tag string) *RowsResult { return &RowsResult{Tag: tag} }

func (r *RowsResult) Columns() []Column { return r.Cols }

func (r *RowsResult) Next(context.Context) ([]any, error) {
	if r.i >= len(r.Rows) {
		return nil, io.EOF
	}
	r.i++
	return r.Rows[r.i-1], nil
}

func (r *RowsResult) CommandTag() string {
	if r.Tag == "" && r.Cols != nil {
		return "SELECT " + strconv.Itoa(len(r.Rows))
	}
	return r.Tag
}

func (r *RowsResult) Close() error { return nil }

// SliceResults is a Results over pre-built Results (or a per-statement
// function), handy for tests and simple executors.
type SliceResults struct {
	// Funcs[i] produces the Result (or error) of statement i.
	Funcs []func(ctx context.Context) (Result, error)
	i     int
}

func (s *SliceResults) NextResult(ctx context.Context) (Result, error) {
	if s.i >= len(s.Funcs) {
		return nil, io.EOF
	}
	s.i++
	return s.Funcs[s.i-1](ctx)
}

func (s *SliceResults) Close() error { return nil }
