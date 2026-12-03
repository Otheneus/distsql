// Package pgwire implements the server side of the PostgreSQL v3 wire
// protocol: startup (SSL/GSSENC negotiation refused with 'N', trust or
// cleartext-password auth), the simple query protocol and the extended query
// protocol (Parse/Bind/Describe/Execute/Sync/Close/Flush) with text and
// binary formats, CancelRequest and Terminate.
//
// SQL is executed by the Executor/Session interfaces in executor.go, which
// the SQL layer implements. Errors returned by the SQL layer are mapped to
// ErrorResponse messages with SQLSTATE codes via package pgerr.
package pgwire

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
)

// Config configures a Server.
type Config struct {
	// Authenticate enables cleartext password authentication when non-nil:
	// the client is asked for a password and Authenticate decides. A non-nil
	// error rejects the login (reported as 28P01 unless it carries its own
	// SQLSTATE). When nil, every user is trusted (AuthenticationOk).
	Authenticate func(ctx context.Context, user, password, database string) error
	// ServerVersion is reported in the server_version ParameterStatus.
	// Default "16.0".
	ServerVersion string
	// Params are additional / overriding ParameterStatus values sent at
	// startup.
	Params map[string]string
	// Logf receives diagnostic messages (connection errors, panics). Optional.
	Logf func(format string, args ...any)
	// MaxMessageSize bounds a single client message. Default 64 MiB.
	MaxMessageSize int
}

// ErrServerClosed is returned by Serve after Close.
var ErrServerClosed = errors.New("pgwire: server closed")

// Server accepts Postgres connections and serves them using an Executor.
type Server struct {
	exec Executor
	cfg  Config

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	closed    bool
	listeners map[net.Listener]struct{}
	conns     map[*conn]struct{}
	wg        sync.WaitGroup
	nextPID   atomic.Uint32
}

// NewServer returns a Server that executes SQL with exec.
func NewServer(exec Executor, cfg Config) *Server {
	if cfg.ServerVersion == "" {
		cfg.ServerVersion = "16.0"
	}
	if cfg.MaxMessageSize <= 0 {
		cfg.MaxMessageSize = 64 << 20
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{exec: exec, cfg: cfg, ctx: ctx, cancel: cancel,
		listeners: map[net.Listener]struct{}{}, conns: map[*conn]struct{}{}}
}

func (s *Server) logf(format string, args ...any) {
	if s.cfg.Logf != nil {
		s.cfg.Logf(format, args...)
	}
}

// Serve accepts connections on ln until Close is called (then it returns
// ErrServerClosed) or Accept fails.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrServerClosed
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.listeners, ln)
		s.mu.Unlock()
	}()
	for {
		nc, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return ErrServerClosed
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return err
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.ServeConn(s.ctx, nc); err != nil {
				s.logf("pgwire: connection from %v: %v", nc.RemoteAddr(), err)
			}
		}()
	}
}

// Close stops all listeners, closes all connections and waits for their
// goroutines (started by Serve) to finish.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	for ln := range s.listeners {
		ln.Close()
	}
	for c := range s.conns {
		c.nc.Close()
	}
	s.mu.Unlock()
	s.cancel()
	s.wg.Wait()
	return nil
}

// cancelKey identifies a connection for CancelRequest.
type cancelKey struct{ pid, secret uint32 }

func (s *Server) cancelQuery(key cancelKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		if c.pid == key.pid && c.secret == key.secret {
			c.cancelCurrent()
			return
		}
	}
}

// ServeConn serves one already-accepted connection until the client
// terminates or an I/O error occurs. It closes nc before returning.
func (s *Server) ServeConn(ctx context.Context, nc net.Conn) (err error) {
	c := &conn{
		srv:     s,
		nc:      nc,
		rd:      bufio.NewReaderSize(nc, 16<<10),
		stmts:   map[string]*prepStmt{},
		portals: map[string]*portal{},
	}
	ctx, cancel := context.WithCancel(ctx)
	c.connCtx = ctx
	defer cancel()
	defer nc.Close()
	defer func() {
		if r := recover(); r != nil {
			s.logf("pgwire: panic serving %v: %v\n%s", nc.RemoteAddr(), r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrServerClosed
	}
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		c.cleanup()
	}()

	ok, err := c.handshake(ctx)
	if err != nil || !ok {
		return err
	}
	return c.serve(ctx)
}

// ---------------------------------------------------------------------------
// Connection

type prepStmt struct {
	name      string
	stmt      Statement // nil for an empty query
	paramOIDs []uint32
	cols      []Column
	portals   map[*portal]struct{}
}

type portal struct {
	name    string
	ps      *prepStmt
	args    []any
	formats []int16 // result format codes as sent in Bind (0, 1 or n entries)
	res     Result  // set once execution started
	done    bool
	tag     string
}

type conn struct {
	srv      *Server
	nc       net.Conn
	rd       *bufio.Reader
	wbuf     []byte
	msgStart int // offset in wbuf of the message being built
	connCtx  context.Context

	pid, secret uint32
	sess        Session

	stmts          map[string]*prepStmt
	portals        map[string]*portal
	ignoreTillSync bool

	cancelMu sync.Mutex
	cancelFn context.CancelFunc
}

func (c *conn) cancelCurrent() {
	c.cancelMu.Lock()
	if c.cancelFn != nil {
		c.cancelFn()
	}
	c.cancelMu.Unlock()
}

// queryCtx returns a context for one client message, cancellable by
// CancelRequest.
func (c *conn) queryCtx(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	c.cancelMu.Lock()
	c.cancelFn = cancel
	c.cancelMu.Unlock()
	return ctx, func() {
		c.cancelMu.Lock()
		c.cancelFn = nil
		c.cancelMu.Unlock()
		cancel()
	}
}

func (c *conn) cleanup() {
	for _, p := range c.portals {
		c.closePortal(p)
	}
	for _, ps := range c.stmts {
		if ps.stmt != nil {
			ps.stmt.Close()
		}
	}
	if c.sess != nil {
		c.sess.Close()
	}
}

const (
	sslRequestCode     = 80877103
	gssEncRequestCode  = 80877104
	cancelRequestCode  = 80877102
	protocolVersion3   = 3 << 16
	maxStartupPacketSz = 10000
)

// handshake performs the startup phase. It returns ok=false (and nil error)
// for connections that end normally during startup (CancelRequest).
func (c *conn) handshake(ctx context.Context) (bool, error) {
	var params map[string]string
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(c.rd, hdr[:]); err != nil {
			return false, err
		}
		n := int(binary.BigEndian.Uint32(hdr[:4]))
		code := binary.BigEndian.Uint32(hdr[4:])
		if n < 8 || n > maxStartupPacketSz {
			return false, fmt.Errorf("invalid startup packet length %d", n)
		}
		body := make([]byte, n-8)
		if _, err := io.ReadFull(c.rd, body); err != nil {
			return false, err
		}
		switch {
		case code == sslRequestCode || code == gssEncRequestCode:
			// Encryption is not supported; the client continues in plain text
			// (or gives up if it requires encryption).
			if _, err := c.nc.Write([]byte{'N'}); err != nil {
				return false, err
			}
			continue
		case code == cancelRequestCode:
			if len(body) == 8 {
				c.srv.cancelQuery(cancelKey{binary.BigEndian.Uint32(body), binary.BigEndian.Uint32(body[4:])})
			}
			return false, nil
		case code>>16 == 3:
			var unrecognized []string
			params, unrecognized = parseStartupParams(body)
			if code != protocolVersion3 || len(unrecognized) > 0 {
				// NegotiateProtocolVersion: we speak 3.0 only.
				c.begin('v')
				c.int32(0)
				c.int32(int32(len(unrecognized)))
				for _, o := range unrecognized {
					c.cstring(o)
				}
				c.end()
			}
		default:
			c.sendError(&pgerr.Error{Code: pgerr.FeatureNotSupported, Severity: "FATAL",
				Message: fmt.Sprintf("unsupported frontend protocol %d.%d: server supports 3.0", code>>16, code&0xffff)})
			c.flush()
			return false, nil
		}
		break
	}

	user := params["user"]
	if user == "" {
		c.sendError(&pgerr.Error{Code: pgerr.InvalidAuthorizationSpecification, Severity: "FATAL",
			Message: "no PostgreSQL user name specified in startup packet"})
		c.flush()
		return false, nil
	}
	if r := params["replication"]; r != "" && r != "false" && r != "off" && r != "0" {
		c.sendError(&pgerr.Error{Code: pgerr.FeatureNotSupported, Severity: "FATAL", Message: "replication connections are not supported"})
		c.flush()
		return false, nil
	}
	db := params["database"]
	if db == "" {
		db = user
	}

	if auth := c.srv.cfg.Authenticate; auth != nil {
		c.begin('R')
		c.int32(3) // AuthenticationCleartextPassword
		c.end()
		if err := c.flush(); err != nil {
			return false, err
		}
		typ, body, err := c.readMessage()
		if err != nil {
			return false, err
		}
		if typ != 'p' {
			c.sendError(&pgerr.Error{Code: pgerr.ProtocolViolation, Severity: "FATAL",
				Message: fmt.Sprintf("expected password response, got message type %q", typ)})
			c.flush()
			return false, nil
		}
		pw, _, _ := strings.Cut(string(body), "\x00")
		if err := auth(ctx, user, pw, db); err != nil {
			pe := toPgError(err)
			if pgerr.CodeOf(err) == pgerr.InternalError {
				pe = &pgerr.Error{Code: pgerr.InvalidPassword, Message: fmt.Sprintf("password authentication failed for user %q", user)}
			}
			pe.Severity = "FATAL"
			c.sendError(pe)
			c.flush()
			return false, nil
		}
	}
	c.begin('R')
	c.int32(0) // AuthenticationOk
	c.end()

	c.pid = c.srv.nextPID.Add(1)
	var sec [4]byte
	rand.Read(sec[:])
	c.secret = binary.BigEndian.Uint32(sec[:])

	sess, err := c.srv.exec.NewSession(ctx, SessionArgs{
		User: user, Database: db, Params: params, RemoteAddr: c.nc.RemoteAddr(), ProcessID: c.pid,
	})
	if err != nil {
		pe := toPgError(err)
		pe.Severity = "FATAL"
		c.sendError(pe)
		c.flush()
		return false, nil
	}
	c.sess = sess

	ps := map[string]string{
		"server_version":                c.srv.cfg.ServerVersion,
		"server_encoding":               "UTF8",
		"client_encoding":               "UTF8",
		"DateStyle":                     "ISO, MDY",
		"IntervalStyle":                 "postgres",
		"TimeZone":                      "UTC",
		"integer_datetimes":             "on",
		"standard_conforming_strings":   "on",
		"is_superuser":                  "on",
		"session_authorization":         user,
		"application_name":              params["application_name"],
		"default_transaction_read_only": "off",
		"in_hot_standby":                "off",
	}
	for k, v := range c.srv.cfg.Params {
		ps[k] = v
	}
	keys := make([]string, 0, len(ps))
	for k := range ps {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		c.sendParamStatus(k, ps[k])
	}
	c.begin('K')
	c.int32(int32(c.pid))
	c.int32(int32(c.secret))
	c.end()
	c.sendReady()
	return true, c.flush()
}

func parseStartupParams(body []byte) (map[string]string, []string) {
	params := map[string]string{}
	var unrecognized []string
	parts := strings.Split(string(body), "\x00")
	for i := 0; i+1 < len(parts); i += 2 {
		if parts[i] == "" {
			break
		}
		if strings.HasPrefix(parts[i], "_pq_.") {
			unrecognized = append(unrecognized, parts[i])
			continue
		}
		params[parts[i]] = parts[i+1]
	}
	return params, unrecognized
}

// serve is the main message loop.
func (c *conn) serve(ctx context.Context) error {
	for {
		typ, body, err := c.readMessage()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var pe *pgerr.Error
			if errors.As(err, &pe) { // oversized message etc.
				pe.Severity = "FATAL"
				c.sendError(pe)
				c.flush()
			}
			return err
		}
		if typ == 'X' {
			return nil
		}
		if c.ignoreTillSync && typ != 'S' {
			continue
		}
		qctx, done := c.queryCtx(ctx)
		err = c.handleMessage(qctx, typ, body)
		done()
		if err != nil {
			return err
		}
	}
}

// errProtocol marks malformed messages.
func errProtocol(format string, args ...any) *pgerr.Error {
	return pgerr.New(pgerr.ProtocolViolation, format, args...)
}

func (c *conn) handleMessage(ctx context.Context, typ byte, body []byte) error {
	r := &reader{b: body}
	var err error
	switch typ {
	case 'Q':
		sql := r.cstring()
		if r.err != nil {
			return c.fatal(errProtocol("invalid Query message"))
		}
		c.ignoreTillSync = false
		return c.simpleQuery(ctx, sql)
	case 'P':
		err = c.handleParse(ctx, r)
	case 'B':
		err = c.handleBind(r)
	case 'D':
		err = c.handleDescribe(r)
	case 'E':
		err = c.handleExecute(ctx, r)
	case 'C':
		err = c.handleClose(r)
	case 'H':
		return c.flush()
	case 'S':
		return c.handleSync(ctx)
	case 'F':
		err = pgerr.New(pgerr.FeatureNotSupported, "function call protocol is not supported")
	case 'd', 'c', 'f':
		err = pgerr.New(pgerr.ProtocolViolation, "unexpected COPY message")
	default:
		return c.fatal(errProtocol("invalid frontend message type %d", typ))
	}
	if err != nil {
		// Extended-protocol error: report and skip until Sync.
		c.sendError(toPgError(err))
		c.ignoreTillSync = true
	}
	return c.flushErr()
}

// flushErr flushes only if the buffer grew large; normal flushing happens at
// Sync/Flush/ReadyForQuery.
func (c *conn) flushErr() error {
	if len(c.wbuf) >= 32<<10 {
		return c.flush()
	}
	return nil
}

func (c *conn) fatal(e *pgerr.Error) error {
	e.Severity = "FATAL"
	c.sendError(e)
	c.flush()
	return e
}

func (c *conn) reportParams() {
	if pr, ok := c.sess.(ParamReporter); ok {
		ch := pr.TakeParamChanges()
		keys := make([]string, 0, len(ch))
		for k := range ch {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			c.sendParamStatus(k, ch[k])
		}
	}
}

// --- simple protocol

func (c *conn) simpleQuery(ctx context.Context, sql string) error {
	// A simple Query destroys the unnamed statement and portal.
	if p, ok := c.portals[""]; ok {
		c.closePortal(p)
	}
	if ps, ok := c.stmts[""]; ok {
		c.closeStmt(ps)
	}
	if strings.TrimSpace(sql) == "" {
		c.begin('I') // EmptyQueryResponse
		c.end()
		c.sendReady()
		return c.flush()
	}
	results, err := c.sess.Query(ctx, sql)
	if err != nil {
		c.sendError(toPgError(err))
		c.sendReady()
		return c.flush()
	}
	n := 0
	for {
		res, err := results.NextResult(ctx)
		if err == io.EOF {
			if n == 0 {
				c.begin('I')
				c.end()
			}
			break
		}
		if err != nil {
			c.sendError(toPgError(err))
			break
		}
		n++
		cols := res.Columns()
		if cols != nil {
			c.sendRowDescription(cols, nil)
		}
		_, err = c.streamRows(ctx, res, cols, nil, 0)
		if err == nil {
			c.sendCommandComplete(res)
		}
		res.Close()
		c.reportParams()
		if err != nil {
			if isIOError(err) {
				results.Close()
				return err
			}
			c.sendError(toPgError(err))
			break
		}
		if err := c.flushErr(); err != nil {
			results.Close()
			return err
		}
	}
	if err := results.Close(); err != nil {
		c.sendError(toPgError(err))
	}
	c.sendReady()
	return c.flush()
}

// ioError wraps network write errors so they are not reported to the client.
type ioError struct{ error }

func (e ioError) Unwrap() error { return e.error }

func isIOError(err error) bool {
	var ie ioError
	return errors.As(err, &ie)
}

// streamRows sends DataRows from res. maxRows > 0 limits the number of rows;
// suspended reports whether the limit was hit.
func (c *conn) streamRows(ctx context.Context, res Result, cols []Column, formats []int16, maxRows int) (suspended bool, err error) {
	sent := 0
	for {
		if maxRows > 0 && sent >= maxRows {
			return true, nil
		}
		row, err := res.Next(ctx)
		if err == io.EOF {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if len(row) != len(cols) {
			return false, pgerr.New(pgerr.InternalError, "pgwire: row has %d values, expected %d columns", len(row), len(cols))
		}
		mark := len(c.wbuf)
		c.begin('D')
		c.int16(int16(len(row)))
		for i, v := range row {
			c.wbuf, err = appendValue(c.wbuf, v, cols[i].TypeOID, formatFor(formats, i))
			if err != nil {
				c.wbuf = c.wbuf[:mark]
				return false, err
			}
		}
		c.end()
		sent++
		if len(c.wbuf) >= 32<<10 {
			if err := c.flush(); err != nil {
				return false, ioError{err}
			}
		}
	}
}

func formatFor(formats []int16, i int) int16 {
	switch len(formats) {
	case 0:
		return FormatText
	case 1:
		return formats[0]
	default:
		return formats[i]
	}
}

func (c *conn) sendCommandComplete(res Result) {
	tag := res.CommandTag()
	if tag == "" && res.Columns() == nil {
		c.begin('I') // EmptyQueryResponse
		c.end()
		return
	}
	c.begin('C')
	c.cstring(tag)
	c.end()
}

// --- extended protocol

func (c *conn) handleParse(ctx context.Context, r *reader) error {
	name := r.cstring()
	sql := r.cstring()
	n := int(r.int16())
	oids := make([]uint32, 0, max(n, 0))
	for i := 0; i < n; i++ {
		oids = append(oids, uint32(r.int32()))
	}
	if r.err != nil || n < 0 {
		return errProtocol("invalid Parse message")
	}
	if name != "" {
		if _, ok := c.stmts[name]; ok {
			return pgerr.New(pgerr.DuplicatePreparedStatement, "prepared statement %q already exists", name)
		}
	} else if old, ok := c.stmts[""]; ok {
		c.closeStmt(old)
	}
	ps := &prepStmt{name: name, portals: map[*portal]struct{}{}, paramOIDs: oids}
	if strings.TrimSpace(sql) != "" {
		st, err := c.sess.Prepare(ctx, sql, oids)
		if err != nil {
			return err
		}
		ps.stmt = st
		ps.cols = st.Columns()
		got := st.ParamOIDs()
		final := make([]uint32, max(len(got), len(oids)))
		copy(final, oids)
		for i, o := range got {
			if o != 0 || i >= len(oids) {
				final[i] = o
			}
		}
		ps.paramOIDs = final
	}
	c.stmts[name] = ps
	c.begin('1') // ParseComplete
	c.end()
	return nil
}

func (c *conn) handleBind(r *reader) error {
	portalName := r.cstring()
	stmtName := r.cstring()
	nf := int(r.int16())
	pformats := make([]int16, 0, max(nf, 0))
	for i := 0; i < nf; i++ {
		pformats = append(pformats, r.int16())
	}
	np := int(r.int16())
	raw := make([][]byte, 0, max(np, 0))
	for i := 0; i < np; i++ {
		raw = append(raw, r.bytes())
	}
	nr := int(r.int16())
	rformats := make([]int16, 0, max(nr, 0))
	for i := 0; i < nr; i++ {
		rformats = append(rformats, r.int16())
	}
	if r.err != nil || nf < 0 || np < 0 || nr < 0 {
		return errProtocol("invalid Bind message")
	}
	ps, ok := c.stmts[stmtName]
	if !ok {
		return pgerr.New(pgerr.InvalidSQLStatementName, "prepared statement %q does not exist", stmtName)
	}
	if np != len(ps.paramOIDs) {
		return errProtocol("bind message supplies %d parameters, but prepared statement %q requires %d", np, stmtName, len(ps.paramOIDs))
	}
	if nf > 1 && nf != np {
		return errProtocol("bind message has %d parameter formats but %d parameters", nf, np)
	}
	for _, f := range append(append([]int16(nil), pformats...), rformats...) {
		if f != FormatText && f != FormatBinary {
			return errProtocol("unsupported format code: %d", f)
		}
	}
	if nr > 1 && nr != len(ps.cols) {
		return errProtocol("bind message has %d result formats but query has %d columns", nr, len(ps.cols))
	}
	args := make([]any, np)
	for i, data := range raw {
		oid := ps.paramOIDs[i]
		v, err := decodeParam(data, oid, formatFor(pformats, i))
		if err != nil {
			if pe, ok := err.(*pgerr.Error); ok && pe.Detail == "" {
				pe.Detail = fmt.Sprintf("parameter $%d", i+1)
			}
			return err
		}
		args[i] = v
	}
	if portalName != "" {
		if _, ok := c.portals[portalName]; ok {
			return pgerr.New(pgerr.DuplicateCursor, "portal %q already exists", portalName)
		}
	} else if old, ok := c.portals[""]; ok {
		c.closePortal(old)
	}
	p := &portal{name: portalName, ps: ps, args: args, formats: rformats}
	c.portals[portalName] = p
	ps.portals[p] = struct{}{}
	c.begin('2') // BindComplete
	c.end()
	return nil
}

func (c *conn) handleDescribe(r *reader) error {
	kind := r.byte()
	name := r.cstring()
	if r.err != nil {
		return errProtocol("invalid Describe message")
	}
	switch kind {
	case 'S':
		ps, ok := c.stmts[name]
		if !ok {
			return pgerr.New(pgerr.InvalidSQLStatementName, "prepared statement %q does not exist", name)
		}
		c.begin('t') // ParameterDescription
		c.int16(int16(len(ps.paramOIDs)))
		for _, o := range ps.paramOIDs {
			if o == 0 {
				o = OIDText // unknown parameter types are treated as text
			}
			c.int32(int32(o))
		}
		c.end()
		if ps.cols != nil {
			c.sendRowDescription(ps.cols, nil)
		} else {
			c.begin('n') // NoData
			c.end()
		}
	case 'P':
		p, ok := c.portals[name]
		if !ok {
			return pgerr.New(pgerr.InvalidCursorName, "portal %q does not exist", name)
		}
		if p.ps.cols != nil {
			c.sendRowDescription(p.ps.cols, p.formats)
		} else {
			c.begin('n')
			c.end()
		}
	default:
		return errProtocol("invalid Describe kind %q", kind)
	}
	return nil
}

func (c *conn) handleExecute(ctx context.Context, r *reader) error {
	name := r.cstring()
	maxRows := int(r.int32())
	if r.err != nil {
		return errProtocol("invalid Execute message")
	}
	p, ok := c.portals[name]
	if !ok {
		return pgerr.New(pgerr.InvalidCursorName, "portal %q does not exist", name)
	}
	if p.ps.stmt == nil {
		c.begin('I') // EmptyQueryResponse
		c.end()
		return nil
	}
	if p.done {
		c.begin('C')
		c.cstring(p.tag)
		c.end()
		return nil
	}
	if p.res == nil {
		res, err := p.ps.stmt.Execute(ctx, p.args)
		if err != nil {
			p.done = true
			return err
		}
		p.res = res
	}
	cols := p.res.Columns()
	if len(p.formats) > 1 && len(p.formats) != len(cols) {
		return errProtocol("bind message has %d result formats but query has %d columns", len(p.formats), len(cols))
	}
	suspended, err := c.streamRows(ctx, p.res, cols, p.formats, maxRows)
	if err != nil {
		if isIOError(err) {
			return err
		}
		c.finishPortal(p)
		c.reportParams()
		return err
	}
	if suspended {
		c.begin('s') // PortalSuspended
		c.end()
		return nil
	}
	c.sendCommandComplete(p.res)
	c.finishPortal(p)
	c.reportParams()
	return nil
}

func (c *conn) finishPortal(p *portal) {
	if p.res != nil {
		p.tag = p.res.CommandTag()
		p.res.Close()
		p.res = nil
	}
	p.done = true
}

func (c *conn) handleClose(r *reader) error {
	kind := r.byte()
	name := r.cstring()
	if r.err != nil {
		return errProtocol("invalid Close message")
	}
	switch kind {
	case 'S':
		if ps, ok := c.stmts[name]; ok {
			c.closeStmt(ps)
		}
	case 'P':
		if p, ok := c.portals[name]; ok {
			c.closePortal(p)
		}
	default:
		return errProtocol("invalid Close kind %q", kind)
	}
	c.begin('3') // CloseComplete
	c.end()
	return nil
}

func (c *conn) closePortal(p *portal) {
	if p.res != nil {
		p.res.Close()
		p.res = nil
	}
	delete(c.portals, p.name)
	delete(p.ps.portals, p)
}

func (c *conn) closeStmt(ps *prepStmt) {
	for p := range ps.portals {
		c.closePortal(p)
	}
	if ps.stmt != nil {
		ps.stmt.Close()
	}
	delete(c.stmts, ps.name)
}

func (c *conn) handleSync(ctx context.Context) error {
	c.ignoreTillSync = false
	if s, ok := c.sess.(Syncer); ok {
		if err := s.Sync(ctx); err != nil {
			c.sendError(toPgError(err))
		}
		c.reportParams()
	}
	if c.sess.TxnStatus() == TxnIdle {
		// Portals do not survive the end of a transaction.
		for _, p := range c.portals {
			c.closePortal(p)
		}
	}
	c.sendReady()
	return c.flush()
}

// ---------------------------------------------------------------------------
// Outgoing messages

func (c *conn) sendReady() {
	st := TxnIdle
	if c.sess != nil {
		st = c.sess.TxnStatus()
	}
	c.begin('Z')
	c.wbuf = append(c.wbuf, byte(st))
	c.end()
}

func (c *conn) sendParamStatus(k, v string) {
	c.begin('S')
	c.cstring(k)
	c.cstring(v)
	c.end()
}

func (c *conn) sendRowDescription(cols []Column, formats []int16) {
	c.begin('T')
	c.int16(int16(len(cols)))
	for i, col := range cols {
		c.cstring(col.Name)
		c.int32(int32(col.TableOID))
		c.int16(col.ColumnAttr)
		c.int32(int32(col.TypeOID))
		size := col.TypeSize
		if size == 0 {
			size = typeSize(col.TypeOID)
		}
		c.int16(size)
		mod := col.TypeModifier
		if mod == 0 {
			mod = -1
		}
		c.int32(mod)
		f := FormatText
		if len(formats) == 1 || len(formats) == len(cols) {
			f = formatFor(formats, i)
		}
		c.int16(f)
	}
	c.end()
}

// toPgError converts any error into a *pgerr.Error (see package pgerr).
func toPgError(err error) *pgerr.Error {
	var pe *pgerr.Error
	if errors.As(err, &pe) {
		cp := *pe
		return &cp
	}
	out := &pgerr.Error{Code: pgerr.InternalError, Message: err.Error()}
	var s interface{ SQLState() string }
	if errors.As(err, &s) {
		out.Code = s.SQLState()
	}
	var pos interface{ Position() int }
	if errors.As(err, &pos) {
		out.Position = pos.Position()
	}
	if errors.Is(err, context.Canceled) {
		out.Code = pgerr.QueryCanceled
		out.Message = "canceling statement due to user request"
	}
	return out
}

func (c *conn) sendError(e *pgerr.Error) {
	sev := e.Severity
	if sev == "" {
		sev = "ERROR"
	}
	code := e.Code
	if len(code) != 5 {
		code = pgerr.InternalError
	}
	c.begin('E')
	field := func(t byte, v string) {
		if v != "" {
			c.wbuf = append(c.wbuf, t)
			c.cstring(v)
		}
	}
	field('S', sev)
	field('V', sev)
	field('C', code)
	field('M', e.Message)
	field('D', e.Detail)
	field('H', e.Hint)
	if e.Position > 0 {
		field('P', strconv.Itoa(e.Position))
	}
	field('t', e.Table)
	field('c', e.Column)
	field('n', e.Constraint)
	c.wbuf = append(c.wbuf, 0)
	c.end()
}

// ---------------------------------------------------------------------------
// Low-level framing

func (c *conn) readMessage() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.rd, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:]))
	if n < 4 {
		return 0, nil, errProtocol("invalid message length %d", n)
	}
	if n-4 > c.srv.cfg.MaxMessageSize {
		return 0, nil, pgerr.New(pgerr.ProgramLimitExceeded, "message of %d bytes exceeds the limit of %d", n-4, c.srv.cfg.MaxMessageSize)
	}
	body := make([]byte, n-4)
	if _, err := io.ReadFull(c.rd, body); err != nil {
		return 0, nil, err
	}
	return hdr[0], body, nil
}

// begin starts a message: type byte + length placeholder. end fills in the
// length. Messages never nest.
func (c *conn) begin(t byte) {
	c.msgStart = len(c.wbuf)
	c.wbuf = append(c.wbuf, t, 0, 0, 0, 0)
}

func (c *conn) end() {
	binary.BigEndian.PutUint32(c.wbuf[c.msgStart+1:], uint32(len(c.wbuf)-c.msgStart-1))
}

func (c *conn) int16(v int16) { c.wbuf = binary.BigEndian.AppendUint16(c.wbuf, uint16(v)) }
func (c *conn) int32(v int32) { c.wbuf = binary.BigEndian.AppendUint32(c.wbuf, uint32(v)) }
func (c *conn) cstring(s string) {
	c.wbuf = append(c.wbuf, s...)
	c.wbuf = append(c.wbuf, 0)
}

func (c *conn) flush() error {
	if len(c.wbuf) == 0 {
		return nil
	}
	_, err := c.nc.Write(c.wbuf)
	c.wbuf = c.wbuf[:0]
	return err
}

// reader decodes message bodies; the first error sticks.
type reader struct {
	b   []byte
	err error
}

var errShort = errors.New("message too short")

func (r *reader) byte() byte {
	if len(r.b) < 1 {
		r.err = errShort
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *reader) int16() int16 {
	if len(r.b) < 2 {
		r.err = errShort
		return 0
	}
	v := int16(binary.BigEndian.Uint16(r.b))
	r.b = r.b[2:]
	return v
}

func (r *reader) int32() int32 {
	if len(r.b) < 4 {
		r.err = errShort
		return 0
	}
	v := int32(binary.BigEndian.Uint32(r.b))
	r.b = r.b[4:]
	return v
}

func (r *reader) cstring() string {
	i := 0
	for i < len(r.b) && r.b[i] != 0 {
		i++
	}
	if i == len(r.b) {
		r.err = errShort
		return ""
	}
	s := string(r.b[:i])
	r.b = r.b[i+1:]
	return s
}

// bytes reads an int32 length-prefixed value; -1 means NULL (returns nil).
func (r *reader) bytes() []byte {
	n := r.int32()
	if r.err != nil {
		return nil
	}
	if n == -1 {
		return nil
	}
	if n < 0 || int(n) > len(r.b) {
		r.err = errShort
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}
