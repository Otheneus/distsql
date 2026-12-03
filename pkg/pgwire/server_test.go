package pgwire_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/Otheneus/distsql/pkg/pgwire"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
)

func startServer(t *testing.T, cfg pgwire.Config) (string, *fakeExecutor) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	exec := &fakeExecutor{}
	if cfg.Logf == nil {
		cfg.Logf = t.Logf
	}
	srv := pgwire.NewServer(exec, cfg)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Close()
		if err := <-done; !errors.Is(err, pgwire.ErrServerClosed) {
			t.Errorf("Serve returned %v", err)
		}
	})
	return ln.Addr().String(), exec
}

func connect(t *testing.T, addr, extra string) *pgx.Conn {
	t.Helper()
	host, port, _ := net.SplitHostPort(addr)
	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://alice@%s:%s/db?sslmode=disable&%s", host, port, extra))
	if err != nil {
		t.Fatal(err)
	}
	// Make context cancellation send a CancelRequest (instead of closing
	// the socket) so the cancel path is exercised.
	cfg.BuildContextWatcherHandler = func(pc *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.CancelRequestContextWatcherHandler{Conn: pc, CancelRequestDelay: 0, DeadlineDelay: 10 * time.Second}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

func pgErrCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func TestStartup(t *testing.T) {
	addr, exec := startServer(t, pgwire.Config{})
	for _, mode := range []string{"disable", "prefer", "allow"} {
		conn := connect(t, addr, "sslmode="+mode+"&application_name=tester")
		pc := conn.PgConn()
		for k, want := range map[string]string{
			"server_version": "16.0", "client_encoding": "UTF8", "DateStyle": "ISO, MDY",
			"integer_datetimes": "on", "standard_conforming_strings": "on", "application_name": "tester",
		} {
			if got := pc.ParameterStatus(k); got != want {
				t.Errorf("sslmode=%s: ParameterStatus(%s) = %q, want %q", mode, k, got, want)
			}
		}
		if pc.PID() == 0 || pc.TxStatus() != 'I' {
			t.Errorf("pid %d status %c", pc.PID(), pc.TxStatus())
		}
	}
	exec.mu.Lock()
	s := exec.sessions[0]
	exec.mu.Unlock()
	if s.args.User != "alice" || s.args.Database != "db" || s.args.Params["application_name"] != "tester" {
		t.Errorf("session args %+v", s.args)
	}

	// Unknown database -> FATAL from NewSession.
	host, port, _ := net.SplitHostPort(addr)
	_, err := pgx.Connect(context.Background(), fmt.Sprintf("postgres://alice@%s:%s/nodb?sslmode=disable", host, port))
	if pgErrCode(err) != pgerr.InvalidCatalogName {
		t.Errorf("nodb: %v", err)
	}
}

func TestPasswordAuth(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{Authenticate: func(_ context.Context, user, pw, db string) error {
		if user == "alice" && pw == "secret" {
			return nil
		}
		return errors.New("bad password")
	}})
	host, port, _ := net.SplitHostPort(addr)
	conn, err := pgx.Connect(context.Background(), fmt.Sprintf("postgres://alice:secret@%s:%s/db?sslmode=disable", host, port))
	if err != nil {
		t.Fatal(err)
	}
	conn.Close(context.Background())
	_, err = pgx.Connect(context.Background(), fmt.Sprintf("postgres://alice:wrong@%s:%s/db?sslmode=disable", host, port))
	if pgErrCode(err) != pgerr.InvalidPassword {
		t.Errorf("wrong password: %v", err)
	}
}

func TestSimpleProtocol(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{})
	conn := connect(t, addr, "")
	ctx := context.Background()

	results, err := conn.PgConn().Exec(ctx, "SELECT 1 AS one, 'x' || 'y'; SELECT version(); INSERT INTO t VALUES (1), (2), (3)").ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results", len(results))
	}
	r0 := results[0]
	if r0.FieldDescriptions[0].Name != "one" || r0.FieldDescriptions[0].DataTypeOID != pgwire.OIDInt8 ||
		string(r0.Rows[0][0]) != "1" || string(r0.Rows[0][1]) != "xy" || r0.CommandTag.String() != "SELECT 1" {
		t.Errorf("result 0: %+v rows %q tag %s", r0.FieldDescriptions, r0.Rows, r0.CommandTag)
	}
	if !strings.HasPrefix(string(results[1].Rows[0][0]), "PostgreSQL 16.0") {
		t.Errorf("version: %q", results[1].Rows[0][0])
	}
	if tag := results[2].CommandTag; tag.String() != "INSERT 0 3" || !tag.Insert() || tag.RowsAffected() != 3 {
		t.Errorf("insert tag %q", tag)
	}

	// Error in the middle of a multi-statement query: later statements skipped.
	results, err = conn.PgConn().Exec(ctx, "SELECT 1; SELECT fail('23505'); SELECT 3").ReadAll()
	if pgErrCode(err) != pgerr.UniqueViolation {
		t.Fatalf("want 23505, got %v", err)
	}
	var pe *pgconn.PgError
	errors.As(err, &pe)
	if pe.Detail != "from fail()" || pe.Severity != "ERROR" {
		t.Errorf("error fields %+v", pe)
	}

	// Syntax error carries position.
	_, err = conn.PgConn().Exec(ctx, "SELECT 1 +").ReadAll()
	if !errors.As(err, &pe) || pe.Code != pgerr.SyntaxError || pe.Position != 11 {
		t.Errorf("syntax error: %#v", err)
	}

	// Empty query.
	results, err = conn.PgConn().Exec(ctx, " ; -- nothing").ReadAll()
	if err != nil || len(results) != 0 {
		t.Errorf("empty: %v %v", results, err)
	}

	// pgx simple-protocol mode with client-side interpolation.
	var n int64
	var s string
	if err := conn.QueryRow(ctx, "SELECT $1::int8 * 2, $2::text", pgx.QueryExecModeSimpleProtocol, 21, "it's").Scan(&n, &s); err != nil {
		t.Fatal(err)
	}
	if n != 42 || s != "it's" {
		t.Errorf("got %d %q", n, s)
	}

	// SET reported via ParameterStatus.
	if _, err := conn.Exec(ctx, "SET application_name = 'renamed'"); err != nil {
		t.Fatal(err)
	}
	if got := conn.PgConn().ParameterStatus("application_name"); got != "renamed" {
		t.Errorf("application_name %q", got)
	}
	if err := conn.QueryRow(ctx, "SHOW application_name").Scan(&s); err != nil || s != "renamed" {
		t.Errorf("show: %q %v", s, err)
	}
	if _, err := conn.Exec(ctx, "SET extra_float_digits = 3"); err != nil {
		t.Error(err)
	}
}

func TestExtendedProtocol(t *testing.T) {
	addr, exec := startServer(t, pgwire.Config{})
	conn := connect(t, addr, "")
	ctx := context.Background()

	// Typed parameters, binary results for int8/float8/bool/text.
	var (
		i  int64
		s  string
		f  float64
		b  bool
		i4 int32
		i2 int16
		nl *string
	)
	err := conn.QueryRow(ctx, "SELECT $1::int8 + 1, $2::text, $3::float8, $4::bool, $5::int4, $6::int2, NULL",
		int64(41), "héllo", 1.25, true, int32(-7), int16(3)).Scan(&i, &s, &f, &b, &i4, &i2, &nl)
	if err != nil {
		t.Fatal(err)
	}
	if i != 42 || s != "héllo" || f != 1.25 || !b || i4 != -7 || i2 != 3 || nl != nil {
		t.Errorf("got %d %q %v %v %d %d %v", i, s, f, b, i4, i2, nl)
	}

	// Numeric, timestamps, dates through binary format.
	var num pgtypeNumericString
	var ts, d time.Time
	tsIn := time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC)
	err = conn.QueryRow(ctx, "SELECT CAST($1::text AS numeric), $2::timestamptz, $3::date",
		"-12345.6789", tsIn, time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC)).Scan(&num, &ts, &d)
	if err != nil {
		t.Fatal(err)
	}
	if string(num) != "-12345.6789" || !ts.Equal(tsIn) || d.Format("2006-01-02") != "1999-12-31" {
		t.Errorf("got %s %v %v", num, ts, d)
	}

	// Unknown parameter type falls back to text.
	if err := conn.QueryRow(ctx, "SELECT $1", "untyped").Scan(&s); err != nil || s != "untyped" {
		t.Errorf("untyped: %q %v", s, err)
	}

	// Named prepared statement, reused.
	sd, err := conn.Prepare(ctx, "dbl", "SELECT $1::int4 * 2 AS doubled")
	if err != nil {
		t.Fatal(err)
	}
	if len(sd.ParamOIDs) != 1 || sd.ParamOIDs[0] != pgwire.OIDInt4 || sd.Fields[0].Name != "doubled" {
		t.Errorf("describe: %+v %+v", sd.ParamOIDs, sd.Fields)
	}
	for k := int32(0); k < 5; k++ {
		var out int32
		if err := conn.QueryRow(ctx, "dbl", k).Scan(&out); err != nil || out != 2*k {
			t.Errorf("dbl(%d) = %d, %v", k, out, err)
		}
	}
	if err := conn.Deallocate(ctx, "dbl"); err != nil {
		t.Error(err)
	}

	// Many rows.
	rows, err := conn.Query(ctx, "SELECT generate_series($1::int8, $2::int8)", 1, 5000)
	if err != nil {
		t.Fatal(err)
	}
	var sum, cnt int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		sum += v
		cnt++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if cnt != 5000 || sum != 5000*5001/2 || rows.CommandTag().String() != "SELECT 5000" {
		t.Errorf("series: cnt %d sum %d tag %s", cnt, sum, rows.CommandTag())
	}

	// Exec with params (INSERT) returns the tag.
	tag, err := conn.Exec(ctx, "INSERT INTO t VALUES ($1::int8), ($2::int8)", 1, 2)
	if err != nil || tag.String() != "INSERT 0 2" {
		t.Errorf("insert: %v %v", tag, err)
	}

	// Errors: execution error, parse error, then the connection still works.
	err = conn.QueryRow(ctx, "SELECT fail($1::text)", "40001").Scan(&i)
	if pgErrCode(err) != pgerr.SerializationFailure {
		t.Errorf("want 40001, got %v", err)
	}
	err = conn.QueryRow(ctx, "SELECT * FROM missing").Scan(&i)
	if pgErrCode(err) != pgerr.UndefinedTable {
		t.Errorf("want 42P01, got %v", err)
	}
	err = conn.QueryRow(ctx, "SELEC $1", 1).Scan(&i)
	if pgErrCode(err) != pgerr.SyntaxError {
		t.Errorf("want 42601, got %v", err)
	}
	err = conn.QueryRow(ctx, "SELECT $1::int8 / 0", 1).Scan(&i)
	if pgErrCode(err) != pgerr.DivisionByZero {
		t.Errorf("want 22012, got %v", err)
	}
	if err := conn.QueryRow(ctx, "SELECT 7").Scan(&i); err != nil || i != 7 {
		t.Errorf("after errors: %d %v", i, err)
	}

	// Every extended round trip ended with Sync, which the session saw.
	exec.mu.Lock()
	syncs := exec.sessions[0].syncs
	exec.mu.Unlock()
	if syncs < 10 {
		t.Errorf("syncs = %d", syncs)
	}
}

// pgtypeNumericString scans a numeric value as its text form.
type pgtypeNumericString string

func (n *pgtypeNumericString) Scan(src any) error {
	switch v := src.(type) {
	case string:
		*n = pgtypeNumericString(v)
	case []byte:
		*n = pgtypeNumericString(v)
	default:
		return fmt.Errorf("unexpected %T", src)
	}
	return nil
}

func TestTransactions(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{})
	conn := connect(t, addr, "")
	ctx := context.Background()
	pc := conn.PgConn()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		t.Fatal(err)
	}
	if pc.TxStatus() != 'T' {
		t.Errorf("status after BEGIN %c", pc.TxStatus())
	}
	var x int64
	if err := tx.QueryRow(ctx, "SELECT $1::int8", 5).Scan(&x); err != nil || x != 5 {
		t.Fatal(x, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if pc.TxStatus() != 'I' {
		t.Errorf("status after COMMIT %c", pc.TxStatus())
	}

	// Failed transaction: status E, further statements rejected with 25P02.
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SELECT fail('23505')"); pgErrCode(err) != pgerr.UniqueViolation {
		t.Fatalf("got %v", err)
	}
	if pc.TxStatus() != 'E' {
		t.Errorf("status after error %c", pc.TxStatus())
	}
	if _, err := tx.Exec(ctx, "SELECT 1"); pgErrCode(err) != pgerr.InFailedSQLTransaction {
		t.Errorf("want 25P02, got %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if pc.TxStatus() != 'I' {
		t.Errorf("status after ROLLBACK %c", pc.TxStatus())
	}

	// Simple-protocol transaction block.
	if _, err := pc.Exec(ctx, "BEGIN; SELECT 1").ReadAll(); err != nil {
		t.Fatal(err)
	}
	if pc.TxStatus() != 'T' {
		t.Errorf("status %c", pc.TxStatus())
	}
	if _, err := pc.Exec(ctx, "COMMIT").ReadAll(); err != nil || pc.TxStatus() != 'I' {
		t.Errorf("commit: %v %c", err, pc.TxStatus())
	}
}

func TestCancel(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{})
	conn := connect(t, addr, "")
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := conn.Exec(ctx, "SELECT pg_sleep($1::float8)", 30.0)
	if err == nil {
		t.Fatal("expected cancellation")
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("cancel took %v", time.Since(start))
	}
	if code := pgErrCode(err); code != pgerr.QueryCanceled {
		t.Logf("cancel error: %v", err) // pgx may surface the ctx error instead
	}
	// Connection is still usable.
	var x int64
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&x); err != nil || x != 1 {
		t.Errorf("after cancel: %v", err)
	}
}

func TestConcurrentConnections(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		conn := connect(t, addr, "")
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				var v int64
				if err := conn.QueryRow(context.Background(), "SELECT $1::int8 + $2::int8", int64(g), int64(k)).Scan(&v); err != nil || v != int64(g+k) {
					t.Errorf("g%d k%d: %d %v", g, k, v, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// --- raw protocol tests (pgproto3) ---

type rawConn struct {
	t  *testing.T
	nc net.Conn
	fe *pgproto3.Frontend
}

func rawConnect(t *testing.T, addr string) *rawConn {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	nc.SetDeadline(time.Now().Add(10 * time.Second))
	t.Cleanup(func() { nc.Close() })
	rc := &rawConn{t: t, nc: nc, fe: pgproto3.NewFrontend(nc, nc)}
	// GSSENC and SSL requests are both refused with 'N'.
	for _, code := range []uint32{80877104, 80877103} {
		var pkt [8]byte
		binary.BigEndian.PutUint32(pkt[:], 8)
		binary.BigEndian.PutUint32(pkt[4:], code)
		nc.Write(pkt[:])
		var resp [1]byte
		if _, err := io.ReadFull(nc, resp[:]); err != nil || resp[0] != 'N' {
			t.Fatalf("encryption request %d: %q %v", code, resp, err)
		}
	}
	rc.send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters: map[string]string{"user": "raw", "database": "db"}})
	rc.expectUntilReady()
	return rc
}

func (rc *rawConn) send(msgs ...pgproto3.FrontendMessage) {
	for _, m := range msgs {
		rc.fe.Send(m)
	}
	if err := rc.fe.Flush(); err != nil {
		rc.t.Fatal(err)
	}
}

// expectUntilReady reads messages up to ReadyForQuery and returns a compact
// description of each.
func (rc *rawConn) expectUntilReady() []string {
	rc.t.Helper()
	var out []string
	for {
		m, err := rc.fe.Receive()
		if err != nil {
			rc.t.Fatalf("receive: %v (so far %v)", err, out)
		}
		switch v := m.(type) {
		case *pgproto3.ReadyForQuery:
			return append(out, "Z"+string(v.TxStatus))
		case *pgproto3.DataRow:
			vals := make([]string, len(v.Values))
			for i, b := range v.Values {
				vals[i] = string(b)
			}
			out = append(out, "D"+strings.Join(vals, ","))
		case *pgproto3.CommandComplete:
			out = append(out, "C"+string(v.CommandTag))
		case *pgproto3.ErrorResponse:
			out = append(out, "E"+v.Code)
		case *pgproto3.ParseComplete:
			out = append(out, "1")
		case *pgproto3.BindComplete:
			out = append(out, "2")
		case *pgproto3.CloseComplete:
			out = append(out, "3")
		case *pgproto3.PortalSuspended:
			out = append(out, "s")
		case *pgproto3.EmptyQueryResponse:
			out = append(out, "I")
		case *pgproto3.NoData:
			out = append(out, "n")
		case *pgproto3.RowDescription:
			out = append(out, fmt.Sprintf("T%d", len(v.Fields)))
		case *pgproto3.ParameterDescription:
			out = append(out, fmt.Sprintf("t%v", v.ParameterOIDs))
		case *pgproto3.AuthenticationOk, *pgproto3.ParameterStatus, *pgproto3.BackendKeyData:
		default:
			out = append(out, fmt.Sprintf("%T", m))
		}
	}
}

func (rc *rawConn) roundTrip(want string, msgs ...pgproto3.FrontendMessage) {
	rc.t.Helper()
	rc.send(msgs...)
	got := strings.Join(rc.expectUntilReady(), " ")
	if got != want {
		rc.t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestRawProtocol(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{})
	rc := rawConnect(t, addr)

	// Portal suspension: 5 rows fetched 2 at a time.
	rc.roundTrip("1 2 D1 D2 s D3 D4 s D5 CSELECT 5 ZI",
		&pgproto3.Parse{Query: "SELECT generate_series(1, 5)"},
		&pgproto3.Bind{},
		&pgproto3.Execute{MaxRows: 2},
		&pgproto3.Execute{MaxRows: 2},
		&pgproto3.Execute{MaxRows: 2},
		&pgproto3.Sync{})

	// Error skips everything until Sync; the next batch works.
	rc.roundTrip("E42601 ZI",
		&pgproto3.Parse{Query: "SELEC 1"},
		&pgproto3.Bind{},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Sync{})
	rc.roundTrip("1 t[25 20] T1 2 T1 Dx5 CSELECT 1 3 ZI",
		&pgproto3.Parse{Name: "s1", Query: "SELECT $1 || $2::int8"},
		&pgproto3.Describe{ObjectType: 'S', Name: "s1"},
		&pgproto3.Bind{PreparedStatement: "s1", Parameters: [][]byte{[]byte("x"), []byte("5")}},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Close{ObjectType: 'S', Name: "s1"},
		&pgproto3.Sync{})

	// Duplicate statement name, unknown statement / portal, wrong param count.
	rc.roundTrip("1 ZI", &pgproto3.Parse{Name: "dup", Query: "SELECT 1"}, &pgproto3.Sync{})
	rc.roundTrip("E42P05 ZI", &pgproto3.Parse{Name: "dup", Query: "SELECT 1"}, &pgproto3.Sync{})
	rc.roundTrip("E26000 ZI", &pgproto3.Bind{PreparedStatement: "nope"}, &pgproto3.Sync{})
	rc.roundTrip("E34000 ZI", &pgproto3.Execute{Portal: "nope"}, &pgproto3.Sync{})
	rc.roundTrip("E08P01 ZI", &pgproto3.Bind{PreparedStatement: "dup", Parameters: [][]byte{[]byte("1")}}, &pgproto3.Sync{})
	rc.roundTrip("2 T1 D1 CSELECT 1 ZI",
		&pgproto3.Bind{PreparedStatement: "dup"}, &pgproto3.Describe{ObjectType: 'P'}, &pgproto3.Execute{}, &pgproto3.Sync{})

	// Bad text parameter -> 22P02.
	rc.roundTrip("1 E22P02 ZI",
		&pgproto3.Parse{Query: "SELECT $1::int8"},
		&pgproto3.Bind{Parameters: [][]byte{[]byte("abc")}},
		&pgproto3.Sync{})

	// Empty query in both protocols; statement without rows -> NoData.
	rc.roundTrip("I ZI", &pgproto3.Query{String: ""})
	rc.roundTrip("1 2 I ZI", &pgproto3.Parse{Query: "  "}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	rc.roundTrip("1 t[] n 2 CINSERT 0 1 ZI",
		&pgproto3.Parse{Query: "INSERT INTO t VALUES (1)"},
		&pgproto3.Describe{ObjectType: 'S'},
		&pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})

	// Simple query with multiple result sets, txn status in ReadyForQuery.
	rc.roundTrip("CBEGIN T1 D1 CSELECT 1 T1 Dab CSELECT 1 ZT", &pgproto3.Query{String: "BEGIN; SELECT 1; SELECT 'a' || 'b'"})
	rc.roundTrip("E23505 ZE", &pgproto3.Query{String: "SELECT fail('23505')"})
	rc.roundTrip("CROLLBACK ZI", &pgproto3.Query{String: "COMMIT"})

	// Flush without Sync delivers pending messages.
	rc.send(&pgproto3.Parse{Query: "SELECT 1"}, &pgproto3.Flush{})
	if m, err := rc.fe.Receive(); err != nil {
		t.Fatal(err)
	} else if _, ok := m.(*pgproto3.ParseComplete); !ok {
		t.Errorf("after Flush got %T", m)
	}
	rc.roundTrip("ZI", &pgproto3.Sync{})

	// Terminate closes the connection.
	rc.send(&pgproto3.Terminate{})
	if _, err := rc.fe.Receive(); err == nil {
		t.Error("expected EOF after Terminate")
	}
}

func TestUnsupportedProtocolVersion(t *testing.T) {
	addr, _ := startServer(t, pgwire.Config{})
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	nc.SetDeadline(time.Now().Add(5 * time.Second))
	fe := pgproto3.NewFrontend(nc, nc)
	fe.Send(&pgproto3.StartupMessage{ProtocolVersion: 2 << 16, Parameters: map[string]string{"user": "x"}})
	fe.Flush()
	m, err := fe.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if e, ok := m.(*pgproto3.ErrorResponse); !ok || e.Code != pgerr.FeatureNotSupported || e.Severity != "FATAL" {
		t.Errorf("got %#v", m)
	}
}
