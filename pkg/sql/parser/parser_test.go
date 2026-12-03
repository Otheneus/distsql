package parser

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/Otheneus/distsql/pkg/sql/ast"
)

// roundTrip parses sql, formats it, re-parses, and checks the two ASTs are
// deeply equal and that formatting is a fixed point.
func roundTrip(t *testing.T, sql string) ast.Statements {
	t.Helper()
	stmts, err := Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	out := stmts.String()
	stmts2, err := Parse(out)
	if err != nil {
		t.Fatalf("re-parse of %q\n  formatted: %q\n  error: %v", sql, out, err)
	}
	if !reflect.DeepEqual(stmts, stmts2) {
		t.Fatalf("round trip mismatch for %q\n  formatted: %q\n  reformatted: %q", sql, out, stmts2.String())
	}
	if out2 := stmts2.String(); out2 != out {
		t.Fatalf("format not a fixed point:\n  %q\n  %q", out, out2)
	}
	return stmts
}

// TestRoundTrip checks parse -> String -> parse for a broad set of
// statements, and the canonical formatting where given.
func TestRoundTrip(t *testing.T) {
	tests := []struct {
		in, want string // want == "" means: only check round trip
	}{
		// DDL
		{"CREATE TABLE t (a INT PRIMARY KEY, b TEXT NOT NULL DEFAULT 'x', c FLOAT)",
			"CREATE TABLE t (a INT PRIMARY KEY, b TEXT NOT NULL DEFAULT 'x', c DOUBLE PRECISION)"},
		{"create table if not exists s.t (id bigint, name varchar(20) unique, primary key (id, name desc))",
			"CREATE TABLE IF NOT EXISTS s.t (id BIGINT, name VARCHAR(20) UNIQUE, PRIMARY KEY (id, name DESC))"},
		{"CREATE TABLE t (a integer, b int2, c int8, d smallint, e real, f double precision, g float(10), h float(40))",
			"CREATE TABLE t (a INT, b SMALLINT, c BIGINT, d SMALLINT, e REAL, f DOUBLE PRECISION, g REAL, h DOUBLE PRECISION)"},
		{"CREATE TABLE t (a decimal(10,2), b numeric, c numeric(5), d char(3), e character varying(9), f character, g bool, h boolean, i timestamp, j date, k timestamp with time zone, l timestamptz, m interval, n bytea, o string)",
			"CREATE TABLE t (a DECIMAL(10, 2), b DECIMAL, c DECIMAL(5), d CHAR(3), e VARCHAR(9), f CHAR, g BOOL, h BOOL, i TIMESTAMP, j DATE, k TIMESTAMPTZ, l TIMESTAMPTZ, m INTERVAL, n BYTEA, o TEXT)"},
		{"CREATE TABLE t (a INT NULL, b INT DEFAULT -1, c TIMESTAMP DEFAULT now(), d INT DEFAULT 1 + 2 NOT NULL)",
			"CREATE TABLE t (a INT NULL, b INT DEFAULT -1, c TIMESTAMP DEFAULT now(), d INT NOT NULL DEFAULT 1 + 2)"},
		{"CREATE TABLE t (a INT, b INT, CONSTRAINT pk PRIMARY KEY (a), CONSTRAINT u UNIQUE (b), UNIQUE (a, b) STORING (c), INDEX idx_b (b) STORING (a), INDEX (a))", ""},
		{"CREATE TABLE t (index INT, key TEXT)", `CREATE TABLE t (index INT, key TEXT)`},
		{`CREATE TABLE "My Table" ("Col" INT, "select" INT, "a""b" INT)`, `CREATE TABLE "My Table" ("Col" INT, "select" INT, "a""b" INT)`},
		{"DROP TABLE t", ""},
		{"drop table if exists a, s.b cascade", "DROP TABLE IF EXISTS a, s.b CASCADE"},
		{"CREATE INDEX i ON t (a, b DESC)", ""},
		{"create unique index if not exists i on t (a) storing (b, c)", "CREATE UNIQUE INDEX IF NOT EXISTS i ON t (a) STORING (b, c)"},
		{"CREATE INDEX ON t (a) INCLUDE (b)", "CREATE INDEX ON t (a) STORING (b)"},
		{"DROP INDEX i", ""},
		{"DROP INDEX IF EXISTS t@i, j RESTRICT", ""},
		{"ALTER TABLE t ADD COLUMN c INT NOT NULL DEFAULT 0", ""},
		{"alter table t add c text, drop column d, drop e cascade", "ALTER TABLE t ADD COLUMN c TEXT, DROP COLUMN d, DROP COLUMN e CASCADE"},
		{"ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT, DROP COLUMN IF EXISTS d", ""},
		{"ALTER TABLE t ADD INDEX idx (a, b) STORING (c)", "ALTER TABLE t ADD INDEX idx (a, b) STORING (c)"},
		{"ALTER TABLE t ADD CONSTRAINT u UNIQUE (a)", ""},
		{"ALTER TABLE IF EXISTS t ADD UNIQUE (a, b)", ""},
		{"ALTER TABLE t ADD PRIMARY KEY (a)", ""},

		// INSERT / UPSERT
		{"INSERT INTO t VALUES (1, 'a'), (2, 'b')", ""},
		{"insert into t (a, b) values ($1, $2) returning *", "INSERT INTO t (a, b) VALUES ($1, $2) RETURNING *"},
		{"INSERT INTO t SELECT * FROM u WHERE x > 1", ""},
		{"INSERT INTO t (SELECT a FROM u)", "INSERT INTO t SELECT a FROM u"},
		{"INSERT INTO t DEFAULT VALUES", ""},
		{"INSERT INTO t VALUES (1, DEFAULT)", ""},
		{"INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT (a) DO NOTHING", ""},
		{"INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING", ""},
		{"INSERT INTO t AS x (a, b) VALUES (1, 2) ON CONFLICT (a) DO UPDATE SET b = excluded.b + x.b WHERE x.b < 10 RETURNING a, b AS bee", ""},
		{"UPSERT INTO t (a, b) VALUES (1, 2)", ""},

		// UPDATE / DELETE
		{"UPDATE t SET a = 1, b = b + 1 WHERE id = $1 RETURNING a", ""},
		{"update t as x set a = default", "UPDATE t AS x SET a = DEFAULT"},
		{"UPDATE t x SET a = x.a * 2", "UPDATE t AS x SET a = x.a * 2"},
		{"DELETE FROM t", ""},
		{"delete from t where a in (1, 2, 3) returning *", "DELETE FROM t WHERE a IN (1, 2, 3) RETURNING *"},

		// SELECT
		{"SELECT 1", ""},
		{"select * from t", "SELECT * FROM t"},
		{"SELECT DISTINCT a, b AS c, d e, t.* FROM t", "SELECT DISTINCT a, b AS c, d AS e, t.* FROM t"},
		{"SELECT a FROM t1, t2 AS x, s.t3 y", "SELECT a FROM t1, t2 AS x, s.t3 AS y"},
		{"SELECT * FROM a JOIN b ON a.id = b.id LEFT OUTER JOIN c USING (id) RIGHT JOIN d ON TRUE FULL JOIN e ON 1 = 1 CROSS JOIN f INNER JOIN g ON g.x = a.x",
			"SELECT * FROM a JOIN b ON a.id = b.id LEFT JOIN c USING (id) RIGHT JOIN d ON TRUE FULL JOIN e ON 1 = 1 CROSS JOIN f JOIN g ON g.x = a.x"},
		{"SELECT * FROM a NATURAL JOIN b", ""},
		{"SELECT * FROM a JOIN (b JOIN c ON b.x = c.x) ON a.y = b.y", ""},
		{"SELECT * FROM (a JOIN b ON a.x = b.x)", "SELECT * FROM a JOIN b ON a.x = b.x"},
		{"SELECT x.a FROM (SELECT a FROM t) AS x", ""},
		{"SELECT * FROM (SELECT 1) x (a)", "SELECT * FROM (SELECT 1) AS x (a)"},
		{"SELECT * FROM (VALUES (1, 2), (3, 4)) AS v (a, b)", ""},
		{"SELECT * FROM ((SELECT 1) UNION (SELECT 2)) AS u", "SELECT * FROM (SELECT 1 UNION SELECT 2) AS u"},
		{"SELECT a, count(*) FROM t WHERE b > 2 GROUP BY a HAVING count(*) > 1 ORDER BY a DESC NULLS LAST, 2 LIMIT 10 OFFSET 5", ""},
		{"SELECT a FROM t ORDER BY a ASC NULLS FIRST", ""},
		{"SELECT a FROM t LIMIT ALL OFFSET 3 ROWS", "SELECT a FROM t OFFSET 3"},
		{"SELECT * FROM t WHERE id = $1 FOR UPDATE", ""},
		{"SELECT * FROM t FOR SHARE", ""},
		{"SELECT count(DISTINCT a), sum(b), avg(c), min(d), max(e) FROM t", ""},
		{"SELECT a FROM t UNION SELECT b FROM u", ""},
		{"SELECT a FROM t UNION ALL SELECT b FROM u EXCEPT SELECT c FROM v ORDER BY 1 LIMIT 2", ""},
		{"SELECT 1 UNION SELECT 2 INTERSECT SELECT 3", ""},
		{"(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3", ""},
		{"SELECT 1 UNION (SELECT 2 UNION SELECT 3)", ""},
		{"(SELECT a FROM t ORDER BY a LIMIT 1) UNION ALL (SELECT b FROM u LIMIT 1)", ""},
		{"(SELECT 1)", "SELECT 1"},
		{"VALUES (1, 'a'), (2, 'b')", ""},
		{"TABLE t", "SELECT * FROM t"},
		{"SELECT (SELECT max(a) FROM t) AS m", ""},
		{"SELECT * FROM t WHERE a IN (SELECT b FROM u) AND NOT EXISTS (SELECT 1 FROM v WHERE v.x = t.x)", ""},
		{"SELECT * FROM t WHERE EXISTS (SELECT 1)", ""},
		{"SELECT ((SELECT 1) + 1)", "SELECT (SELECT 1) + 1"},
		{"SELECT (SELECT 1) UNION SELECT 2", ""},
		{"SELECT a FROM t WHERE (a, b) IN ((1, 2), (3, 4))", ""},
		{"SELECT ROW(1)", ""},

		// Expressions
		{"SELECT 1 + 2 * 3, (1 + 2) * 3, 1 - (2 - 3), (1 - 2) - 3, 2 ^ 3 ^ 2, -2 ^ 2, -(2 ^ 2)",
			"SELECT 1 + 2 * 3, (1 + 2) * 3, 1 - (2 - 3), 1 - 2 - 3, 2 ^ 3 ^ 2, -2 ^ 2, -(2 ^ 2)"},
		{"SELECT a % b, a / b, a || b || 'x', - - a, +a, -a::INT", "SELECT a % b, a / b, a || b || 'x', -(-a), +a, -a::INT"},
		{"SELECT a = b, a <> b, a != b, a < b, a <= b, a > b, a >= b", "SELECT a = b, a <> b, a <> b, a < b, a <= b, a > b, a >= b"},
		{"SELECT a AND b OR c AND NOT d", ""},
		{"SELECT (a OR b) AND c", ""},
		{"SELECT NOT a = b", ""},
		{"SELECT NOT (a AND b)", ""},
		{"SELECT a = NOT b", "SELECT a = (NOT b)"},
		{"SELECT a IS NULL, a IS NOT NULL, a ISNULL, a NOTNULL, a IS TRUE, a IS NOT FALSE, a IS UNKNOWN",
			"SELECT a IS NULL, a IS NOT NULL, a IS NULL, a IS NOT NULL, a IS TRUE, a IS NOT FALSE, a IS NULL"},
		{"SELECT a IS DISTINCT FROM b, a IS NOT DISTINCT FROM NULL", ""},
		{"SELECT (a = b) IS NULL", "SELECT a = b IS NULL"},
		{"SELECT a BETWEEN 1 AND 10, a NOT BETWEEN b + 1 AND c * 2 AND d", ""},
		{"SELECT a IN (1, 2), a NOT IN ('x'), a LIKE 'x%', a NOT LIKE 'y', a ILIKE 'z', a NOT ILIKE $1", ""},
		{"SELECT (x LIKE y) BETWEEN 1 AND 2", ""},
		{"SELECT CASE WHEN a > 0 THEN 'pos' WHEN a < 0 THEN 'neg' ELSE 'zero' END", ""},
		{"SELECT CASE a WHEN 1 THEN 'one' END", ""},
		{"SELECT CAST(a AS BIGINT), a::TEXT, '1'::INT::BIGINT, (a + b)::FLOAT8, CAST('1.5' AS numeric(10, 2))",
			"SELECT CAST(a AS BIGINT), a::TEXT, '1'::INT::BIGINT, (a + b)::DOUBLE PRECISION, CAST('1.5' AS DECIMAL(10, 2))"},
		{"SELECT DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05', INTERVAL '1 day', double precision '1.5'",
			"SELECT DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05', INTERVAL '1 day', DOUBLE PRECISION '1.5'"},
		{"SELECT date FROM t", ""},
		{"SELECT now(), current_timestamp, CURRENT_DATE, current_user, lower(name), substr(s, 1, 2), length('x'), concat(a, b, c), coalesce(a, 0)",
			"SELECT now(), CURRENT_TIMESTAMP, CURRENT_DATE, CURRENT_USER, lower(name), substr(s, 1, 2), length('x'), concat(a, b, c), coalesce(a, 0)"},
		{`SELECT "left"(s, 2), "Weird Col", "MixedCase".x FROM "MixedCase"`, ""},
		{"SELECT 'it''s', E'a\\nb', e'\\'q', ''", `SELECT 'it''s', 'a` + "\n" + `b', '''q', ''`},
		{"SELECT 1.5, .5, 1e10, 1.5E-3, 5., 1_000", "SELECT 1.5, 0.5, 1e10, 1.5E-3, 5.0, 1000"},
		{"SELECT TRUE, FALSE, NULL, $1, $12", ""},
		{"SELECT 99999999999999999999999", ""},
		{"SELECT version()", ""},
		{"select -- comment\n 1 /* block /* nested */ */ + 2", "SELECT 1 + 2"},

		// Transactions & session
		{"BEGIN", "BEGIN TRANSACTION"},
		{"begin transaction isolation level serializable", "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE"},
		{"BEGIN ISOLATION LEVEL SNAPSHOT", "BEGIN TRANSACTION ISOLATION LEVEL SNAPSHOT"},
		{"BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY", "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"},
		{"begin isolation level read committed read write", "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED READ WRITE"},
		{"START TRANSACTION", "BEGIN TRANSACTION"},
		{"START TRANSACTION ISOLATION LEVEL SERIALIZABLE", "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE"},
		{"COMMIT", "COMMIT TRANSACTION"},
		{"END", "COMMIT TRANSACTION"},
		{"ROLLBACK WORK", "ROLLBACK TRANSACTION"},
		{"SET TRANSACTION ISOLATION LEVEL SNAPSHOT", ""},
		{"SET extra_float_digits = 3", ""},
		{"SET application_name TO 'psql'", "SET application_name = 'psql'"},
		{"set datestyle = iso, mdy", "SET datestyle = 'iso', 'mdy'"},
		{"SET search_path = DEFAULT", ""},
		{"SET LOCAL statement_timeout = 0", ""},
		{"SET SESSION enable_seqscan = on", "SET enable_seqscan = 'on'"},
		{"SET TIME ZONE 'UTC'", "SET timezone = 'UTC'"},
		{"SET x = -1.5", ""},
		{"SET distsql.vectorize = off", `SET "distsql.vectorize" = 'off'`},
		{"RESET ALL", ""},
		{"RESET statement_timeout", ""},
		{"SHOW server_version", ""},
		{"SHOW TABLES", ""},
		{"SHOW ALL", ""},
		{"SHOW TRANSACTION ISOLATION LEVEL", "SHOW transaction_isolation"},
		{"SHOW TIME ZONE", "SHOW timezone"},
		{"SHOW COLUMNS FROM t", ""},
		{"EXPLAIN SELECT * FROM t", ""},
		{"EXPLAIN ANALYZE UPDATE t SET a = 1", ""},
		{"EXPLAIN (ANALYZE, VERBOSE) SELECT 1", "EXPLAIN ANALYZE VERBOSE SELECT 1"},

		// Multiple statements
		{"BEGIN; INSERT INTO t VALUES (1); COMMIT;", "BEGIN TRANSACTION; INSERT INTO t VALUES (1); COMMIT TRANSACTION"},
		{";;SELECT 1;;", "SELECT 1"},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			stmts := roundTrip(t, tc.in)
			if tc.want != "" {
				if got := stmts.String(); got != tc.want {
					t.Errorf("format:\n  got  %q\n  want %q", got, tc.want)
				}
			}
		})
	}
}

// TestAST spot-checks tree shapes the planner will depend on.
func TestAST(t *testing.T) {
	st, err := ParseOne("SELECT a + b * c FROM t WHERE NOT x AND y OR z")
	if err != nil {
		t.Fatal(err)
	}
	sel := st.(*ast.Select)
	want := &ast.BinaryExpr{Op: ast.OpAdd,
		Left:  &ast.ColumnRef{Column: "a"},
		Right: &ast.BinaryExpr{Op: ast.OpMul, Left: &ast.ColumnRef{Column: "b"}, Right: &ast.ColumnRef{Column: "c"}}}
	if !reflect.DeepEqual(sel.Exprs[0].Expr, want) {
		t.Errorf("got %#v", sel.Exprs[0].Expr)
	}
	or := sel.Where.(*ast.BinaryExpr)
	if or.Op != ast.OpOr {
		t.Fatalf("top op %v", or.Op)
	}
	and := or.Left.(*ast.BinaryExpr)
	if and.Op != ast.OpAnd {
		t.Fatalf("left op %v", and.Op)
	}
	if u, ok := and.Left.(*ast.UnaryExpr); !ok || u.Op != ast.OpNot {
		t.Fatalf("NOT x: %#v", and.Left)
	}

	st, _ = ParseOne("CREATE TABLE Foo (ID INT PRIMARY KEY, \"Name\" VARCHAR(10) NOT NULL)")
	ct := st.(*ast.CreateTable)
	if ct.Table.Name != "foo" || ct.Columns[0].Name != "id" || !ct.Columns[0].PrimaryKey ||
		ct.Columns[1].Name != "Name" || ct.Columns[1].Type.Kind != ast.TypeVarchar || ct.Columns[1].Type.Length != 10 || !ct.Columns[1].NotNull {
		t.Errorf("unexpected CREATE TABLE AST: %+v", ct)
	}

	st, _ = ParseOne("SELECT count(*), count(DISTINCT x) FROM t")
	f := st.(*ast.Select).Exprs[0].Expr.(*ast.FuncExpr)
	if f.Name != "count" || !f.Star || !f.IsAggregate() {
		t.Errorf("count(*) = %+v", f)
	}
	f = st.(*ast.Select).Exprs[1].Expr.(*ast.FuncExpr)
	if !f.Distinct || len(f.Args) != 1 {
		t.Errorf("count(distinct) = %+v", f)
	}

	st, _ = ParseOne("INSERT INTO t VALUES (1), (2) ON CONFLICT (a) DO UPDATE SET b = excluded.b")
	ins := st.(*ast.Insert)
	if v := ins.Rows.(*ast.ValuesClause); len(v.Rows) != 2 {
		t.Errorf("rows %d", len(v.Rows))
	}
	if ins.OnConflict.Updates[0].Expr.(*ast.ColumnRef).Table != "excluded" {
		t.Errorf("excluded ref")
	}

	ps, err := ParseWithInfo("SELECT $1 + $3; SELECT 2")
	if err != nil || len(ps) != 2 || ps[0].NumPlaceholders != 3 || ps[0].SQL != "SELECT $1 + $3" || ps[1].SQL != "SELECT 2" || ps[1].NumPlaceholders != 0 {
		t.Errorf("ParseWithInfo: %+v %v", ps, err)
	}
	if got := ps[0].AST.StatementTag(); got != "SELECT" {
		t.Errorf("tag %q", got)
	}

	e, err := ParseExpr("a::int8 BETWEEN 1 AND 2")
	if err != nil {
		t.Fatal(err)
	}
	if b, ok := e.(*ast.BetweenExpr); !ok || b.Expr.(*ast.CastExpr).Type.Kind != ast.TypeInt8 {
		t.Errorf("ParseExpr: %#v", e)
	}

	stmts, err := Parse("  -- only a comment\n ; ")
	if err != nil || len(stmts) != 0 {
		t.Errorf("empty: %v %v", stmts, err)
	}

	var phs []int
	ast.WalkExpr(e, func(x ast.Expr) bool {
		if n, ok := x.(*ast.NumLit); ok {
			v, _ := n.Int64()
			phs = append(phs, int(v))
		}
		return true
	})
	if !reflect.DeepEqual(phs, []int{1, 2}) {
		t.Errorf("WalkExpr: %v", phs)
	}
}

func TestErrors(t *testing.T) {
	tests := []struct {
		in      string
		wantMsg string // substring
		wantPos int    // 1-based character position, 0 = don't check
	}{
		{"SELEC 1", `syntax error at or near "SELEC"`, 1},
		{"SELECT 1 +", "syntax error at end of input", 11},
		{"SELECT * FROM", "at end of input", 0},
		{"SELECT * FROM t WHERE", "at end of input", 0},
		{"SELECT 'abc", "unterminated quoted string", 8},
		{`SELECT "abc`, "unterminated quoted identifier", 8},
		{"SELECT 1 /* x", "unterminated /* comment", 10},
		{"SELECT a FROM t WHERE a = = 1", `at or near "="`, 27},
		{"SELECT select", `at or near "select"`, 8},
		{"CREATE TABLE t (a FOO)", "unknown type name", 0},
		{"CREATE TABLE t (a INT", `expected ")"`, 0},
		{"INSERT t VALUES (1)", "expected INTO", 0},
		{"VALUES (1), (1, 2)", "same length", 0},
		{"SELECT 1\nFROM t WHERE ,", "line 2, column 14", 23},
		{"SELECT ä FROM t WHERE ?", "", 23},
		{"SELECT 12abc", "trailing junk", 8},
		{"SELECT $0", "invalid placeholder", 8},
		{"BEGIN ISOLATION LEVEL FOO", "expected isolation level", 0},
		{"SELECT * FROM t WITH", `at or near "WITH"`, 17},
		{"WITH x AS (SELECT 1) SELECT * FROM x", "not supported", 1},
		{"SELECT 1 SELECT 2", `at or near "SELECT"`, 10},
		{"INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET a = 1", "requires a conflict target", 0},
		{"UPSERT INTO t VALUES (1) ON CONFLICT DO NOTHING", "UPSERT cannot have ON CONFLICT", 0},
		{"SELECT a FROM t ORDER BY a ORDER BY b", `at or near "ORDER"`, 0},
		{"CREATE TABLE t (a INT REFERENCES u)", "not supported", 0},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			_, err := Parse(tc.in)
			if err == nil {
				t.Fatalf("expected error")
			}
			var pe *Error
			if !errors.As(err, &pe) {
				t.Fatalf("not a *parser.Error: %T %v", err, err)
			}
			if pe.SQLState() != "42601" {
				t.Errorf("sqlstate %s", pe.SQLState())
			}
			if !strings.Contains(err.Error(), tc.wantMsg) {
				t.Errorf("error %q does not contain %q", err, tc.wantMsg)
			}
			if tc.wantPos != 0 && pe.Position() != tc.wantPos {
				t.Errorf("position %d, want %d (%v)", pe.Position(), tc.wantPos, err)
			}
		})
	}
}

func TestParseOne(t *testing.T) {
	if _, err := ParseOne("SELECT 1; SELECT 2"); err == nil || !strings.Contains(err.Error(), "multiple commands") {
		t.Errorf("got %v", err)
	}
	if _, err := ParseOne(""); err == nil {
		t.Errorf("expected error for empty")
	}
	if _, err := ParseOne("SELECT 1;"); err != nil {
		t.Error(err)
	}
}

// TestFormatQuoting checks that identifiers needing quotes survive.
func TestFormatQuoting(t *testing.T) {
	st := &ast.Select{Exprs: []*ast.SelectExpr{
		{Expr: &ast.ColumnRef{Table: "from", Column: "Order"}, As: "user"},
		{Expr: &ast.UnaryExpr{Op: ast.OpNeg, Expr: &ast.NumLit{Text: "-1"}}},
		{Expr: &ast.StrLit{Value: "a'b"}},
	}}
	got := st.String()
	want := `SELECT "from"."Order" AS "user", -(-1), 'a''b'`
	if got != want {
		t.Errorf("got %s want %s", got, want)
	}
	if _, err := ParseOne(got); err != nil {
		t.Error(err)
	}
}

func FuzzRoundTrip(f *testing.F) {
	for _, s := range []string{"SELECT a + b FROM t WHERE c IN (1, 2)", "INSERT INTO t VALUES (1, 'x')",
		"SELECT -a::INT ^ 2 BETWEEN 1 AND 3 IS NULL", "SELECT NOT a = b OR c LIKE 'x'"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		stmts, err := Parse(sql)
		if err != nil {
			return
		}
		out := stmts.String()
		stmts2, err := Parse(out)
		if err != nil {
			t.Fatalf("re-parse of %q (%q): %v", out, sql, err)
		}
		if !reflect.DeepEqual(stmts, stmts2) {
			t.Fatalf("mismatch: %q -> %q -> %q", sql, out, stmts2.String())
		}
	})
}
