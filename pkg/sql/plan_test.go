package sql

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire"
)

func load(t testing.TB, se pgwire.Session, table string, n int, row func(i int) string) {
	t.Helper()
	for i := 0; i < n; {
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", table)
		for j := 0; j < 500 && i < n; j, i = j+1, i+1 {
			if j > 0 {
				sb.WriteString(",")
			}
			sb.WriteString(row(i))
		}
		mustRun(t, se, sb.String())
	}
}

func explain(t testing.TB, se pgwire.Session, q string) string {
	t.Helper()
	return strings.Join(mustRun(t, se, "EXPLAIN "+q), "\n")
}

func starSchema(t testing.TB) pgwire.Session {
	se := testSession(t, testServer(t, kvapi.NewMemDB(), 1))
	mustRun(t, se, `CREATE TABLE fact (id INT PRIMARY KEY, d1 INT, d2 INT, d3 INT, v INT, pad TEXT, INDEX f_d1 (d1), INDEX f_d3 (d3) STORING (v))`)
	mustRun(t, se, `CREATE TABLE dim1 (id INT PRIMARY KEY, name TEXT)`)
	mustRun(t, se, `CREATE TABLE dim2 (id INT PRIMARY KEY, name TEXT)`)
	mustRun(t, se, `CREATE TABLE dim3 (id INT PRIMARY KEY, name TEXT, grp INT)`)
	load(t, se, "fact", 4000, func(i int) string {
		return fmt.Sprintf("(%d,%d,%d,%d,%d,'p')", i, i%20, i%100, i%1000, i%7)
	})
	load(t, se, "dim1", 20, func(i int) string { return fmt.Sprintf("(%d,'a%d')", i, i) })
	load(t, se, "dim2", 100, func(i int) string { return fmt.Sprintf("(%d,'b%d')", i, i) })
	load(t, se, "dim3", 1000, func(i int) string { return fmt.Sprintf("(%d,'c%d',%d)", i, i, i%50) })
	for _, tb := range []string{"fact", "dim1", "dim2", "dim3"} {
		mustRun(t, se, "ANALYZE "+tb)
	}
	return se
}

func TestPlannerIndexSelection(t *testing.T) {
	se := starSchema(t)
	for _, c := range []struct{ q, want, not string }{
		// point lookup on the primary key
		{`SELECT * FROM fact WHERE id = 7`, "scan fact@primary spans=1", "filter"},
		// selective secondary index, not covering -> index join
		{`SELECT pad FROM fact WHERE d3 = 5`, "scan fact@f_d3 spans=1 +index-join", ""},
		// same index is covering thanks to STORING -> no index join
		{`SELECT v FROM fact WHERE d3 = 5`, "scan fact@f_d3 spans=1  ", "index-join"},
		// unselective predicate (1/20 of rows needing index joins loses to...)
		{`SELECT pad FROM fact WHERE d1 >= 0`, "scan fact@primary full", "f_d1"},
		// range + IN produce spans
		{`SELECT id FROM fact WHERE id IN (1, 2, 3)`, "scan fact@primary spans=3", "filter"},
		{`SELECT id FROM fact WHERE id > 10 AND id <= 20`, "scan fact@primary spans=1", "filter"},
		// ORDER BY satisfied by an index: no sort; LIMIT pushed into the scan
		{`SELECT id FROM fact ORDER BY id DESC LIMIT 3`, "scan fact@primary full reverse limit=3", "sort"},
		{`SELECT d3, v FROM fact WHERE d3 > 990 ORDER BY d3`, "scan fact@f_d3 spans=1", "sort"},
		// ORDER BY on a non-indexed column with LIMIT -> top-k
		{`SELECT id FROM fact ORDER BY v LIMIT 5`, "top-k k=5", ""},
	} {
		got := explain(t, se, c.q)
		if !strings.Contains(got, c.want) || (c.not != "" && strings.Contains(got, c.not)) {
			t.Errorf("%s\nwant %q (and not %q) in plan:\n%s", c.q, c.want, c.not, got)
		}
	}
}

// depthOf returns the indentation depth of the first plan line containing s.
func depthOf(plan, s string) int {
	for _, l := range strings.Split(plan, "\n") {
		if strings.Contains(l, s) {
			return (len(l) - len(strings.TrimLeft(l, " "))) / 2
		}
	}
	return -1
}

func TestPlannerJoinOrder(t *testing.T) {
	se := starSchema(t)
	// Star join written in the worst order: the selective filter is on dim3
	// (1 of 1000 rows), listed last. The optimizer must start from dim3,
	// reach fact through the f_d3 index (lookup join) and join the other
	// dimensions afterwards -- never a cross join.
	q := `SELECT a.name, b.name, c.name, f.v
	      FROM dim1 a, dim2 b, fact f, dim3 c
	      WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id AND c.name = 'c42'`
	plan := explain(t, se, q)
	t.Logf("star plan:\n%s", plan)
	if strings.Contains(plan, "cross-join") {
		t.Errorf("plan has a cross join:\n%s", plan)
	}
	if !strings.Contains(plan, "lookup-join (inner) fact@f_d3") {
		t.Errorf("expected lookup join into fact@f_d3:\n%s", plan)
	}
	d3, d1, d2 := depthOf(plan, "scan dim3"), depthOf(plan, "dim1@"), depthOf(plan, "dim2@")
	if d3 < 0 || d3 <= d1 || d3 <= d2 {
		t.Errorf("dim3 (filtered) should be the innermost input: depths dim3=%d dim1=%d dim2=%d\n%s", d3, d1, d2, plan)
	}
	rows := mustRun(t, se, q)
	if len(rows) != 4 || !strings.HasSuffix(rows[0], "c42 "+strings.Fields(rows[0])[3]) {
		t.Errorf("unexpected result (%d rows): %v", len(rows), rows)
	}

	// Without a selective filter the big table is scanned once and hashed
	// against the small dimensions (no lookup joins into fact).
	plan = explain(t, se, `SELECT count(*) FROM fact f JOIN dim1 a ON f.d1 = a.id JOIN dim2 b ON f.d2 = b.id`)
	t.Logf("unfiltered plan:\n%s", plan)
	if strings.Contains(plan, "lookup-join (inner) fact") || !strings.Contains(plan, "hash-join") {
		t.Errorf("expected hash joins over a single fact scan:\n%s", plan)
	}
	if got := mustRun(t, se, `SELECT count(*) FROM fact f JOIN dim1 a ON f.d1 = a.id JOIN dim2 b ON f.d2 = b.id`); got[0] != "4000" {
		t.Errorf("count = %v", got)
	}

	// Chain query over 5 table instances: results must match regardless of
	// the order chosen, and EXPLAIN ANALYZE reports actual rows.
	q = `SELECT count(*) FROM dim3 c JOIN fact f ON f.d3 = c.id JOIN dim2 b ON b.id = f.d2
	     JOIN dim1 a ON a.id = f.d1 JOIN dim3 c2 ON c2.id = f.d3 WHERE c.grp = 3 AND a.id < 5`
	if got := mustRun(t, se, q); got[0] != "40" {
		t.Errorf("chain count = %v", got)
	}
	an := strings.Join(mustRun(t, se, "EXPLAIN ANALYZE "+q), "\n")
	if !strings.Contains(an, "actual rows=") {
		t.Errorf("EXPLAIN ANALYZE lacks actuals:\n%s", an)
	}
}
