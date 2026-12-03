package sql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
)

func testServer(t testing.TB, db kvapi.DB, node int) *Server {
	s := NewServer(db, Options{NodeID: node, LeaseRefresh: 5 * time.Millisecond})
	t.Cleanup(s.Close)
	return s
}

func testSession(t testing.TB, s *Server) pgwire.Session {
	se, err := s.NewSession(context.Background(), pgwire.SessionArgs{User: "root", Database: "defaultdb"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { se.Close() })
	return se
}

func fmtVal(v any, oid uint32) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case time.Time:
		if oid == pgwire.OIDDate {
			return x.Format("2006-01-02")
		}
		return x.Format("2006-01-02T15:04:05")
	case []byte:
		return fmt.Sprintf("%x", x)
	case string:
		if x == "" {
			return "''"
		}
		return x
	}
	return fmt.Sprint(v)
}

// run executes sql and returns the rows of the last statement, each
// formatted as space-separated values.
func run(se pgwire.Session, sql string) ([]string, string, error) {
	ctx := context.Background()
	rs, err := se.Query(ctx, sql)
	if err != nil {
		return nil, "", err
	}
	defer rs.Close()
	var rows []string
	tag := ""
	for {
		r, err := rs.NextResult(ctx)
		if err == io.EOF {
			return rows, tag, nil
		}
		if err != nil {
			return nil, "", err
		}
		rows = nil
		cols := r.Columns()
		for {
			row, err := r.Next(ctx)
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, "", err
			}
			parts := make([]string, len(row))
			for i, v := range row {
				parts[i] = fmtVal(v, cols[i].TypeOID)
			}
			rows = append(rows, strings.Join(parts, " "))
		}
		tag = r.CommandTag()
		r.Close()
	}
}

func mustRun(t testing.TB, se pgwire.Session, sql string) []string {
	t.Helper()
	rows, _, err := run(se, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return rows
}

// TestLogic runs testdata/*.test (sqllogictest-like):
//
//	statement ok | statement error <SQLSTATE>
//	<sql>
//
//	query [rowsort]
//	<sql>
//	----
//	<expected rows>
func TestLogic(t *testing.T) {
	files, _ := filepath.Glob("testdata/*.test")
	if len(files) == 0 {
		t.Fatal("no logic test files")
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			se := testSession(t, testServer(t, kvapi.NewMemDB(), 1))
			lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
			for i := 0; i < len(lines); {
				head := strings.TrimSpace(lines[i])
				if head == "" || strings.HasPrefix(head, "#") {
					i++
					continue
				}
				start := i + 1
				i++
				var sql, want []string
				for i < len(lines) && strings.TrimSpace(lines[i]) != "" && lines[i] != "----" {
					sql = append(sql, lines[i])
					i++
				}
				if i < len(lines) && lines[i] == "----" {
					i++
					for i < len(lines) && strings.TrimSpace(lines[i]) != "" {
						want = append(want, strings.TrimRight(lines[i], " "))
						i++
					}
				}
				q := strings.Join(sql, "\n")
				fs := strings.Fields(head)
				rows, _, err := run(se, q)
				switch {
				case fs[0] == "statement" && fs[1] == "ok":
					if err != nil {
						t.Fatalf("%s:%d: %s\nunexpected error: %v", f, start, q, err)
					}
				case fs[0] == "statement" && fs[1] == "error":
					if err == nil {
						t.Fatalf("%s:%d: %s\nexpected error %s, got none", f, start, q, fs[2:])
					}
					if len(fs) > 2 && pgerr.CodeOf(err) != fs[2] {
						t.Fatalf("%s:%d: %s\nexpected SQLSTATE %s, got %s (%v)", f, start, q, fs[2], pgerr.CodeOf(err), err)
					}
				case fs[0] == "query":
					if err != nil {
						t.Fatalf("%s:%d: %s\nunexpected error: %v", f, start, q, err)
					}
					if len(fs) > 1 && fs[1] == "rowsort" {
						sort.Strings(rows)
						sort.Strings(want)
					}
					if strings.Join(rows, "\n") != strings.Join(want, "\n") {
						t.Fatalf("%s:%d: %s\nexpected:\n%s\ngot:\n%s", f, start, q, strings.Join(want, "\n"), strings.Join(rows, "\n"))
					}
				default:
					t.Fatalf("%s:%d: unknown directive %q", f, start, head)
				}
			}
		})
	}
}

var _ = errors.New
