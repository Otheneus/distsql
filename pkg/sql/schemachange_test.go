package sql

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/catalog"
	"github.com/Otheneus/distsql/pkg/sql/encoding"
	"github.com/Otheneus/distsql/pkg/sql/types"
)

// checkIndexes verifies, straight from KV, that every secondary index of
// the table contains exactly the entries derived from the primary index.
func checkIndexes(t *testing.T, db kvapi.DB, name string) (rows int) {
	t.Helper()
	ctx := context.Background()
	err := catalog.Txn(ctx, db, func(txn kvapi.Txn) error {
		id, ok, err := catalog.LookupName(ctx, txn, name)
		if err != nil || !ok {
			return fmt.Errorf("lookup %s: %v %v", name, ok, err)
		}
		d, err := catalog.GetDesc(ctx, txn, id)
		if err != nil {
			return err
		}
		if d.HasMutation() {
			return fmt.Errorf("descriptor still has mutations")
		}
		ids := make([]uint32, len(d.Columns))
		for i := range d.Columns {
			ids[i] = d.Columns[i].ID
		}
		p := d.IndexPrefix(catalog.PrimaryIndexID)
		prim, err := txn.Scan(ctx, p, encoding.PrefixEnd(p), 0)
		if err != nil {
			return err
		}
		rows = len(prim)
		f := catalog.NewFetcher(d, &d.PK, ids)
		for i := range d.Indexes {
			x := &d.Indexes[i]
			var want []kvapi.KeyValue
			row := make([]types.Datum, len(ids))
			for _, kv := range prim {
				if err := f.Decode(kv.Key, kv.Value, row); err != nil {
					return err
				}
				k, v := d.IndexEntry(x, row)
				want = append(want, kvapi.KeyValue{Key: k, Value: v})
			}
			sort.Slice(want, func(a, b int) bool { return bytes.Compare(want[a].Key, want[b].Key) < 0 })
			xp := d.IndexPrefix(x.ID)
			got, err := txn.Scan(ctx, xp, encoding.PrefixEnd(xp), 0)
			if err != nil {
				return err
			}
			if len(got) != len(want) {
				return fmt.Errorf("index %s: %d entries, table has %d rows", x.Name, len(got), len(want))
			}
			for j := range got {
				if !bytes.Equal(got[j].Key, want[j].Key) || !bytes.Equal(got[j].Value, want[j].Value) {
					return fmt.Errorf("index %s: entry %d differs: got %x=%x want %x=%x", x.Name, j,
						got[j].Key, got[j].Value, want[j].Key, want[j].Value)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestSchemaChangeUnderWrites hammers a table from two SQL nodes while
// indexes and columns are added and dropped online, then checks that every
// index matches the table exactly.
func TestSchemaChangeUnderWrites(t *testing.T) {
	db := kvapi.NewMemDB()
	n1 := NewServer(db, Options{NodeID: 1, LeaseRefresh: 3 * time.Millisecond, BackfillChunk: 40})
	n2 := NewServer(db, Options{NodeID: 2, LeaseRefresh: 3 * time.Millisecond, BackfillChunk: 40})
	defer n1.Close()
	defer n2.Close()
	n1.backfillHook = func() { time.Sleep(time.Millisecond) }
	n2.backfillHook = n1.backfillHook
	ddl := testSession(t, n1)
	mustRun(t, ddl, `CREATE TABLE kv (id INT PRIMARY KEY, v INT, u INT, s TEXT, junk INT)`)
	const keys = 600
	load(t, ddl, "kv", keys, func(i int) string { return fmt.Sprintf("(%d,%d,%d,'s%d',%d)", i, i%37, i, i, i) })

	var stop atomic.Bool
	var ops, retries atomic.Int64
	var wg sync.WaitGroup
	errc := make(chan error, 16)
	for w := 0; w < 6; w++ {
		srv := n1
		if w%2 == 1 {
			srv = n2
		}
		se := testSession(t, srv)
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for !stop.Load() {
				id := r.Intn(keys * 2)
				var q string
				switch r.Intn(4) {
				case 0: // u stays unique: it always equals id
					q = fmt.Sprintf(`INSERT INTO kv (id, v, u, s) VALUES (%d, %d, %d, 'n') ON CONFLICT (id) DO NOTHING`, id, r.Intn(37), id)
				case 1:
					q = fmt.Sprintf(`UPDATE kv SET v = %d, s = 'u%d' WHERE id = %d`, r.Intn(37), r.Intn(100), id)
				case 2:
					q = fmt.Sprintf(`DELETE FROM kv WHERE id = %d`, id)
				default:
					q = fmt.Sprintf(`UPDATE kv SET v = v + 1 WHERE id >= %d AND id < %d`, id, id+5)
				}
				_, _, err := run(se, q)
				switch {
				case err == nil:
					ops.Add(1)
				case pgerr.CodeOf(err) == pgerr.SerializationFailure:
					retries.Add(1)
				default:
					errc <- fmt.Errorf("writer %d: %s: %w", w, q, err)
					return
				}
			}
		}(w)
	}
	step := func() {
		t.Helper()
		time.Sleep(15 * time.Millisecond)
		select {
		case err := <-errc:
			stop.Store(true)
			t.Fatal(err)
		default:
		}
	}
	ddl2 := testSession(t, n2)
	for _, q := range []string{
		`CREATE INDEX kv_v ON kv (v)`,
		`CREATE UNIQUE INDEX kv_u ON kv (u) STORING (s)`,
		`ALTER TABLE kv ADD COLUMN extra INT DEFAULT 7`,
		`CREATE INDEX kv_extra ON kv (extra, v DESC)`,
	} {
		step()
		mustRun(t, ddl, q)
	}
	// run some DDL from the other node as well
	step()
	mustRun(t, ddl2, `DROP INDEX kv_v`)
	mustRun(t, ddl2, `CREATE INDEX kv_v2 ON kv (v, s)`)
	mustRun(t, ddl2, `ALTER TABLE kv DROP COLUMN junk`)
	time.Sleep(20 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	select {
	case err := <-errc:
		t.Fatal(err)
	default:
	}
	rows := checkIndexes(t, db, "kv")
	t.Logf("%d writes (%d gave up after retries) during schema changes; %d rows", ops.Load(), retries.Load(), rows)
	if ops.Load() < 100 {
		t.Errorf("writers made too little progress: %d ops", ops.Load())
	}
	// SQL-level cross-check from both nodes: index scans == primary scan.
	for _, srv := range []*Server{n1, n2} {
		se := testSession(t, srv)
		total := mustRun(t, se, `SELECT count(*) FROM kv`)[0]
		if total != fmt.Sprint(rows) {
			t.Errorf("count(*) = %s, kv has %d rows", total, rows)
		}
		if got := mustRun(t, se, `SELECT count(*) FROM kv WHERE v >= 0`)[0]; got != total {
			t.Errorf("count via kv_v2 = %s, want %s", got, total)
		}
		if got := mustRun(t, se, `SELECT count(*) FROM kv WHERE u >= 0`)[0]; got != total {
			t.Errorf("count via kv_u = %s, want %s", got, total)
		}
		if got := mustRun(t, se, `SELECT count(*) FROM kv WHERE extra = 7`)[0]; got != total {
			t.Errorf("count with extra = 7 is %s, want %s (ADD COLUMN backfill)", got, total)
		}
		plan := explain(t, se, `SELECT count(*) FROM kv WHERE u >= 0`)
		if depthOf(plan, "kv@kv_u") < 0 {
			t.Errorf("expected kv_u index scan:\n%s", plan)
		}
	}
	// A unique index over duplicated values must fail and leave no trace.
	se := testSession(t, n1)
	if _, _, err := run(se, `CREATE UNIQUE INDEX kv_dup ON kv (extra)`); pgerr.CodeOf(err) != pgerr.UniqueViolation {
		t.Errorf("expected 23505 creating unique index on duplicates, got %v", err)
	}
	checkIndexes(t, db, "kv")
}
