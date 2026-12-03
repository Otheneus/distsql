package kv_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/kv"
	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/kv/kvtest"
)

func put(t *testing.T, ctx context.Context, db *kv.DB, kvs ...string) {
	t.Helper()
	mustCommit(t, ctx, db, func(tx *kv.Txn) error {
		for i := 0; i < len(kvs); i += 2 {
			if err := tx.Put(ctx, []byte(kvs[i]), []byte(kvs[i+1])); err != nil {
				return err
			}
		}
		return nil
	})
}

func get(t *testing.T, ctx context.Context, tx *kv.Txn, k string) string {
	t.Helper()
	v, _, err := tx.Get(ctx, []byte(k))
	if err != nil {
		t.Fatalf("get %s: %v", k, err)
	}
	return string(v)
}

func TestLostUpdatePrevented(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 30*time.Second)
	for _, iso := range []kvapi.Isolation{kvapi.Snapshot, kvapi.Serializable} {
		put(t, ctx, c.DB(1), "x", "10")
		t1, t2 := c.DB(1).NewTxn(iso), c.DB(2).NewTxn(iso)
		if get(t, ctx, t1, "x") != "10" || get(t, ctx, t2, "x") != "10" {
			t.Fatal("bad read")
		}
		if err := t1.Put(ctx, []byte("x"), []byte("11")); err != nil {
			t.Fatal(err)
		}
		if err := t1.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		// t2 read x before t1 committed: its update must not go through.
		err := t2.Put(ctx, []byte("x"), []byte("12"))
		if err == nil {
			err = t2.Commit(ctx)
		}
		if !kvapi.IsRetryable(err) {
			t.Fatalf("%v: want retryable error, got %v", iso, err)
		}
		_ = t2.Rollback(ctx)
		if v, _, _ := c.DB(3).Get(ctx, []byte("x")); string(v) != "11" {
			t.Fatalf("%v: x = %q", iso, v)
		}
	}
}

func TestWriteSkew(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 30*time.Second)
	if err := c.DB(1).AdminSplit(ctx, []byte("y")); err != nil { // x and y on different ranges
		t.Fatal(err)
	}
	run := func(iso kvapi.Isolation) (err1, err2 error) {
		put(t, ctx, c.DB(1), "x", "1", "y", "1")
		t1, t2 := c.DB(1).NewTxn(iso), c.DB(2).NewTxn(iso)
		// Each checks x+y >= 2 and then zeroes "its" key.
		for _, tx := range []*kv.Txn{t1, t2} {
			if get(t, ctx, tx, "x")+get(t, ctx, tx, "y") != "11" {
				t.Fatal("bad read")
			}
		}
		err1 = t1.Put(ctx, []byte("x"), []byte("0"))
		err2 = t2.Put(ctx, []byte("y"), []byte("0"))
		if err1 == nil {
			err1 = t1.Commit(ctx)
		}
		if err2 == nil {
			err2 = t2.Commit(ctx)
		}
		_, _ = t1.Rollback(ctx), t2.Rollback(ctx)
		return
	}
	// Snapshot isolation allows write skew: both commit.
	if e1, e2 := run(kvapi.Snapshot); e1 != nil || e2 != nil {
		t.Fatalf("SI: %v / %v", e1, e2)
	}
	tx := c.DB(3).NewTxn(kvapi.Snapshot)
	if s := get(t, ctx, tx, "x") + get(t, ctx, tx, "y"); s != "00" {
		t.Fatalf("SI result %q", s)
	}
	// Serializable must not: exactly one of them is told to retry.
	e1, e2 := run(kvapi.Serializable)
	if (e1 == nil) == (e2 == nil) {
		t.Fatalf("serializable: %v / %v", e1, e2)
	}
	for _, e := range []error{e1, e2} {
		if e != nil && !kvapi.IsRetryable(e) {
			t.Fatalf("serializable: non-retryable %v", e)
		}
	}
}

func TestConcurrentIncrements(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 60*time.Second)
	const workers, per = 6, 15
	for _, iso := range []kvapi.Isolation{kvapi.Snapshot, kvapi.Serializable} {
		put(t, ctx, c.DB(1), "ctr", "0")
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(db *kv.DB) {
				defer wg.Done()
				for i := 0; i < per; i++ {
					err := db.Run(ctx, iso, func(tx *kv.Txn) error {
						v, _, err := tx.Get(ctx, []byte("ctr"))
						if err != nil {
							return err
						}
						n, _ := strconv.Atoi(string(v))
						return tx.Put(ctx, []byte("ctr"), []byte(strconv.Itoa(n+1)))
					})
					if err != nil {
						errs <- err
						return
					}
				}
			}(c.DB(uint64(w%3 + 1)))
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		if v, _, _ := c.DB(1).Get(ctx, []byte("ctr")); string(v) != fmt.Sprint(workers*per) {
			t.Fatalf("%v: counter = %q, want %d", iso, v, workers*per)
		}
	}
}

// A coordinator that dies between the two phases must leave the txn
// atomic: aborted everywhere if it died before the commit point,
// committed everywhere if after.
func TestCoordinatorCrash2PC(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 60*time.Second)
	if err := c.DB(1).AdminSplit(ctx, []byte("m")); err != nil {
		t.Fatal(err)
	}
	put(t, ctx, c.DB(1), "a", "old", "z", "old")

	// Crash after phase 1 (intents on both ranges, record PENDING).
	tx := c.DB(1).NewTxn(kvapi.Snapshot)
	for _, k := range []string{"a", "z"} {
		if err := tx.Put(ctx, []byte(k), []byte("lost")); err != nil {
			t.Fatal(err)
		}
	}
	tx.TestingAbandon()
	// Readers are not blocked (they push the timestamp)...
	r := c.DB(2).NewTxn(kvapi.Snapshot)
	if get(t, ctx, r, "a") != "old" || get(t, ctx, r, "z") != "old" {
		t.Fatal("reader saw uncommitted data")
	}
	// ...and a writer gets through once the abandoned txn expires.
	start := time.Now()
	put(t, ctx, c.DB(3), "z", "new")
	t.Logf("writer recovered abandoned intent after %v", time.Since(start))
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("abandoned txn committed")
	}
	r = c.DB(2).NewTxn(kvapi.Snapshot)
	if get(t, ctx, r, "a") != "old" || get(t, ctx, r, "z") != "new" {
		t.Fatal("aborted txn left effects")
	}

	// Crash right after the commit point: intents unresolved, record
	// COMMITTED. Everyone must see both writes.
	c.DB(1).TestingSkipResolve.Store(true)
	put(t, ctx, c.DB(1), "a", "done", "z", "done")
	c.DB(1).TestingSkipResolve.Store(false)
	r = c.DB(3).NewTxn(kvapi.Serializable)
	if get(t, ctx, r, "z") != "done" || get(t, ctx, r, "a") != "done" {
		t.Fatal("committed txn not visible atomically")
	}
	put(t, ctx, c.DB(2), "a", "after", "z", "after")
}

func TestSnapshotRead(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 30*time.Second)
	if err := c.DB(1).AdminSplit(ctx, []byte("m")); err != nil {
		t.Fatal(err)
	}
	put(t, ctx, c.DB(1), "a", "1", "z", "1")
	r := c.DB(2).NewTxn(kvapi.Snapshot)
	if get(t, ctx, r, "a") != "1" {
		t.Fatal("bad read")
	}
	time.Sleep(60 * time.Millisecond) // beyond the reader's uncertainty window
	put(t, ctx, c.DB(3), "a", "2", "z", "2")
	if get(t, ctx, r, "z") != "1" || get(t, ctx, r, "a") != "1" {
		t.Fatal("snapshot moved")
	}
	if err := r.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
