package kv_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/kv"
	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/kv/kvtest"
)

func startCluster(t *testing.T, cfg kvtest.Config) *kvtest.Cluster {
	t.Helper()
	c, err := kvtest.Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func key(i int) []byte { return []byte(fmt.Sprintf("k%04d", i)) }

func mustCommit(t *testing.T, ctx context.Context, db *kv.DB, fn func(tx *kv.Txn) error) {
	t.Helper()
	if err := db.Run(ctx, kvapi.Snapshot, fn); err != nil {
		t.Fatalf("txn failed: %v", err)
	}
}

func TestSingleRangeTxn(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 30*time.Second)
	db := c.DB(1)

	tx := db.NewTxn(kvapi.Snapshot)
	if err := tx.Put(ctx, []byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := tx.CPut(ctx, []byte("b"), []byte("2"), nil); err != nil {
		t.Fatal(err)
	}
	// Read-your-writes; invisible to others until commit.
	if v, ok, err := tx.Get(ctx, []byte("a")); err != nil || !ok || string(v) != "1" {
		t.Fatalf("own read: %q %v %v", v, ok, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// Through another gateway.
	tx2 := c.DB(2).NewTxn(kvapi.Serializable)
	kvs, err := tx2.Scan(ctx, []byte("a"), []byte("z"), 0)
	if err != nil || len(kvs) != 2 || string(kvs[1].Value) != "2" {
		t.Fatalf("scan: %v %v", kvs, err)
	}
	if err := tx2.CPut(ctx, []byte("b"), []byte("x"), []byte("wrong")); !errors.Is(err, kvapi.ErrConditionFailed) {
		t.Fatalf("want condition failed, got %v", err)
	}
	if err := tx2.CPut(ctx, []byte("b"), []byte("3"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Delete(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	rkvs, err := tx2.ReverseScan(ctx, nil, nil, 1)
	if err != nil || len(rkvs) != 1 || string(rkvs[0].Key) != "b" || string(rkvs[0].Value) != "3" {
		t.Fatalf("reverse scan: %v %v", rkvs, err)
	}
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Rolled back: old values are back.
	v, ok, err := c.DB(3).Get(ctx, []byte("b"))
	if err != nil || !ok || string(v) != "2" {
		t.Fatalf("after rollback: %q %v %v", v, ok, err)
	}
	tx3 := db.NewTxn(kvapi.Snapshot)
	if err := tx3.DeleteRange(ctx, []byte("a"), []byte("z")); err != nil {
		t.Fatal(err)
	}
	if err := tx3.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if kvs, err := db.Scan(ctx, []byte("a"), []byte("z"), 0); err != nil || len(kvs) != 0 {
		t.Fatalf("after delete range: %v %v", kvs, err)
	}
}

func TestSplitAndMultiRange(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 60*time.Second)
	db := c.DB(1)
	const n = 40
	mustCommit(t, ctx, db, func(tx *kv.Txn) error {
		for i := 0; i < n; i++ {
			if err := tx.Put(ctx, key(i), []byte(fmt.Sprint(i))); err != nil {
				return err
			}
		}
		return nil
	})
	for _, i := range []int{10, 20, 30} {
		if err := c.DB(uint64(i/10)).AdminSplit(ctx, key(i)); err != nil {
			t.Fatalf("split %d: %v", i, err)
		}
	}
	if rc, err := c.RangeCount(ctx); err != nil || rc != 4 {
		t.Fatalf("range count %d %v", rc, err)
	}
	// Node 3's cache is cold / stale; scans cross ranges, with limits.
	tx := c.DB(3).NewTxn(kvapi.Snapshot)
	kvs, err := tx.Scan(ctx, key(5), key(35), 0)
	if err != nil || len(kvs) != 30 {
		t.Fatalf("scan: %d %v", len(kvs), err)
	}
	for i, e := range kvs {
		if string(e.Key) != string(key(5+i)) {
			t.Fatalf("scan order: %q at %d", e.Key, i)
		}
	}
	kvs, err = tx.Scan(ctx, key(5), key(35), 17)
	if err != nil || len(kvs) != 17 || string(kvs[16].Key) != string(key(21)) {
		t.Fatalf("limited scan: %d %v", len(kvs), err)
	}
	kvs, err = tx.ReverseScan(ctx, key(5), key(35), 17)
	if err != nil || len(kvs) != 17 || string(kvs[0].Key) != string(key(34)) || string(kvs[16].Key) != string(key(18)) {
		t.Fatalf("reverse scan: %d %v", len(kvs), err)
	}
	// Multi-range write txn (2PC across 4 ranges) + delete range.
	for i := 0; i < n; i += 7 {
		if err := tx.Put(ctx, key(i), []byte("new")); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.DeleteRange(ctx, key(15), key(25)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	kvs, err = c.DB(2).Scan(ctx, key(0), key(n), 0)
	if err != nil || len(kvs) != 30 {
		t.Fatalf("final scan: %d %v", len(kvs), err)
	}
	if string(kvs[7].Value) != "new" || string(kvs[0].Value) != "new" {
		t.Fatalf("values: %q %q", kvs[0].Value, kvs[7].Value)
	}
}
