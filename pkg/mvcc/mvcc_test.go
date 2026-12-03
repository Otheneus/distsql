package mvcc

import (
	"errors"
	"fmt"
	"testing"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/storage"
)

func ts(w int64, l ...int32) hlc.Timestamp {
	t := hlc.Timestamp{WallTime: w}
	if len(l) > 0 {
		t.Logical = l[0]
	}
	return t
}

func newTxn(anchor string, t hlc.Timestamp) *TxnMeta {
	return &TxnMeta{ID: NewTxnID(), Key: []byte(anchor), ReadTimestamp: t, WriteTimestamp: t}
}

var noOpts = ReadOptions{}

// do runs fn against a batch and applies it atomically iff fn succeeds
// (the way a Raft apply would).
func do(t *testing.T, eng storage.Engine, fn func(rw ReadWriter) error) error {
	t.Helper()
	b := NewBatch(eng)
	if err := fn(b); err != nil {
		return err
	}
	if err := b.Commit(eng, false); err != nil {
		t.Fatal(err)
	}
	return nil
}

func mustDo(t *testing.T, eng storage.Engine, fn func(rw ReadWriter) error) {
	t.Helper()
	if err := do(t, eng, fn); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func put(t *testing.T, eng storage.Engine, key, val string, at hlc.Timestamp, txn *TxnMeta) error {
	t.Helper()
	return do(t, eng, func(rw ReadWriter) error { return Put(rw, []byte(key), []byte(val), at, txn) })
}

func mustPut(t *testing.T, eng storage.Engine, key, val string, at hlc.Timestamp, txn *TxnMeta) {
	t.Helper()
	if err := put(t, eng, key, val, at, txn); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func del(t *testing.T, eng storage.Engine, key string, at hlc.Timestamp, txn *TxnMeta) error {
	t.Helper()
	return do(t, eng, func(rw ReadWriter) error { _, err := Delete(rw, []byte(key), at, txn); return err })
}

func mustDel(t *testing.T, eng storage.Engine, key string, at hlc.Timestamp, txn *TxnMeta) {
	t.Helper()
	if err := del(t, eng, key, at, txn); err != nil {
		t.Fatalf("delete %s: %v", key, err)
	}
}

func resolveI(t *testing.T, eng storage.Engine, key string, txn *TxnMeta, st TxnStatus) bool {
	t.Helper()
	var ok bool
	mustDo(t, eng, func(rw ReadWriter) (err error) {
		ok, err = ResolveIntent(rw, []byte(key), txn, st)
		return err
	})
	return ok
}

// expectGet asserts the visible value ("" + exists=false => absent).
func expectGet(t *testing.T, r storage.Reader, key string, at hlc.Timestamp, txn *TxnMeta, want string, exists bool) GetResult {
	t.Helper()
	res, err := Get(r, []byte(key), at, txn, noOpts)
	if err != nil {
		t.Fatalf("get %s@%s: %v", key, at, err)
	}
	if res.Exists != exists || string(res.Value) != want {
		t.Fatalf("get %s@%s = %q (exists=%v), want %q (exists=%v)", key, at, res.Value, res.Exists, want, exists)
	}
	return res
}

func engineKeyCount(eng storage.Engine) int {
	n := 0
	it := eng.NewIter(nil, nil)
	defer it.Close()
	for it.First(); it.Valid(); it.Next() {
		n++
	}
	return n
}

func TestPutGetVersions(t *testing.T) {
	eng := storage.NewMemEngine()
	expectGet(t, eng, "a", ts(100), nil, "", false)
	mustPut(t, eng, "a", "v1", ts(10), nil)
	mustPut(t, eng, "a", "v2", ts(20), nil)
	mustPut(t, eng, "a", "", ts(30), nil) // empty value is a value
	mustDel(t, eng, "a", ts(40), nil)
	mustPut(t, eng, "a", "v5", ts(50), nil)
	mustPut(t, eng, "a\x00", "other", ts(15), nil)
	mustPut(t, eng, "", "emptykey", ts(15), nil)

	expectGet(t, eng, "a", ts(9), nil, "", false)
	if r := expectGet(t, eng, "a", ts(10), nil, "v1", true); r.Timestamp != ts(10) {
		t.Fatalf("ts %v", r.Timestamp)
	}
	expectGet(t, eng, "a", ts(19, 99), nil, "v1", true)
	expectGet(t, eng, "a", ts(20), nil, "v2", true)
	if r := expectGet(t, eng, "a", ts(35), nil, "", true); r.Value == nil {
		t.Fatal("empty value must be non-nil")
	}
	expectGet(t, eng, "a", ts(45), nil, "", false)
	expectGet(t, eng, "a", hlc.MaxTimestamp, nil, "v5", true)
	expectGet(t, eng, "a\x00", ts(45), nil, "other", true)
	expectGet(t, eng, "", ts(45), nil, "emptykey", true)

	res, err := Get(eng, []byte("a"), ts(45), nil, ReadOptions{Tombstones: true})
	if err != nil || res.Exists || !res.Tombstone || res.Timestamp != ts(40) {
		t.Fatalf("tombstone read: %+v %v", res, err)
	}
	// Reads work through snapshots too.
	snap := eng.NewSnapshot()
	defer snap.Close()
	mustPut(t, eng, "a", "v6", ts(60), nil)
	expectGet(t, snap, "a", hlc.MaxTimestamp, nil, "v5", true)
	expectGet(t, eng, "a", hlc.MaxTimestamp, nil, "v6", true)
}

func TestNonTxnWriteConflicts(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "v1", ts(10), nil)
	for _, at := range []hlc.Timestamp{ts(5), ts(10)} {
		err := put(t, eng, "a", "x", at, nil)
		var wto *WriteTooOldError
		if !errors.As(err, &wto) || wto.ActualTimestamp != ts(10, 1) || wto.ExistingTS != ts(10) || wto.Timestamp != at {
			t.Fatalf("at %v: %v", at, err)
		}
	}
	expectGet(t, eng, "a", ts(100), nil, "v1", true)
	if engineKeyCount(eng) != 1 {
		t.Fatal("failed write left data behind")
	}
	txn := newTxn("a", ts(20))
	mustPut(t, eng, "a", "intent", ts(0), txn)
	var wie *WriteIntentError
	if err := put(t, eng, "a", "x", ts(30), nil); !errors.As(err, &wie) || wie.Intents[0].Txn.ID != txn.ID {
		t.Fatalf("%v", err)
	}
	if err := put(t, eng, "z", "x", hlc.Timestamp{}, nil); err == nil {
		t.Fatal("zero timestamp write must fail")
	}
}

func TestIntentVisibility(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "committed", ts(10), nil)
	t1 := newTxn("a", ts(20))
	t1.Sequence = 1
	mustPut(t, eng, "a", "intent", ts(0), t1)

	// Own read sees the intent, even at a read timestamp below it.
	if r := expectGet(t, eng, "a", ts(20), t1, "intent", true); r.Timestamp != ts(20) {
		t.Fatalf("ts %v", r.Timestamp)
	}
	expectGet(t, eng, "a", ts(15), t1, "intent", true)

	// Readers below the intent do not care.
	expectGet(t, eng, "a", ts(19, 5), nil, "committed", true)
	t2 := newTxn("b", ts(15))
	expectGet(t, eng, "a", ts(15), t2, "committed", true)

	// Readers at or above the intent conflict and learn who holds it.
	for _, rd := range []*TxnMeta{nil, newTxn("b", ts(20)), newTxn("b", ts(30))} {
		at := ts(30)
		if rd != nil {
			at = rd.ReadTimestamp
		}
		_, err := Get(eng, []byte("a"), at, rd, noOpts)
		var wie *WriteIntentError
		if !errors.As(err, &wie) || len(wie.Intents) != 1 {
			t.Fatalf("expected WriteIntentError, got %v", err)
		}
		in := wie.Intents[0]
		if string(in.Key) != "a" || in.Txn.ID != t1.ID || in.Txn.WriteTimestamp != ts(20) || string(in.Txn.Key) != "a" || in.Txn.Sequence != 1 {
			t.Fatalf("bad intent: %+v", in)
		}
	}

	// Inconsistent reads skip the intent and report it.
	res, err := Get(eng, []byte("a"), ts(30), nil, ReadOptions{Inconsistent: true})
	if err != nil || string(res.Value) != "committed" || res.Intent == nil || res.Intent.Txn.ID != t1.ID {
		t.Fatalf("%+v %v", res, err)
	}

	// Writers always conflict, whatever their timestamp.
	for _, w := range []*TxnMeta{newTxn("b", ts(5)), newTxn("b", ts(50))} {
		var wie *WriteIntentError
		if err := put(t, eng, "a", "x", ts(0), w); !errors.As(err, &wie) || wie.Intents[0].Txn.ID != t1.ID {
			t.Fatalf("%v", err)
		}
		if err := del(t, eng, "a", ts(0), w); !errors.As(err, &wie) {
			t.Fatalf("%v", err)
		}
	}
	in, err := GetIntent(eng, []byte("a"))
	if err != nil || in == nil || in.Txn.ID != t1.ID {
		t.Fatalf("%v %v", in, err)
	}
	if in, _ := GetIntent(eng, []byte("nope")); in != nil {
		t.Fatal("phantom intent")
	}

	// An intent that deletes: own read sees the deletion.
	t3 := newTxn("d", ts(20))
	mustPut(t, eng, "d", "v", ts(10), nil)
	mustDel(t, eng, "d", ts(0), t3)
	expectGet(t, eng, "d", ts(20), t3, "", false)
	expectGet(t, eng, "d", ts(19), nil, "v", true)
}

func TestSequenceNumbers(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "base", ts(5), nil)
	txn := newTxn("a", ts(10))
	at := func(seq int32) *TxnMeta { c := *txn; c.Sequence = seq; return &c }

	mustPut(t, eng, "a", "s1", ts(0), at(1))
	mustPut(t, eng, "a", "s3", ts(0), at(3))
	mustDel(t, eng, "a", ts(0), at(5))
	mustPut(t, eng, "a", "s7", ts(0), at(7))

	expectGet(t, eng, "a", ts(10), at(0), "base", true) // before the first write
	expectGet(t, eng, "a", ts(10), at(1), "s1", true)
	expectGet(t, eng, "a", ts(10), at(2), "s1", true)
	expectGet(t, eng, "a", ts(10), at(3), "s3", true)
	expectGet(t, eng, "a", ts(10), at(4), "s3", true)
	expectGet(t, eng, "a", ts(10), at(5), "", false)
	expectGet(t, eng, "a", ts(10), at(6), "", false)
	expectGet(t, eng, "a", ts(10), at(7), "s7", true)
	expectGet(t, eng, "a", ts(10), at(99), "s7", true)

	// Replaying an already-applied write (same or lower seq) is a no-op.
	mustPut(t, eng, "a", "replayed", ts(0), at(3))
	mustPut(t, eng, "a", "replayed", ts(0), at(7))
	expectGet(t, eng, "a", ts(10), at(99), "s7", true)

	// Only one version + meta is kept for the intent.
	if n := engineKeyCount(eng); n != 3 {
		t.Fatalf("engine has %d keys, want 3 (base, meta, provisional)", n)
	}

	// Several writes of one txn inside a single batch (one Raft command).
	t2 := newTxn("b", ts(10))
	mustDo(t, eng, func(rw ReadWriter) error {
		for i := int32(1); i <= 4; i++ {
			t2.Sequence = i
			if err := Put(rw, []byte("b"), []byte(fmt.Sprint("b", i)), ts(0), t2); err != nil {
				return err
			}
			if res, err := Get(rw, []byte("b"), ts(10), t2, noOpts); err != nil || string(res.Value) != fmt.Sprint("b", i) {
				return fmt.Errorf("read-your-writes in batch: %q %v", res.Value, err)
			}
		}
		return nil
	})
	expectGet(t, eng, "b", ts(10), t2, "b4", true)
	t2.Sequence = 2
	expectGet(t, eng, "b", ts(10), t2, "b2", true)

	// Commit keeps only the final value.
	t2.Sequence = 4
	resolveI(t, eng, "b", t2, Committed)
	expectGet(t, eng, "b", ts(10), nil, "b4", true)
}

func TestEpochs(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "base", ts(5), nil)
	txn := newTxn("a", ts(10))
	txn.Sequence = 1
	mustPut(t, eng, "a", "e0", ts(0), txn)
	mustPut(t, eng, "b", "e0", ts(0), txn)

	// Restart at a higher epoch: old intents are invisible to the txn...
	e1 := *txn
	e1.Epoch, e1.Sequence = 1, 0
	e1.ReadTimestamp, e1.WriteTimestamp = ts(12), ts(12)
	expectGet(t, eng, "a", ts(12), &e1, "base", true)
	expectGet(t, eng, "b", ts(12), &e1, "", false)
	// ...but still block everyone else.
	var wie *WriteIntentError
	if _, err := Get(eng, []byte("a"), ts(12), nil, noOpts); !errors.As(err, &wie) {
		t.Fatalf("%v", err)
	}

	// CPut at the new epoch evaluates against the committed value, and
	// replaces the old intent (even at a low sequence number).
	e1.Sequence = 1
	err := do(t, eng, func(rw ReadWriter) error {
		return ConditionalPut(rw, []byte("a"), []byte("e1"), []byte("e0"), ts(0), &e1)
	})
	var cfe *ConditionFailedError
	if !errors.As(err, &cfe) || string(cfe.ActualValue) != "base" {
		t.Fatalf("%v", err)
	}
	mustDo(t, eng, func(rw ReadWriter) error {
		return ConditionalPut(rw, []byte("a"), []byte("e1"), []byte("base"), ts(0), &e1)
	})
	expectGet(t, eng, "a", ts(12), &e1, "e1", true)
	in, _ := GetIntent(eng, []byte("a"))
	if in.Txn.Epoch != 1 || in.Txn.WriteTimestamp != ts(12) {
		t.Fatalf("%+v", in)
	}
	if n := engineKeyCount(eng); n != 5 { // a: base, meta, prov; b: meta, prov
		t.Fatalf("%d keys", n)
	}
	// Writes from the stale epoch are rejected.
	txn.Sequence = 9
	if err := put(t, eng, "a", "stale", ts(0), txn); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("%v", err)
	}

	// Commit at epoch 1: the epoch-1 intent commits, the epoch-0 intent
	// on b (not rewritten after the restart) is dropped.
	if !resolveI(t, eng, "a", &e1, Committed) || !resolveI(t, eng, "b", &e1, Committed) {
		t.Fatal("resolve")
	}
	expectGet(t, eng, "a", ts(100), nil, "e1", true)
	expectGet(t, eng, "b", ts(100), nil, "", false)
	if n := engineKeyCount(eng); n != 2 {
		t.Fatalf("%d keys", n)
	}
}

func TestWriteTooOld(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "v", ts(20), nil)

	// Txn below the committed version.
	txn := newTxn("a", ts(10))
	err := put(t, eng, "a", "x", ts(0), txn)
	var wto *WriteTooOldError
	if !errors.As(err, &wto) || wto.ActualTimestamp != ts(20, 1) || string(wto.Key) != "a" {
		t.Fatalf("%v", err)
	}
	if in, _ := GetIntent(eng, []byte("a")); in != nil {
		t.Fatal("WriteTooOld must not leave an intent")
	}
	// Same timestamp as the committed version: still too old.
	txn = newTxn("a", ts(20))
	if err := put(t, eng, "a", "x", ts(0), txn); !errors.As(err, &wto) || wto.ActualTimestamp != ts(20, 1) {
		t.Fatalf("%v", err)
	}
	// Write timestamp pushed above the version, but the snapshot was
	// taken below it: still a conflict (first committer wins), and the
	// push target never goes below the txn's own write timestamp.
	txn = newTxn("a", ts(10))
	txn.WriteTimestamp = ts(30)
	if err := put(t, eng, "a", "x", ts(0), txn); !errors.As(err, &wto) || wto.ActualTimestamp != ts(30) || wto.ExistingTS != ts(20) {
		t.Fatalf("%v", err)
	}
	for _, f := range []func(rw ReadWriter) error{
		func(rw ReadWriter) error { _, err := Delete(rw, []byte("a"), ts(0), txn); return err },
		func(rw ReadWriter) error {
			return ConditionalPut(rw, []byte("a"), []byte("x"), []byte("nomatch"), ts(0), txn)
		},
	} {
		if err := do(t, eng, f); !errors.As(err, &wto) {
			t.Fatalf("conflict check must precede the operation: %v", err)
		}
	}
	// After restarting above the version the write goes through.
	txn = newTxn("a", ts(20, 1))
	mustPut(t, eng, "a", "x", ts(0), txn)
	// A tombstone is a committed version too.
	mustDel(t, eng, "b", ts(20), nil)
	if err := put(t, eng, "b", "x", ts(0), newTxn("b", ts(10))); !errors.As(err, &wto) {
		t.Fatalf("%v", err)
	}
}

// Lost update: T1 and T2 both read x=10 and write x+1. Under SI the
// second committer must not silently overwrite the first.
func TestSILostUpdatePrevented(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "x", "10", ts(1), nil)
	t1, t2 := newTxn("x", ts(10)), newTxn("x", ts(11))
	expectGet(t, eng, "x", t1.ReadTimestamp, t1, "10", true)
	expectGet(t, eng, "x", t2.ReadTimestamp, t2, "10", true)

	t1.Sequence++
	mustPut(t, eng, "x", "11", ts(0), t1)
	// While T1's intent is there T2 blocks on it.
	t2.Sequence++
	var wie *WriteIntentError
	if err := put(t, eng, "x", "11", ts(0), t2); !errors.As(err, &wie) {
		t.Fatalf("%v", err)
	}
	// T1 commits at 12 (pushed above T2's snapshot).
	t1.WriteTimestamp = ts(12)
	resolveI(t, eng, "x", t1, Committed)
	// T2's retry of the write now hits the newer committed version.
	var wto *WriteTooOldError
	if err := put(t, eng, "x", "11", ts(0), t2); !errors.As(err, &wto) || wto.ActualTimestamp != ts(12, 1) {
		t.Fatalf("%v", err)
	}
	// T2 restarts at the pushed timestamp, re-reads, and increments correctly.
	t2b := newTxn("x", wto.ActualTimestamp)
	expectGet(t, eng, "x", t2b.ReadTimestamp, t2b, "11", true)
	t2b.Sequence++
	mustPut(t, eng, "x", "12", ts(0), t2b)
	resolveI(t, eng, "x", t2b, Committed)
	expectGet(t, eng, "x", ts(100), nil, "12", true)

	// Same anomaly when T1 commits entirely before T2's first write.
	mustPut(t, eng, "y", "10", ts(1), nil)
	a, b := newTxn("y", ts(20)), newTxn("y", ts(21))
	expectGet(t, eng, "y", ts(21), b, "10", true)
	mustPut(t, eng, "y", "11", ts(0), a)
	a.WriteTimestamp = ts(25)
	resolveI(t, eng, "y", a, Committed)
	if err := put(t, eng, "y", "11", ts(0), b); !errors.As(err, &wto) || wto.ActualTimestamp != ts(25, 1) {
		t.Fatalf("%v", err)
	}
}

// Write skew: T1 reads y and writes x, T2 reads x and writes y. SI
// allows both to commit (the anomaly serializable isolation prevents);
// Refresh detects it for serializable txns.
func TestSIWriteSkewAllowed(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "x", "1", ts(1), nil)
	mustPut(t, eng, "y", "1", ts(1), nil)
	t1, t2 := newTxn("x", ts(10)), newTxn("y", ts(11))
	expectGet(t, eng, "y", t1.ReadTimestamp, t1, "1", true)
	expectGet(t, eng, "x", t2.ReadTimestamp, t2, "1", true)
	t1.Sequence++
	t2.Sequence++
	mustPut(t, eng, "x", "0", ts(0), t1)
	mustPut(t, eng, "y", "0", ts(0), t2)
	// T1 still reads its snapshot of y (T2's intent is above T1's read
	// timestamp). T1 commits at a timestamp above T2's snapshot.
	expectGet(t, eng, "y", t1.ReadTimestamp, t1, "1", true)
	t1.WriteTimestamp = ts(12)
	resolveI(t, eng, "x", t1, Committed)
	expectGet(t, eng, "x", t2.ReadTimestamp, t2, "1", true)
	t2.WriteTimestamp = ts(13)
	resolveI(t, eng, "y", t2, Committed)
	// Both committed: neither saw the other's write.
	expectGet(t, eng, "x", ts(100), nil, "0", true)
	expectGet(t, eng, "y", ts(100), nil, "0", true)

	// A serializable T2 would have had to refresh its read of x from 11
	// to its commit timestamp 13, which fails because of T1's write at 12.
	err := Refresh(eng, []byte("x"), KeyNext([]byte("x")), ts(11), ts(13), t2.ID)
	var rfe *RefreshFailedError
	if !errors.As(err, &rfe) || rfe.Timestamp != ts(12) || string(rfe.Key) != "x" {
		t.Fatalf("%v", err)
	}
	// T1's refresh of y from 10 to 12 succeeds (T2 committed at 13).
	if err := Refresh(eng, []byte("y"), KeyNext([]byte("y")), ts(10), ts(12), t1.ID); err != nil {
		t.Fatal(err)
	}
}

func TestRefresh(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "1", ts(10), nil)
	mustPut(t, eng, "c", "1", ts(30), nil)
	me, other := newTxn("b", ts(20)), newTxn("d", ts(25))
	mustPut(t, eng, "b", "mine", ts(0), me)
	mustPut(t, eng, "d", "theirs", ts(0), other)
	var rfe *RefreshFailedError
	if err := Refresh(eng, nil, []byte("c"), ts(10), ts(40), me.ID); err != nil { // own intent ignored
		t.Fatal(err)
	}
	if err := Refresh(eng, nil, []byte("c"), ts(9), ts(40), me.ID); !errors.As(err, &rfe) || string(rfe.Key) != "a" {
		t.Fatalf("%v", err)
	}
	if err := Refresh(eng, nil, []byte("d"), ts(20), ts(29), me.ID); err != nil { // c@30 is above `to`
		t.Fatal(err)
	}
	if err := Refresh(eng, nil, []byte("d"), ts(20), ts(30), me.ID); !errors.As(err, &rfe) || string(rfe.Key) != "c" {
		t.Fatalf("%v", err)
	}
	if err := Refresh(eng, []byte("d"), nil, ts(20), ts(24), me.ID); err != nil { // foreign intent above `to`
		t.Fatal(err)
	}
	if err := Refresh(eng, []byte("d"), nil, ts(20), ts(25), me.ID); !errors.As(err, &rfe) || !rfe.Intent {
		t.Fatalf("%v", err)
	}
}

func TestUncertainty(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "old", ts(10), nil)
	mustPut(t, eng, "a", "new", ts(20), nil)
	get := func(at, limit hlc.Timestamp, txn *TxnMeta) (GetResult, error) {
		return Get(eng, []byte("a"), at, txn, ReadOptions{GlobalUncertaintyLimit: limit})
	}
	var ue *ReadWithinUncertaintyIntervalError
	// Value inside (readTS, limit]: uncertain.
	for _, limit := range []hlc.Timestamp{ts(20), ts(25), hlc.MaxTimestamp} {
		_, err := get(ts(15), limit, nil)
		if !errors.As(err, &ue) || ue.ValueTimestamp != ts(20) || ue.ReadTimestamp != ts(15) || ue.GlobalUncertaintyLimit != limit || string(ue.Key) != "a" {
			t.Fatalf("limit %v: %v", limit, err)
		}
	}
	// Value above the limit: certainly in the future, ignore it.
	if res, err := get(ts(15), ts(19, 9), nil); err != nil || string(res.Value) != "old" {
		t.Fatalf("%+v %v", res, err)
	}
	// Value at or below the read timestamp: no uncertainty.
	if res, err := get(ts(20), ts(30), nil); err != nil || string(res.Value) != "new" {
		t.Fatalf("%+v %v", res, err)
	}
	// No limit: plain read.
	if res, err := get(ts(15), ts(0), nil); err != nil || string(res.Value) != "old" {
		t.Fatalf("%+v %v", res, err)
	}
	// Several versions in the window: the newest one is reported so one
	// restart suffices.
	mustPut(t, eng, "a", "newer", ts(22), nil)
	if _, err := get(ts(15), ts(25), nil); !errors.As(err, &ue) || ue.ValueTimestamp != ts(22) {
		t.Fatalf("%v", err)
	}
	if _, err := get(ts(15), ts(21), nil); !errors.As(err, &ue) || ue.ValueTimestamp != ts(20) {
		t.Fatalf("%v", err)
	}
	// A key first created inside the window is uncertain as well; so is
	// a deletion.
	mustPut(t, eng, "b", "born", ts(18), nil)
	if _, err := Get(eng, []byte("b"), ts(15), nil, ReadOptions{GlobalUncertaintyLimit: ts(25)}); !errors.As(err, &ue) {
		t.Fatalf("%v", err)
	}
	mustDel(t, eng, "b", ts(19), nil)
	if _, err := Get(eng, []byte("b"), ts(18), nil, ReadOptions{GlobalUncertaintyLimit: ts(25)}); !errors.As(err, &ue) || ue.ValueTimestamp != ts(19) {
		t.Fatalf("%v", err)
	}
	// A foreign intent inside the window blocks (it may commit there).
	other := newTxn("c", ts(18))
	mustPut(t, eng, "c", "x", ts(0), other)
	var wie *WriteIntentError
	if _, err := Get(eng, []byte("c"), ts(15), nil, ReadOptions{GlobalUncertaintyLimit: ts(25)}); !errors.As(err, &wie) {
		t.Fatalf("%v", err)
	}
	if res, err := Get(eng, []byte("c"), ts(15), nil, ReadOptions{GlobalUncertaintyLimit: ts(17)}); err != nil || res.Exists {
		t.Fatalf("%+v %v", res, err)
	}
	// The txn's own intent is never uncertain; committed versions under
	// an invisible own intent still are.
	expectGet(t, eng, "c", ts(15), other, "x", true)
	me := newTxn("a", ts(22))
	me.WriteTimestamp, me.Sequence = ts(40), 5
	mustPut(t, eng, "a", "mine", ts(0), me)
	if res, err := get(ts(15), ts(25), me); err != nil || string(res.Value) != "mine" {
		t.Fatalf("%+v %v", res, err)
	}
	me.Sequence = 1 // before its write
	if _, err := get(ts(15), ts(25), me); !errors.As(err, &ue) || ue.ValueTimestamp != ts(22) {
		t.Fatalf("%v", err)
	}
	if res, err := get(ts(22), ts(60), me); err != nil || string(res.Value) != "newer" {
		t.Fatalf("%+v %v", res, err)
	}
	// Scans apply the same rule.
	if _, err := Scan(eng, []byte("b"), []byte("c"), ts(15), nil, ReadOptions{GlobalUncertaintyLimit: ts(25)}); !errors.As(err, &ue) || string(ue.Key) != "b" {
		t.Fatalf("%v", err)
	}
}

func TestResolveCommit(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "old", ts(5), nil)
	txn := newTxn("a", ts(10))
	txn.Sequence = 1
	mustPut(t, eng, "a", "new", ts(0), txn)
	mustPut(t, eng, "b", "new", ts(0), txn)

	// Commit "a" at the intent timestamp, "b" at a pushed timestamp.
	if !resolveI(t, eng, "a", txn, Committed) {
		t.Fatal("not resolved")
	}
	if r := expectGet(t, eng, "a", ts(10), nil, "new", true); r.Timestamp != ts(10) {
		t.Fatalf("%v", r.Timestamp)
	}
	expectGet(t, eng, "a", ts(9), nil, "old", true)

	pushed := *txn
	pushed.WriteTimestamp = ts(30)
	if !resolveI(t, eng, "b", &pushed, Committed) {
		t.Fatal("not resolved")
	}
	expectGet(t, eng, "b", ts(29, 99), nil, "", false) // not visible below the commit ts
	if r := expectGet(t, eng, "b", ts(30), nil, "new", true); r.Timestamp != ts(30) {
		t.Fatalf("%v", r.Timestamp)
	}
	if in, _ := GetIntent(eng, []byte("b")); in != nil {
		t.Fatal("intent left")
	}
	if n := engineKeyCount(eng); n != 3 { // a@5, a@10, b@30: b's version at 10 is gone
		t.Fatalf("%d keys", n)
	}
	// Idempotent; and resolutions do not touch other txns' intents.
	if resolveI(t, eng, "b", &pushed, Committed) || resolveI(t, eng, "zzz", txn, Aborted) {
		t.Fatal("resolve of missing intent reported work")
	}
	t2 := newTxn("c", ts(40))
	mustPut(t, eng, "c", "t2", ts(0), t2)
	if resolveI(t, eng, "c", txn, Aborted) {
		t.Fatal("resolved another txn's intent")
	}
	expectGet(t, eng, "c", ts(40), t2, "t2", true)
	// A snapshot taken before the pushed commit conflicts with it.
	var wto *WriteTooOldError
	if err := put(t, eng, "b", "x", ts(0), newTxn("b", ts(20))); !errors.As(err, &wto) || wto.ActualTimestamp != ts(30, 1) {
		t.Fatalf("%v", err)
	}
	// A committed deletion intent becomes a tombstone.
	t3 := newTxn("a", ts(50))
	mustDel(t, eng, "a", ts(0), t3)
	resolveI(t, eng, "a", t3, Committed)
	expectGet(t, eng, "a", ts(60), nil, "", false)
	expectGet(t, eng, "a", ts(49), nil, "new", true)
}

func TestResolveAbort(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "a", "old", ts(5), nil)
	before := engineKeyCount(eng)
	txn := newTxn("a", ts(10))
	for i, k := range []string{"a", "b", "c"} {
		txn.Sequence = int32(2*i + 1)
		mustPut(t, eng, k, "v1", ts(0), txn)
		txn.Sequence++
		mustPut(t, eng, k, "v2", ts(0), txn)
	}
	for _, k := range []string{"a", "b", "c"} {
		if !resolveI(t, eng, k, txn, Aborted) {
			t.Fatal("not resolved")
		}
	}
	if n := engineKeyCount(eng); n != before {
		t.Fatalf("abort left %d engine keys, want %d", n, before)
	}
	expectGet(t, eng, "a", ts(100), nil, "old", true)
	expectGet(t, eng, "b", ts(100), nil, "", false)
	// The key is writable again by anyone.
	mustPut(t, eng, "a", "next", ts(0), newTxn("a", ts(6)))
}

func TestResolvePendingPush(t *testing.T) {
	eng := storage.NewMemEngine()
	txn := newTxn("a", ts(10))
	txn.Sequence = 1
	mustPut(t, eng, "a", "v", ts(0), txn)
	reader := ts(15)
	var wie *WriteIntentError
	if _, err := Get(eng, []byte("a"), reader, nil, noOpts); !errors.As(err, &wie) {
		t.Fatalf("%v", err)
	}
	// The reader pushes the txn's timestamp above its own and moves the intent.
	pushed := wie.Intents[0].Txn
	pushed.WriteTimestamp = reader.Next()
	if !resolveI(t, eng, "a", &pushed, Pending) {
		t.Fatal("push did nothing")
	}
	expectGet(t, eng, "a", reader, nil, "", false)
	in, _ := GetIntent(eng, []byte("a"))
	if in == nil || in.Txn.WriteTimestamp != ts(15, 1) || in.Txn.Sequence != 1 {
		t.Fatalf("%+v", in)
	}
	// Pushing backwards is a no-op.
	back := pushed
	back.WriteTimestamp = ts(12)
	if resolveI(t, eng, "a", &back, Pending) {
		t.Fatal("moved intent backwards")
	}
	// The owner still sees and can rewrite its intent; a rewrite with a
	// stale (un-pushed) write timestamp keeps the pushed position.
	expectGet(t, eng, "a", ts(10), txn, "v", true)
	txn.Sequence = 2
	mustPut(t, eng, "a", "v2", ts(0), txn)
	in, _ = GetIntent(eng, []byte("a"))
	if in.Txn.WriteTimestamp != ts(15, 1) {
		t.Fatalf("rewrite regressed intent to %v", in.Txn.WriteTimestamp)
	}
	if n := engineKeyCount(eng); n != 2 {
		t.Fatalf("%d keys", n)
	}
	// Committing with a stale commit timestamp never goes below the intent.
	resolveI(t, eng, "a", txn, Committed)
	if r := expectGet(t, eng, "a", ts(100), nil, "v2", true); r.Timestamp != ts(15, 1) {
		t.Fatalf("%v", r.Timestamp)
	}
}

func TestResolveIntentRange(t *testing.T) {
	eng := storage.NewMemEngine()
	t1, t2 := newTxn("k00", ts(10)), newTxn("k01", ts(10))
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("k%02d", i)
		mustPut(t, eng, k, "old", ts(5), nil)
		switch i % 3 {
		case 0:
			mustPut(t, eng, k, "t1", ts(0), t1)
		case 1:
			mustPut(t, eng, k, "t2", ts(0), t2)
		}
	}
	commit := *t1
	commit.WriteTimestamp = ts(20)
	// Paginated: 7 intents of t1 (k00,k03,...,k18), three at a time.
	var lo []byte
	total, pages := 0, 0
	for {
		var n int
		var resume []byte
		mustDo(t, eng, func(rw ReadWriter) (err error) {
			n, resume, err = ResolveIntentRange(rw, lo, nil, &commit, Committed, 3)
			return err
		})
		total += n
		pages++
		if resume == nil {
			break
		}
		lo = resume
	}
	if total != 7 || pages != 3 {
		t.Fatalf("resolved %d in %d pages", total, pages)
	}
	// Abort t2 only within [k05, k12): k07, k10.
	var n int
	mustDo(t, eng, func(rw ReadWriter) (err error) {
		n, _, err = ResolveIntentRange(rw, []byte("k05"), []byte("k12"), t2, Aborted, 0)
		return err
	})
	if n != 2 {
		t.Fatalf("aborted %d", n)
	}
	ins, err := ScanIntents(eng, nil, nil, 0)
	if err != nil || len(ins) != 5 { // k01,k04,k13,k16,k19
		t.Fatalf("%d intents left, %v", len(ins), err)
	}
	for _, in := range ins {
		if in.Txn.ID != t2.ID {
			t.Fatal("t1 intent left")
		}
	}
	res, err := Scan(eng, nil, nil, ts(30), nil, ReadOptions{Inconsistent: true})
	if err != nil || len(res.KVs) != 20 || len(res.Intents) != 5 {
		t.Fatalf("%d kvs %d intents %v", len(res.KVs), len(res.Intents), err)
	}
	for i, kv := range res.KVs {
		want, wantTS := "old", ts(5)
		if i%3 == 0 {
			want, wantTS = "t1", ts(20)
		}
		if string(kv.Value) != want || kv.Timestamp != wantTS {
			t.Fatalf("%s = %s@%v", kv.Key, kv.Value, kv.Timestamp)
		}
	}
}
