package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/storage"
)

func TestConditionalPut(t *testing.T) {
	eng := storage.NewMemEngine()
	cput := func(key, val string, exp []byte, at hlc.Timestamp, txn *TxnMeta) error {
		return do(t, eng, func(rw ReadWriter) error { return ConditionalPut(rw, []byte(key), []byte(val), exp, at, txn) })
	}
	var cfe *ConditionFailedError
	if err := cput("a", "v1", []byte("x"), ts(10), nil); !errors.As(err, &cfe) || cfe.Exists {
		t.Fatalf("%v", err)
	}
	if err := cput("a", "v1", nil, ts(10), nil); err != nil {
		t.Fatal(err)
	}
	if err := cput("a", "v2", nil, ts(20), nil); !errors.As(err, &cfe) || !cfe.Exists || string(cfe.ActualValue) != "v1" {
		t.Fatalf("%v", err)
	}
	if err := cput("a", "v2", []byte("v1"), ts(20), nil); err != nil {
		t.Fatal(err)
	}
	// Deleted counts as absent; an empty value is not absent.
	mustDel(t, eng, "a", ts(30), nil)
	if err := cput("a", "", nil, ts(40), nil); err != nil {
		t.Fatal(err)
	}
	if err := cput("a", "v", nil, ts(50), nil); !errors.As(err, &cfe) || !cfe.Exists {
		t.Fatalf("%v", err)
	}
	if err := cput("a", "v", []byte{}, ts(50), nil); err != nil {
		t.Fatal(err)
	}
	// Transactional: the condition sees the txn's own intent.
	txn := newTxn("u", ts(60))
	txn.Sequence = 1
	if err := cput("u", "one", nil, ts(0), txn); err != nil {
		t.Fatal(err)
	}
	txn.Sequence = 2
	if err := cput("u", "two", nil, ts(0), txn); !errors.As(err, &cfe) || string(cfe.ActualValue) != "one" {
		t.Fatalf("%v", err)
	}
	if err := cput("u", "two", []byte("one"), ts(0), txn); err != nil {
		t.Fatal(err)
	}
	// Unique-index style race: another txn's CPut blocks on the intent,
	// then fails the condition once the first commits; or gets
	// WriteTooOld if its snapshot predates the commit.
	t2 := newTxn("u", ts(70))
	var wie *WriteIntentError
	if err := cput("u", "dup", nil, ts(0), t2); !errors.As(err, &wie) {
		t.Fatalf("%v", err)
	}
	resolveI(t, eng, "u", txn, Committed)
	if err := cput("u", "dup", nil, ts(0), t2); !errors.As(err, &cfe) || string(cfe.ActualValue) != "two" {
		t.Fatalf("%v", err)
	}
	var wto *WriteTooOldError
	if err := cput("u", "dup", nil, ts(0), newTxn("u", ts(55))); !errors.As(err, &wto) {
		t.Fatalf("%v", err)
	}
	// A failed condition writes nothing.
	if in, _ := GetIntent(eng, []byte("u")); in != nil {
		t.Fatal("failed CPut left an intent")
	}
}

func TestDeleteRange(t *testing.T) {
	eng := storage.NewMemEngine()
	for i := 0; i < 10; i++ {
		mustPut(t, eng, fmt.Sprintf("k%d", i), "v", ts(10), nil)
	}
	mustDel(t, eng, "k3", ts(11), nil)
	txn := newTxn("k2", ts(20))
	txn.Sequence = 1
	mustPut(t, eng, "k2x", "own", ts(0), txn) // own uncommitted key inside the span
	txn.Sequence = 2
	var deleted [][]byte
	mustDo(t, eng, func(rw ReadWriter) (err error) {
		deleted, _, err = DeleteRange(rw, []byte("k2"), []byte("k6"), ts(0), txn, 0)
		return err
	})
	if got := fmt.Sprintf("%s", deleted); got != "[k2 k2x k4 k5]" {
		t.Fatalf("deleted %s", got)
	}
	res, err := Scan(eng, nil, nil, ts(20), txn, noOpts)
	if err != nil || len(res.KVs) != 6 {
		t.Fatalf("%d %v", len(res.KVs), err)
	}
	// Before the delete (lower sequence) the txn still sees everything.
	old := *txn
	old.Sequence = 1
	if res, _ := Scan(eng, nil, nil, ts(20), &old, noOpts); len(res.KVs) != 10 {
		t.Fatalf("%d", len(res.KVs))
	}
	// Others below the txn are unaffected; at/above they conflict on
	// each of the 4 intents.
	if res, _ := Scan(eng, nil, nil, ts(19), nil, noOpts); len(res.KVs) != 9 {
		t.Fatalf("%d", len(res.KVs))
	}
	var wie *WriteIntentError
	if _, err := Scan(eng, nil, nil, ts(20), nil, noOpts); !errors.As(err, &wie) || len(wie.Intents) != 4 {
		t.Fatalf("%v", err)
	}
	mustDo(t, eng, func(rw ReadWriter) error {
		_, _, err := ResolveIntentRange(rw, nil, nil, txn, Committed, 0)
		return err
	})
	if res, _ := Scan(eng, nil, nil, ts(20), nil, noOpts); len(res.KVs) != 6 {
		t.Fatalf("%d", len(res.KVs))
	}

	// Limits and resume.
	t2 := newTxn("k0", ts(30))
	var resume []byte
	mustDo(t, eng, func(rw ReadWriter) (err error) {
		deleted, resume, err = DeleteRange(rw, nil, nil, ts(0), t2, 2)
		return err
	})
	if got := fmt.Sprintf("%s %s", deleted, resume); got != "[k0 k1] k2" {
		t.Fatal(got)
	}
	// Conflicts abort the whole batch.
	t3 := newTxn("k6", ts(40))
	if err := do(t, eng, func(rw ReadWriter) error {
		_, _, err := DeleteRange(rw, nil, nil, ts(0), t3, 0)
		return err
	}); !errors.As(err, &wie) || len(wie.Intents) != 2 {
		t.Fatalf("%v", err)
	}
	if ins, _ := ScanIntents(eng, nil, nil, 0); len(ins) != 2 {
		t.Fatalf("failed DeleteRange leaked intents: %d", len(ins))
	}
	// Non-transactional.
	mustDo(t, eng, func(rw ReadWriter) error {
		_, _, err := DeleteRange(rw, []byte("k6"), nil, ts(50), nil, 0)
		return err
	})
	if res, _ := Scan(eng, []byte("k6"), nil, ts(50), nil, noOpts); len(res.KVs) != 0 {
		t.Fatalf("%d", len(res.KVs))
	}
}

func TestScanBasics(t *testing.T) {
	eng := storage.NewMemEngine()
	for i := 0; i < 6; i++ {
		mustPut(t, eng, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i), ts(10), nil)
	}
	mustDel(t, eng, "k2", ts(20), nil)
	mustPut(t, eng, "k4", "v4b", ts(20), nil)
	keys := func(res ScanResult) string {
		var b bytes.Buffer
		for _, kv := range res.KVs {
			fmt.Fprintf(&b, "%s=%s ", kv.Key, kv.Value)
		}
		return b.String()
	}
	check := func(res ScanResult, err error, want string) {
		t.Helper()
		if err != nil || keys(res) != want {
			t.Fatalf("got %q (%v), want %q", keys(res), err, want)
		}
	}
	res, err := Scan(eng, nil, nil, ts(15), nil, noOpts)
	check(res, err, "k0=v0 k1=v1 k2=v2 k3=v3 k4=v4 k5=v5 ")
	res, err = Scan(eng, nil, nil, ts(25), nil, noOpts)
	check(res, err, "k0=v0 k1=v1 k3=v3 k4=v4b k5=v5 ")
	res, err = Scan(eng, []byte("k1"), []byte("k4"), ts(25), nil, noOpts)
	check(res, err, "k1=v1 k3=v3 ")
	res, err = ReverseScan(eng, []byte("k1"), []byte("k4"), ts(25), nil, noOpts)
	check(res, err, "k3=v3 k1=v1 ")
	res, err = Scan(eng, nil, nil, ts(5), nil, noOpts)
	check(res, err, "")
	res, err = Scan(eng, []byte("k4"), []byte("k1"), ts(25), nil, noOpts)
	check(res, err, "")
	res, err = Scan(eng, []byte("k2"), []byte("k3"), ts(25), nil, ReadOptions{Tombstones: true})
	if err != nil || len(res.KVs) != 1 || !res.KVs[0].Tombstone || res.KVs[0].Timestamp != ts(20) {
		t.Fatalf("%+v %v", res, err)
	}
	// Limits.
	res, err = Scan(eng, nil, nil, ts(25), nil, ReadOptions{MaxKeys: 2})
	check(res, err, "k0=v0 k1=v1 ")
	if string(res.ResumeKey) != "k2" {
		t.Fatalf("resume %q", res.ResumeKey)
	}
	res, err = Scan(eng, res.ResumeKey, nil, ts(25), nil, ReadOptions{MaxKeys: 3})
	check(res, err, "k3=v3 k4=v4b k5=v5 ")
	if res.ResumeKey != nil {
		t.Fatalf("resume %q", res.ResumeKey)
	}
	res, err = ReverseScan(eng, nil, nil, ts(25), nil, ReadOptions{MaxKeys: 2})
	check(res, err, "k5=v5 k4=v4b ")
	res, err = ReverseScan(eng, nil, res.ResumeKey, ts(25), nil, ReadOptions{MaxKeys: 10})
	check(res, err, "k3=v3 k1=v1 k0=v0 ")
	// MaxIntents caps the error; reverse scans report in scan order.
	txn := newTxn("k0", ts(30))
	for i := 0; i < 6; i++ {
		mustPut(t, eng, fmt.Sprintf("k%d", i), "i", ts(0), txn)
	}
	var wie *WriteIntentError
	if _, err := Scan(eng, nil, nil, ts(30), nil, ReadOptions{MaxIntents: 4}); !errors.As(err, &wie) || len(wie.Intents) != 4 {
		t.Fatalf("%v", err)
	}
	if _, err := ReverseScan(eng, nil, nil, ts(30), nil, ReadOptions{MaxKeys: 1}); !errors.As(err, &wie) || len(wie.Intents) != 6 || string(wie.Intents[0].Key) != "k5" {
		t.Fatalf("%v", err)
	}
}

func TestTxnRecordStore(t *testing.T) {
	eng := storage.NewMemEngine()
	txn := newTxn("anchor", ts(10))
	if _, ok, err := GetTxnRecord(eng, txn.Key, txn.ID); ok || err != nil {
		t.Fatal("phantom record")
	}
	rec := &TxnRecord{Meta: *txn, Status: Pending, LastHeartbeat: ts(11),
		IntentSpans: []Span{{Key: []byte("anchor")}, {Key: []byte("b"), EndKey: []byte("c")}}}
	other := &TxnRecord{Meta: *newTxn("zzz", ts(10)), Status: Aborted}
	mustDo(t, eng, func(rw ReadWriter) error { PutTxnRecord(rw, rec); PutTxnRecord(rw, other); return nil })
	got, ok, err := GetTxnRecord(eng, txn.Key, txn.ID)
	if err != nil || !ok || got.Status != Pending || got.Meta.ID != txn.ID || len(got.IntentSpans) != 2 || got.LastHeartbeat != ts(11) || got.IntentSpans[0].EndKey != nil {
		t.Fatalf("%+v %v %v", got, ok, err)
	}
	// Commit point: status flip + commit timestamp.
	rec.Status, rec.Meta.WriteTimestamp = Committed, ts(15)
	mustDo(t, eng, func(rw ReadWriter) error { PutTxnRecord(rw, rec); return nil })
	got, _, _ = GetTxnRecord(eng, txn.Key, txn.ID)
	if got.Status != Committed || got.Meta.WriteTimestamp != ts(15) {
		t.Fatalf("%+v", got)
	}
	recs, err := ScanTxnRecords(eng, []byte("a"), []byte("b"))
	if err != nil || len(recs) != 1 || recs[0].Meta.ID != txn.ID {
		t.Fatalf("%d %v", len(recs), err)
	}
	if recs, _ := ScanTxnRecords(eng, nil, nil); len(recs) != 2 {
		t.Fatalf("%d", len(recs))
	}
	// Records are invisible to MVCC scans.
	if res, err := Scan(eng, nil, nil, hlc.MaxTimestamp, nil, noOpts); err != nil || len(res.KVs) != 0 {
		t.Fatalf("%+v %v", res, err)
	}
	mustDo(t, eng, func(rw ReadWriter) error { DeleteTxnRecord(rw, txn.Key, txn.ID); return nil })
	if _, ok, _ := GetTxnRecord(eng, txn.Key, txn.ID); ok {
		t.Fatal("record not deleted")
	}
}

func TestGC(t *testing.T) {
	eng := storage.NewMemEngine()
	for _, w := range []int64{10, 20, 30, 40} {
		mustPut(t, eng, "a", fmt.Sprint("a", w), ts(w), nil)
	}
	// b: value@10, tombstone@20: fully removable at 25
	mustPut(t, eng, "b", "b10", ts(10), nil)
	mustDel(t, eng, "b", ts(20), nil)
	// c: value@10, tombstone@20, value@30: everything below 30 removable at 25
	mustPut(t, eng, "c", "c10", ts(10), nil)
	mustDel(t, eng, "c", ts(20), nil)
	mustPut(t, eng, "c", "c30", ts(30), nil)
	// d: value@10, tombstone@15, intent@22 (below threshold): intent untouched
	mustPut(t, eng, "d", "d10", ts(10), nil)
	mustDel(t, eng, "d", ts(15), nil)
	txn := newTxn("d", ts(22))
	mustPut(t, eng, "d", "intent", ts(0), txn)
	// e: only versions above the threshold; f: single old live value.
	mustPut(t, eng, "e", "e50", ts(50), nil)
	mustPut(t, eng, "f", "f1", ts(1), nil)

	type obs struct {
		v  string
		ok bool
	}
	read := func() map[string]obs {
		m := map[string]obs{}
		for _, k := range []string{"a", "b", "c", "e", "f"} {
			for _, w := range []int64{25, 30, 35, 40, 60} {
				r, err := Get(eng, []byte(k), ts(w), nil, noOpts)
				if err != nil {
					t.Fatal(err)
				}
				m[fmt.Sprint(k, w)] = obs{string(r.Value), r.Exists}
			}
		}
		return m
	}
	before := read()
	var st GCStats
	gc := func(lo, hi []byte, th hlc.Timestamp) {
		t.Helper()
		mustDo(t, eng, func(rw ReadWriter) (err error) {
			st, err = GC(rw, lo, hi, th)
			return err
		})
	}
	gc(nil, nil, ts(25))
	// removed: a@10; b@10,b@20; c@10,c@20; d@10,d@15 = 7
	if st.VersionsRemoved != 7 || st.KeysRemoved != 1 || st.KeysScanned != 6 {
		t.Fatalf("%+v", st)
	}
	after := read()
	for k, v := range before {
		if after[k] != v {
			t.Fatalf("GC changed read %s: %v -> %v", k, v, after[k])
		}
	}
	expectGet(t, eng, "a", ts(25), nil, "a20", true) // the pivot version stays
	expectGet(t, eng, "a", ts(15), nil, "", false)   // below threshold: history is gone
	// The intent survived and can still be aborted cleanly.
	expectGet(t, eng, "d", ts(22), txn, "intent", true)
	resolveI(t, eng, "d", txn, Aborted)
	expectGet(t, eng, "d", ts(100), nil, "", false)
	if n := engineKeyCount(eng); n != 6 { // a x3, c@30, e@50, f@1
		t.Fatalf("%d engine keys left", n)
	}
	gc(nil, nil, ts(25)) // idempotent
	if st.VersionsRemoved != 0 {
		t.Fatalf("%+v", st)
	}
	gc([]byte("b"), nil, ts(100)) // c, e, f each have a single live version
	if st.VersionsRemoved != 0 {
		t.Fatalf("%+v", st)
	}
	gc([]byte("a"), []byte("b"), ts(100))
	if st.VersionsRemoved != 2 {
		t.Fatalf("%+v", st)
	}
	expectGet(t, eng, "a", ts(100), nil, "a40", true)
}

// A whole 2PC flow in atomic batches, checking nothing leaks on error.
func TestAtomicBatchFlow(t *testing.T) {
	eng := storage.NewMemEngine()
	mustPut(t, eng, "acct/b", "50", ts(5), nil)
	blocker := newTxn("acct/c", ts(8))
	mustPut(t, eng, "acct/c", "blocked", ts(0), blocker)

	txn := newTxn("acct/a", ts(10))
	// One command writing three keys; the last one conflicts, so the
	// batch is dropped and no partial intents exist.
	err := do(t, eng, func(rw ReadWriter) error {
		for i, k := range []string{"acct/a", "acct/b", "acct/c"} {
			txn.Sequence = int32(i + 1)
			if err := Put(rw, []byte(k), []byte("x"), ts(0), txn); err != nil {
				return err
			}
		}
		return nil
	})
	var wie *WriteIntentError
	if !errors.As(err, &wie) || wie.Intents[0].Txn.ID != blocker.ID {
		t.Fatalf("%v", err)
	}
	if ins, _ := ScanIntents(eng, nil, nil, 0); len(ins) != 1 {
		t.Fatalf("partial batch leaked: %d intents", len(ins))
	}
	// Prepare (intents + record), commit (record flip), resolve.
	mustDo(t, eng, func(rw ReadWriter) error {
		for i, k := range []string{"acct/a", "acct/b"} {
			txn.Sequence = int32(i + 1)
			if err := Put(rw, []byte(k), []byte("x"), ts(0), txn); err != nil {
				return err
			}
		}
		PutTxnRecord(rw, &TxnRecord{Meta: *txn, Status: Pending, IntentSpans: []Span{{Key: []byte("acct/a"), EndKey: []byte("acct/c")}}})
		return nil
	})
	mustDo(t, eng, func(rw ReadWriter) error {
		rec, ok, err := GetTxnRecord(rw, txn.Key, txn.ID)
		if err != nil || !ok {
			return fmt.Errorf("record: %v %v", ok, err)
		}
		rec.Status, rec.Meta.WriteTimestamp = Committed, ts(12)
		PutTxnRecord(rw, rec)
		return nil
	})
	rec, _, _ := GetTxnRecord(eng, txn.Key, txn.ID)
	mustDo(t, eng, func(rw ReadWriter) error {
		for _, sp := range rec.IntentSpans {
			if _, _, err := ResolveIntentRange(rw, sp.Key, sp.EndKey, &rec.Meta, rec.Status, 0); err != nil {
				return err
			}
		}
		DeleteTxnRecord(rw, rec.Meta.Key, rec.Meta.ID)
		return nil
	})
	res, err := Scan(eng, []byte("acct/a"), []byte("acct/c"), ts(12), nil, noOpts)
	if err != nil || len(res.KVs) != 2 || res.KVs[0].Timestamp != ts(12) || string(res.KVs[1].Value) != "x" {
		t.Fatalf("%+v %v", res, err)
	}
	expectGet(t, eng, "acct/b", ts(11), nil, "50", true)
}

// ---- randomized model test ----

type mVersion struct {
	ts   hlc.Timestamp
	val  string
	tomb bool
}

type mKey struct {
	versions []mVersion // committed, ascending ts
	intent   *mVersion  // provisional write of intentTxn
	owner    *TxnMeta
}

type model struct{ keys map[string]*mKey }

// read returns what a reader at `at` (optionally as txn) must observe.
func (m *model) read(k string, at hlc.Timestamp, txn *TxnMeta) (v mVersion, found bool, conflict bool) {
	mk := m.keys[k]
	if mk == nil {
		return v, false, false
	}
	if mk.intent != nil {
		if txn != nil && mk.owner.ID == txn.ID {
			return *mk.intent, true, false
		}
		if mk.intent.ts.LessEq(at) {
			return v, false, true
		}
	}
	for i := len(mk.versions) - 1; i >= 0; i-- {
		if mk.versions[i].ts.LessEq(at) {
			return mk.versions[i], true, false
		}
	}
	return v, false, false
}

// TestRandomizedAgainstModel drives random transactional and
// non-transactional writes, commits (some at pushed timestamps), aborts
// and GC-free history through the MVCC layer, checking every error
// decision and then all reads/scans (forward, reverse, paginated,
// inconsistent) at random timestamps against a simple model.
func TestRandomizedAgainstModel(t *testing.T) {
	for seed := int64(0); seed < 60; seed++ {
		r := rand.New(rand.NewSource(seed))
		eng := storage.NewMemEngine()
		m := &model{keys: map[string]*mKey{}}
		const nKeys = 12
		keyName := func(i int) string { return fmt.Sprintf("k%02d\x00%d", i, i%3) }
		clock := int64(10)
		var open []*TxnMeta
		get := func(k string) *mKey {
			if m.keys[k] == nil {
				m.keys[k] = &mKey{}
			}
			return m.keys[k]
		}
		newest := func(mk *mKey) hlc.Timestamp {
			if n := len(mk.versions); n > 0 {
				return mk.versions[n-1].ts
			}
			return hlc.Timestamp{}
		}

		for step := 0; step < 250; step++ {
			clock += int64(r.Intn(3))
			k := keyName(r.Intn(nKeys))
			mk := get(k)
			switch op := r.Intn(10); {
			case op < 2: // non-txn write at a random nearby timestamp
				at := ts(clock-int64(r.Intn(6)), int32(r.Intn(2)))
				tomb := r.Intn(4) == 0
				val := fmt.Sprint("n", step)
				var err error
				if tomb {
					err = del(t, eng, k, at, nil)
				} else {
					err = put(t, eng, k, val, at, nil)
				}
				var wie *WriteIntentError
				var wto *WriteTooOldError
				switch {
				case mk.intent != nil:
					if !errors.As(err, &wie) || wie.Intents[0].Txn.ID != mk.owner.ID {
						t.Fatalf("seed %d step %d: want intent error, got %v", seed, step, err)
					}
				case len(mk.versions) > 0 && at.LessEq(newest(mk)):
					if !errors.As(err, &wto) || wto.ActualTimestamp != newest(mk).Next() {
						t.Fatalf("seed %d step %d: want WTO, got %v", seed, step, err)
					}
				default:
					if err != nil {
						t.Fatalf("seed %d step %d: %v", seed, step, err)
					}
					mk.versions = append(mk.versions, mVersion{at, val, tomb})
				}
			case op < 6: // txn write
				var txn *TxnMeta
				if len(open) > 0 && r.Intn(3) > 0 {
					txn = open[r.Intn(len(open))]
				} else {
					txn = newTxn(k, ts(clock-int64(r.Intn(4))))
					open = append(open, txn)
				}
				txn.Sequence++
				tomb := r.Intn(4) == 0
				val := fmt.Sprint("t", step)
				var err error
				if tomb {
					err = del(t, eng, k, ts(0), txn)
				} else {
					err = put(t, eng, k, val, ts(0), txn)
				}
				var wie *WriteIntentError
				var wto *WriteTooOldError
				switch {
				case mk.intent != nil && mk.owner.ID != txn.ID:
					if !errors.As(err, &wie) || wie.Intents[0].Txn.ID != mk.owner.ID || wie.Intents[0].Txn.WriteTimestamp != mk.intent.ts {
						t.Fatalf("seed %d step %d: want intent error, got %v", seed, step, err)
					}
				case mk.intent == nil && len(mk.versions) > 0 && txn.ReadTimestamp.Less(newest(mk)):
					if !errors.As(err, &wto) || wto.ExistingTS != newest(mk) || !newest(mk).Less(wto.ActualTimestamp) {
						t.Fatalf("seed %d step %d: want WTO, got %v", seed, step, err)
					}
				case mk.intent == nil && len(mk.versions) > 0 && txn.WriteTimestamp.LessEq(newest(mk)):
					if !errors.As(err, &wto) {
						t.Fatalf("seed %d step %d: want WTO, got %v", seed, step, err)
					}
				default:
					if err != nil {
						t.Fatalf("seed %d step %d: %v", seed, step, err)
					}
					mk.intent, mk.owner = &mVersion{txn.WriteTimestamp, val, tomb}, txn
				}
			case op < 9: // finish a txn
				if len(open) == 0 {
					continue
				}
				i := r.Intn(len(open))
				txn := open[i]
				open = append(open[:i], open[i+1:]...)
				status := Committed
				if r.Intn(3) == 0 {
					status = Aborted
				}
				final := *txn
				if r.Intn(2) == 0 {
					final.WriteTimestamp = ts(clock + int64(r.Intn(5)) + 1) // pushed commit
				}
				want := 0
				for _, mk := range m.keys {
					if mk.intent != nil && mk.owner.ID == txn.ID {
						want++
						if status == Committed {
							v := *mk.intent
							v.ts = v.ts.Forward(final.WriteTimestamp)
							mk.versions = append(mk.versions, v)
						}
						mk.intent, mk.owner = nil, nil
					}
				}
				var n int
				mustDo(t, eng, func(rw ReadWriter) (err error) {
					n, _, err = ResolveIntentRange(rw, nil, nil, &final, status, 0)
					return err
				})
				if n != want {
					t.Fatalf("seed %d step %d: resolved %d intents, want %d", seed, step, n, want)
				}
				clock = max(clock, final.WriteTimestamp.WallTime)
			default: // own read
				if len(open) == 0 {
					continue
				}
				txn := open[r.Intn(len(open))]
				res, err := Get(eng, []byte(k), txn.ReadTimestamp, txn, noOpts)
				want, found, conflict := m.read(k, txn.ReadTimestamp, txn)
				if conflict != (err != nil) || (err == nil && (res.Exists != (found && !want.tomb) || (res.Exists && string(res.Value) != want.val))) {
					t.Fatalf("seed %d step %d: txn read %q = %+v, %v; want %+v found=%v conflict=%v", seed, step, k, res, err, want, found, conflict)
				}
			}
			// Invariant: an intent is above every committed version.
			for name, mk := range m.keys {
				for i := 1; i < len(mk.versions); i++ {
					if !mk.versions[i-1].ts.Less(mk.versions[i].ts) {
						t.Fatalf("seed %d: model versions of %q out of order", seed, name)
					}
				}
			}
		}

		// Verify reads and scans at random timestamps.
		names := make([]string, 0, nKeys)
		for i := 0; i < nKeys; i++ {
			names = append(names, keyName(i))
		}
		sort.Strings(names)
		for probe := 0; probe < 60; probe++ {
			at := ts(int64(r.Intn(int(clock)+8)), int32(r.Intn(2)))
			lo, hi := r.Intn(nKeys+1), r.Intn(nKeys+1)
			if lo > hi {
				lo, hi = hi, lo
			}
			var loK, hiK []byte
			span := names[lo:hi]
			if lo < nKeys {
				loK = []byte(names[lo])
			} else {
				loK = []byte("zzz")
			}
			if hi < nKeys {
				hiK = []byte(names[hi])
			}
			type row struct {
				k, v string
				ts   hlc.Timestamp
			}
			var wantRows, wantRowsInc []row
			var wantConf []string
			for _, k := range span {
				v, found, conflict := m.read(k, at, nil)
				if conflict {
					wantConf = append(wantConf, k)
					// inconsistent: read below the intent
					mk := m.keys[k]
					found = false
					for i := len(mk.versions) - 1; i >= 0; i-- {
						if mk.versions[i].ts.LessEq(at) {
							v, found = mk.versions[i], true
							break
						}
					}
				}
				if found && !v.tomb {
					wantRowsInc = append(wantRowsInc, row{k, v.val, v.ts})
					if !conflict {
						wantRows = append(wantRows, row{k, v.val, v.ts})
					}
				}
				// Point read agrees.
				res, err := Get(eng, []byte(k), at, nil, noOpts)
				var wie *WriteIntentError
				if conflict {
					if !errors.As(err, &wie) {
						t.Fatalf("seed %d: get %q@%v: want intent error, got %v", seed, k, at, err)
					}
				} else if err != nil || res.Exists != (found && !v.tomb) || (res.Exists && (string(res.Value) != v.val || res.Timestamp != v.ts)) {
					t.Fatalf("seed %d: get %q@%v = %+v, %v; want %+v found=%v", seed, k, at, res, err, v, found)
				}
			}
			toRows := func(kvs []KeyValue) []row {
				var out []row
				for _, kv := range kvs {
					out = append(out, row{string(kv.Key), string(kv.Value), kv.Timestamp})
				}
				return out
			}
			rev := func(in []row) []row {
				out := append([]row(nil), in...)
				for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
					out[i], out[j] = out[j], out[i]
				}
				return out
			}
			eq := func(a, b []row) bool { return fmt.Sprint(a) == fmt.Sprint(b) }

			// Consistent scans.
			for _, reverse := range []bool{false, true} {
				fn := Scan
				want := wantRows
				if reverse {
					fn, want = ReverseScan, rev(wantRows)
				}
				res, err := fn(eng, loK, hiK, at, nil, noOpts)
				var wie *WriteIntentError
				if len(wantConf) > 0 {
					if !errors.As(err, &wie) || len(wie.Intents) != len(wantConf) {
						t.Fatalf("seed %d: scan@%v want %d intents, got %v", seed, at, len(wantConf), err)
					}
					var got []string
					for _, in := range wie.Intents {
						got = append(got, string(in.Key))
					}
					sort.Strings(got)
					if fmt.Sprint(got) != fmt.Sprint(wantConf) {
						t.Fatalf("seed %d: conflicting keys %q want %q", seed, got, wantConf)
					}
					continue
				}
				if err != nil || !eq(toRows(res.KVs), want) {
					t.Fatalf("seed %d: scan(rev=%v)@%v [%q,%q) = %v, %v; want %v", seed, reverse, at, loK, hiK, toRows(res.KVs), err, want)
				}
				// Paginated scan yields the same rows.
				limit := 1 + r.Intn(4)
				var paged []row
				l, h := loK, hiK
				for {
					res, err := fn(eng, l, h, at, nil, ReadOptions{MaxKeys: limit})
					if err != nil || len(res.KVs) > limit {
						t.Fatalf("seed %d: paged scan: %d rows, %v", seed, len(res.KVs), err)
					}
					paged = append(paged, toRows(res.KVs)...)
					if res.ResumeKey == nil {
						break
					}
					if reverse {
						h = res.ResumeKey
					} else {
						l = res.ResumeKey
					}
				}
				if !eq(paged, want) {
					t.Fatalf("seed %d: paged scan(rev=%v) = %v want %v", seed, reverse, paged, want)
				}
			}
			// Inconsistent scans never fail and report the skipped intents.
			res, err := Scan(eng, loK, hiK, at, nil, ReadOptions{Inconsistent: true})
			if err != nil || !eq(toRows(res.KVs), wantRowsInc) || len(res.Intents) != len(wantConf) {
				t.Fatalf("seed %d: inconsistent scan = %v (%d intents), %v; want %v (%d intents)", seed, toRows(res.KVs), len(res.Intents), err, wantRowsInc, len(wantConf))
			}
			res, err = ReverseScan(eng, loK, hiK, at, nil, ReadOptions{Inconsistent: true})
			if err != nil || !eq(toRows(res.KVs), rev(wantRowsInc)) {
				t.Fatalf("seed %d: inconsistent reverse scan mismatch: %v", seed, err)
			}
		}

		// GC at a random threshold must not change any read at/above it.
		th := ts(int64(r.Intn(int(clock) + 2)))
		snap := eng.NewSnapshot()
		mustDo(t, eng, func(rw ReadWriter) error { _, err := GC(rw, nil, nil, th); return err })
		for probe := 0; probe < 40; probe++ {
			at := th.Add(0)
			at.WallTime += int64(r.Intn(20))
			a, errA := Scan(snap, nil, nil, at, nil, ReadOptions{Inconsistent: true})
			b, errB := Scan(eng, nil, nil, at, nil, ReadOptions{Inconsistent: true})
			if errA != nil || errB != nil || fmt.Sprint(a) != fmt.Sprint(b) {
				t.Fatalf("seed %d: GC(%v) changed scan at %v", seed, th, at)
			}
		}
		snap.Close()
	}
}
