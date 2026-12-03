package mvcc

import (
	"bytes"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"testing/quick"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// randKey draws from a tiny alphabet rich in escape-relevant bytes so
// that prefixes and collisions are common.
func randKey(r *rand.Rand) []byte {
	alpha := []byte{0x00, 0x01, 0x02, 0xFE, 0xFF, 'a', 'b'}
	n := r.Intn(5)
	k := make([]byte, n)
	for i := range k {
		k[i] = alpha[r.Intn(len(alpha))]
	}
	return k
}

func randTS(r *rand.Rand) hlc.Timestamp {
	if r.Intn(4) == 0 {
		return hlc.Timestamp{WallTime: r.Int63(), Logical: r.Int31()}
	}
	return hlc.Timestamp{WallTime: int64(r.Intn(4)), Logical: int32(r.Intn(3))}
}

type encKey struct {
	key  []byte
	ts   hlc.Timestamp
	meta bool
}

// logical order: user key ascending; meta first; then timestamp descending.
func (a encKey) cmp(b encKey) int {
	if c := bytes.Compare(a.key, b.key); c != 0 {
		return c
	}
	switch {
	case a.meta && b.meta:
		return 0
	case a.meta:
		return -1
	case b.meta:
		return 1
	}
	return b.ts.Compare(a.ts)
}

func (a encKey) enc() []byte {
	if a.meta {
		return EncodeMetaKey(a.key)
	}
	return EncodeVersionKey(a.key, a.ts)
}

func TestKeyEncodingOrderProperty(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	gen := func() encKey { return encKey{randKey(r), randTS(r), r.Intn(4) == 0} }
	for i := 0; i < 200000; i++ {
		a, b := gen(), gen()
		if i%3 == 0 {
			b.key = a.key
		}
		ea, eb := a.enc(), b.enc()
		if got, want := bytes.Compare(ea, eb), a.cmp(b); got != want {
			t.Fatalf("order mismatch: %+v vs %+v: enc cmp %d, logical %d", a, b, got, want)
		}
		k, ts, isMeta, err := DecodeKey(ea)
		if err != nil || !bytes.Equal(k, a.key) || isMeta != a.meta || (!a.meta && ts != a.ts) {
			t.Fatalf("roundtrip %+v -> %q %v %v %v", a, k, ts, isMeta, err)
		}
		// prefixEnd is above all of a's entries and not above any later key.
		pe := prefixEnd(EncodeMetaKey(a.key))
		if bytes.Compare(ea, pe) >= 0 {
			t.Fatalf("prefixEnd not above %+v", a)
		}
		if c := bytes.Compare(a.key, b.key); (c < 0) != (bytes.Compare(pe, eb) <= 0) {
			t.Fatalf("prefixEnd misplaced: a=%q b=%+v", a.key, b)
		}
	}
}

func TestKeyEncodingQuick(t *testing.T) {
	f := func(k1, k2 []byte, w1, w2 int64, l1, l2 int32) bool {
		a := encKey{key: k1, ts: hlc.Timestamp{WallTime: w1, Logical: l1}}
		b := encKey{key: k2, ts: hlc.Timestamp{WallTime: w2, Logical: l2}}
		if bytes.Compare(a.enc(), b.enc()) != a.cmp(b) {
			return false
		}
		b.key = k1
		if bytes.Compare(a.enc(), b.enc()) != a.cmp(b) {
			return false
		}
		k, ts, isMeta, err := DecodeKey(a.enc())
		return err == nil && bytes.Equal(k, k1) && ts == a.ts && !isMeta
	}
	if err := quick.Check(f, &quick.Config{MaxCount: 20000}); err != nil {
		t.Fatal(err)
	}
}

func TestKeySortMatchesEngineOrder(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	var ks []encKey
	for i := 0; i < 2000; i++ {
		ks = append(ks, encKey{randKey(r), randTS(r), r.Intn(5) == 0})
	}
	eng := storage.NewMemEngine()
	for _, k := range ks {
		if err := eng.Put(k.enc(), nil); err != nil {
			t.Fatal(err)
		}
	}
	sort.Slice(ks, func(i, j int) bool { return ks[i].cmp(ks[j]) < 0 })
	it := eng.NewIter(nil, nil)
	i := 0
	var prev []byte
	for it.First(); it.Valid(); it.Next() {
		for i < len(ks) && bytes.Equal(ks[i].enc(), prev) {
			i++ // duplicates
		}
		if !bytes.Equal(it.Key(), ks[i].enc()) {
			t.Fatalf("engine order differs at %d", i)
		}
		prev = append(prev[:0], it.Key()...)
	}
}

func TestDecodeKeyCorrupt(t *testing.T) {
	for _, b := range [][]byte{nil, {'m'}, {'x', 0, 1}, {'m', 'a'}, {'m', 'a', 0}, {'m', 'a', 0, 7}, {'m', 0, 1, 1, 2, 3}} {
		if _, _, _, err := DecodeKey(b); err == nil {
			t.Fatalf("expected error for %v", b)
		}
	}
}

func TestSpanEncoding(t *testing.T) {
	lo, hi := EncodeSpan([]byte("b"), []byte("d"))
	in := [][]byte{EncodeMetaKey([]byte("b")), EncodeVersionKey([]byte("b"), hlc.Timestamp{}), EncodeVersionKey([]byte("c\x00"), hlc.MaxTimestamp)}
	out := [][]byte{EncodeVersionKey([]byte("a\xff"), hlc.Timestamp{}), EncodeMetaKey([]byte("d")), TxnRecordKey([]byte("c"), TxnID{})}
	for _, k := range in {
		if bytes.Compare(k, lo) < 0 || bytes.Compare(k, hi) >= 0 {
			t.Fatalf("%v should be in span", k)
		}
	}
	for _, k := range out {
		if bytes.Compare(k, lo) >= 0 && bytes.Compare(k, hi) < 0 {
			t.Fatalf("%v should be outside span", k)
		}
	}
	lo, hi = EncodeSpan(nil, nil)
	if bytes.Compare(EncodeMetaKey(nil), lo) < 0 || bytes.Compare(EncodeVersionKey(bytes.Repeat([]byte{0xff}, 9), hlc.Timestamp{}), hi) >= 0 {
		t.Fatal("unbounded span")
	}
}

func TestTxnRecordKey(t *testing.T) {
	id := NewTxnID()
	k := TxnRecordKey([]byte("a\x00b"), id)
	anchor, gid, err := DecodeTxnRecordKey(k)
	if err != nil || string(anchor) != "a\x00b" || gid != id {
		t.Fatalf("%q %v %v", anchor, gid, err)
	}
	lo, hi := TxnRecordSpan([]byte("a"), []byte("b"))
	if bytes.Compare(k, lo) < 0 || bytes.Compare(k, hi) >= 0 {
		t.Fatal("record outside its anchor span")
	}
	if k2 := TxnRecordKey([]byte("b"), id); bytes.Compare(k2, hi) < 0 {
		t.Fatal("record of b inside [a,b)")
	}
	if _, _, err := DecodeTxnRecordKey(k[:len(k)-1]); err == nil {
		t.Fatal("expected error")
	}
}

func TestMetaAndRecordRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 2000; i++ {
		txn := TxnMeta{ID: NewTxnID(), Key: randKey(r), Isolation: IsolationLevel(r.Intn(2)), Epoch: r.Uint32(),
			ReadTimestamp: randTS(r), WriteTimestamp: randTS(r), Sequence: r.Int31(), Priority: r.Int31() - 1<<30}
		if len(txn.Key) == 0 {
			txn.Key = nil
		}
		m := &intentMeta{txn: txn}
		for j := r.Intn(4); j > 0; j-- {
			m.history = append(m.history, seqValue{seq: r.Int31(), raw: encodeValue(randKey(r))})
		}
		got, err := decodeIntentMeta(m.encode())
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Fatalf("meta roundtrip: %+v vs %+v (%v)", got, m, err)
		}
		rec := &TxnRecord{Meta: txn, Status: TxnStatus(r.Intn(3)), LastHeartbeat: randTS(r)}
		for j := r.Intn(4); j > 0; j-- {
			s := Span{Key: append([]byte{}, randKey(r)...)}
			if r.Intn(2) == 0 {
				s.EndKey = append([]byte{}, randKey(r)...)
			}
			rec.IntentSpans = append(rec.IntentSpans, s)
		}
		enc := rec.Encode()
		got2, err := DecodeTxnRecord(enc)
		if err != nil || !reflect.DeepEqual(got2, rec) {
			t.Fatalf("record roundtrip: %+v vs %+v (%v)", got2, rec, err)
		}
		// Truncations must fail cleanly, never panic.
		for cut := 0; cut < len(enc); cut++ {
			if _, err := DecodeTxnRecord(enc[:cut]); err == nil {
				t.Fatalf("truncated record at %d/%d decoded", cut, len(enc))
			}
		}
	}
}

func BenchmarkTxnRecordEncodeDecode(b *testing.B) {
	rec := &TxnRecord{Meta: TxnMeta{ID: NewTxnID(), Key: []byte("/t/52/1/12345"), WriteTimestamp: hlc.Timestamp{WallTime: 1 << 60}},
		IntentSpans: []Span{{Key: []byte("/t/52/1/12345")}, {Key: []byte("/t/52/2/a"), EndKey: []byte("/t/52/2/z")}}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := DecodeTxnRecord(rec.Encode()); err != nil {
			b.Fatal(err)
		}
	}
}
