package encoding

import (
	"bytes"
	"math"
	"math/rand"
	"sort"
	"testing"
)

func TestIntOrder(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	vals := []int64{math.MinInt64, -1, 0, 1, math.MaxInt64}
	for i := 0; i < 500; i++ {
		vals = append(vals, r.Int63()-r.Int63())
	}
	for _, d := range []Dir{Asc, Desc} {
		for i := 0; i < len(vals); i++ {
			a, b := vals[i], vals[(i*7+3)%len(vals)]
			ea, eb := EncodeInt(nil, a, d), EncodeInt(nil, b, d)
			c := bytes.Compare(ea, eb)
			want := 0
			if a < b {
				want = -1
			} else if a > b {
				want = 1
			}
			if d == Desc {
				want = -want
			}
			if c != want {
				t.Fatalf("%d vs %d dir %v: got %d want %d", a, b, d, c, want)
			}
			rest, got, err := DecodeInt(ea, d)
			if err != nil || got != a || len(rest) != 0 {
				t.Fatalf("decode %d: %d %v", a, got, err)
			}
		}
	}
}

func TestFloatOrder(t *testing.T) {
	vals := []float64{math.Inf(-1), -1e300, -2.5, -1e-300, 0, 1e-300, 1, 3.75, 1e300, math.Inf(1)}
	for _, d := range []Dir{Asc, Desc} {
		var enc [][]byte
		for _, v := range vals {
			e := EncodeFloat(nil, v, d)
			_, got, err := DecodeFloat(e, d)
			if err != nil || got != v {
				t.Fatalf("roundtrip %v: %v %v", v, got, err)
			}
			enc = append(enc, e)
		}
		ok := sort.SliceIsSorted(enc, func(i, j int) bool { return bytes.Compare(enc[i], enc[j]) < 0 })
		if ok == (d == Desc) {
			t.Fatalf("float order wrong dir=%v", d)
		}
	}
	_, nan, _ := DecodeFloat(EncodeFloat(nil, math.NaN(), Asc), Asc)
	if !math.IsNaN(nan) {
		t.Fatal("nan")
	}
}

func TestBytesOrderAndComposite(t *testing.T) {
	strs := []string{"", "\x00", "\x00\x00", "\x00a", "a", "a\x00", "ab", "b", "\xff"}
	for _, d := range []Dir{Asc, Desc} {
		for i := range strs {
			for j := range strs {
				// composite key (s, 7) must still order by s first
				ki := EncodeInt(EncodeString(nil, strs[i], d), 7, Asc)
				kj := EncodeInt(EncodeString(nil, strs[j], d), 7, Asc)
				want := bytes.Compare([]byte(strs[i]), []byte(strs[j]))
				if d == Desc {
					want = -want
				}
				if got := bytes.Compare(ki, kj); got != want {
					t.Fatalf("%q vs %q d=%v got %d want %d", strs[i], strs[j], d, got, want)
				}
			}
			rest, got, err := DecodeBytes(EncodeString(nil, strs[i], d), d)
			if err != nil || string(got) != strs[i] || len(rest) != 0 {
				t.Fatalf("decode %q: %q %v", strs[i], got, err)
			}
		}
	}
}

func TestNullFirstAsc(t *testing.T) {
	if bytes.Compare(EncodeNull(nil, Asc), EncodeInt(nil, math.MinInt64, Asc)) >= 0 {
		t.Fatal("null should sort first asc")
	}
	if PeekKind(EncodeNull(nil, Desc), Desc) != KindNull || PeekKind(EncodeInt(nil, 1, Desc), Desc) != KindInt {
		t.Fatal("peek")
	}
}

func TestUvarintAndPrefixEnd(t *testing.T) {
	prev := []byte(nil)
	for _, v := range []uint64{0, 1, 255, 256, 1 << 20, math.MaxUint64} {
		e := EncodeUvarint(nil, v)
		if prev != nil && bytes.Compare(prev, e) >= 0 {
			t.Fatalf("uvarint order at %d", v)
		}
		_, got, err := DecodeUvarint(e)
		if err != nil || got != v {
			t.Fatal("uvarint roundtrip")
		}
		prev = e
	}
	if !bytes.Equal(PrefixEnd([]byte{1, 0xff}), []byte{2}) || PrefixEnd([]byte{0xff}) != nil {
		t.Fatal("prefixend")
	}
}
