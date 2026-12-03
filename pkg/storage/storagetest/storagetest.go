// Package storagetest is a conformance suite for storage.Engine
// implementations. Engines are checked against a simple model map.
package storagetest

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/Otheneus/distsql/pkg/storage"
)

// Opener returns a fresh, empty engine. The suite closes it.
type Opener func(t *testing.T) storage.Engine

// Run runs every conformance test against engines produced by open.
func Run(t *testing.T, open Opener) {
	t.Run("Basic", func(t *testing.T) { testBasic(t, open(t)) })
	t.Run("EmptyAndBounds", func(t *testing.T) { testBounds(t, open(t)) })
	t.Run("RandomOps", func(t *testing.T) { testRandom(t, open(t), 1, 6000, 400) })
	t.Run("RandomOpsLarge", func(t *testing.T) {
		if testing.Short() {
			t.Skip("short")
		}
		testRandom(t, open(t), 2, 30000, 3000)
	})
	t.Run("Snapshots", func(t *testing.T) { testSnapshots(t, open(t)) })
	t.Run("IteratorIsSnapshot", func(t *testing.T) { testIterSnapshot(t, open(t)) })
}

type model map[string][]byte

func (m model) apply(b *storage.Batch) {
	for _, op := range b.Ops {
		if op.Kind == storage.OpPut {
			m[string(op.Key)] = append([]byte(nil), op.Value...)
		} else {
			delete(m, string(op.Key))
		}
	}
}

func (m model) clone() model {
	c := make(model, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func (m model) sortedKeys() []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func mustClose(t *testing.T, e storage.Engine) {
	t.Helper()
	if err := e.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
}

func testBasic(t *testing.T, e storage.Engine) {
	defer mustClose(t, e)
	if _, err := e.Get([]byte("a")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("get missing: %v", err)
	}
	must(t, e.Put([]byte("a"), []byte("1")))
	must(t, e.Put([]byte("b"), []byte("2")))
	must(t, e.Put([]byte("a"), []byte("3")))
	must(t, e.Put([]byte("empty"), nil))
	expectGet(t, e, "a", "3")
	expectGet(t, e, "b", "2")
	expectGet(t, e, "empty", "")
	must(t, e.Delete([]byte("a")))
	must(t, e.Delete([]byte("nothing")))
	if _, err := e.Get([]byte("a")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("get deleted: %v", err)
	}
	// Returned values must be copies.
	v, _ := e.Get([]byte("b"))
	v[0] = 'X'
	expectGet(t, e, "b", "2")

	var b storage.Batch
	b.Put([]byte("x"), []byte("1"))
	b.Put([]byte("y"), []byte("2"))
	b.Delete([]byte("x"))
	must(t, e.Apply(&b, true))
	expectGet(t, e, "y", "2")
	if _, err := e.Get([]byte("x")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("batch delete-after-put: %v", err)
	}
	must(t, e.Apply(&storage.Batch{}, true))
	must(t, e.Flush())
	expectGet(t, e, "y", "2")
	expectGet(t, e, "empty", "")
}

func testBounds(t *testing.T, e storage.Engine) {
	defer mustClose(t, e)
	it := e.NewIter(nil, nil)
	for _, f := range []func(){it.First, it.Last, func() { it.SeekGE([]byte("a")) }, func() { it.SeekLT([]byte("z")) }} {
		f()
		if it.Valid() {
			t.Fatal("empty engine iterator valid")
		}
	}
	must(t, it.Close())
	for _, k := range []string{"a", "b", "c", "d"} {
		must(t, e.Put([]byte(k), []byte(k)))
	}
	cases := []struct {
		lo, hi string
		want   string
	}{
		{"", "", "abcd"}, {"b", "", "bcd"}, {"", "c", "ab"}, {"b", "d", "bc"},
		{"b", "b", ""}, {"c", "b", ""}, {"bb", "cc", "c"}, {"0", "zz", "abcd"},
	}
	for _, c := range cases {
		var lo, hi []byte
		if c.lo != "" {
			lo = []byte(c.lo)
		}
		if c.hi != "" {
			hi = []byte(c.hi)
		}
		it := e.NewIter(lo, hi)
		var fwd, rev string
		for it.First(); it.Valid(); it.Next() {
			fwd += string(it.Key())
		}
		for it.Last(); it.Valid(); it.Prev() {
			rev = string(it.Key()) + rev
		}
		must(t, it.Close())
		if fwd != c.want || rev != c.want {
			t.Errorf("[%q,%q): fwd=%q rev=%q want %q", c.lo, c.hi, fwd, rev, c.want)
		}
	}
}

func randKey(r *rand.Rand, space int) []byte {
	// Shared prefixes of varying length exercise prefix compression.
	n := r.IntN(space)
	switch n % 3 {
	case 0:
		return []byte(fmt.Sprintf("k%06d", n))
	case 1:
		return []byte(fmt.Sprintf("k%06d/suffix/%d", n-1, n%7))
	default:
		return []byte(fmt.Sprintf("p%d", n))
	}
}

func randVal(r *rand.Rand) []byte {
	v := make([]byte, r.IntN(120))
	for i := range v {
		v[i] = byte('a' + r.IntN(26))
	}
	return v
}

func testRandom(t *testing.T, e storage.Engine, seed uint64, ops, space int) {
	defer mustClose(t, e)
	r := rand.New(rand.NewPCG(seed, seed*7+1))
	m := model{}
	for i := 0; i < ops; i++ {
		switch x := r.IntN(100); {
		case x < 55:
			k, v := randKey(r, space), randVal(r)
			must(t, e.Put(k, v))
			m[string(k)] = v
		case x < 75:
			k := randKey(r, space)
			must(t, e.Delete(k))
			delete(m, string(k))
		case x < 85:
			var b storage.Batch
			for j := r.IntN(20); j >= 0; j-- {
				if r.IntN(3) == 0 {
					b.Delete(randKey(r, space))
				} else {
					b.Put(randKey(r, space), randVal(r))
				}
			}
			must(t, e.Apply(&b, r.IntN(10) == 0))
			m.apply(&b)
		case x < 95:
			k := randKey(r, space)
			got, err := e.Get(k)
			want, ok := m[string(k)]
			if ok != (err == nil) || (err != nil && !errors.Is(err, storage.ErrNotFound)) || !bytes.Equal(got, want) {
				t.Fatalf("op %d: Get(%q) = %q,%v want %q,%v", i, k, got, err, want, ok)
			}
		case x < 99:
			checkIter(t, r, e, m, space)
		default:
			must(t, e.Flush())
		}
	}
	checkFull(t, e, m)
	must(t, e.Flush())
	checkFull(t, e, m)
}

// checkFull verifies forward and reverse full scans plus every Get.
func checkFull(t *testing.T, r storage.Reader, m model) {
	t.Helper()
	keys := m.sortedKeys()
	it := r.NewIter(nil, nil)
	defer it.Close()
	i := 0
	for it.First(); it.Valid(); it.Next() {
		if i >= len(keys) || string(it.Key()) != keys[i] || !bytes.Equal(it.Value(), m[keys[i]]) {
			t.Fatalf("forward scan mismatch at %d: got %q", i, it.Key())
		}
		i++
	}
	if i != len(keys) {
		t.Fatalf("forward scan: got %d keys want %d", i, len(keys))
	}
	for it.Last(); it.Valid(); it.Prev() {
		i--
		if i < 0 || string(it.Key()) != keys[i] || !bytes.Equal(it.Value(), m[keys[i]]) {
			t.Fatalf("reverse scan mismatch at %d: got %q", i, it.Key())
		}
	}
	if i != 0 {
		t.Fatalf("reverse scan stopped at %d", i)
	}
	for _, k := range keys {
		v, err := r.Get([]byte(k))
		if err != nil || !bytes.Equal(v, m[k]) {
			t.Fatalf("Get(%q) = %q, %v", k, v, err)
		}
	}
}

// checkIter performs a random walk on a bounded iterator and compares
// every position with the model.
func checkIter(t *testing.T, r *rand.Rand, e storage.Reader, m model, space int) {
	t.Helper()
	var lo, hi []byte
	if r.IntN(2) == 0 {
		lo = randKey(r, space)
	}
	if r.IntN(2) == 0 {
		hi = randKey(r, space)
	}
	var keys []string
	for _, k := range m.sortedKeys() {
		if (lo == nil || k >= string(lo)) && (hi == nil || k < string(hi)) {
			keys = append(keys, k)
		}
	}
	it := e.NewIter(lo, hi)
	defer func() { must(t, it.Close()) }()
	pos := -1 // model position; -1 or len(keys) == invalid
	lb := func(k string) int { return sort.SearchStrings(keys, k) }
	for step := 0; step < 60; step++ {
		var op string
		valid := pos >= 0 && pos < len(keys)
		x := r.IntN(6)
		if !valid && x >= 4 {
			x = r.IntN(4)
		}
		switch x {
		case 0:
			op = "First"
			it.First()
			pos = 0
		case 1:
			op = "Last"
			it.Last()
			pos = len(keys) - 1
		case 2:
			k := randKey(r, space)
			op = "SeekGE " + string(k)
			it.SeekGE(k)
			pos = lb(string(k))
		case 3:
			k := randKey(r, space)
			op = "SeekLT " + string(k)
			it.SeekLT(k)
			pos = lb(string(k)) - 1
		case 4:
			op = "Next"
			it.Next()
			pos++
		case 5:
			op = "Prev"
			it.Prev()
			pos--
		}
		want := pos >= 0 && pos < len(keys)
		if it.Valid() != want {
			t.Fatalf("iter [%q,%q) step %d %s: valid=%v want %v (pos %d/%d)", lo, hi, step, op, it.Valid(), want, pos, len(keys))
		}
		if want && (string(it.Key()) != keys[pos] || !bytes.Equal(it.Value(), m[keys[pos]])) {
			t.Fatalf("iter [%q,%q) step %d %s: key %q want %q", lo, hi, step, op, it.Key(), keys[pos])
		}
		if !want {
			pos = -1
		}
	}
}

func testSnapshots(t *testing.T, e storage.Engine) {
	defer mustClose(t, e)
	r := rand.New(rand.NewPCG(3, 4))
	m := model{}
	type snap struct {
		s storage.Snapshot
		m model
	}
	var snaps []snap
	for round := 0; round < 8; round++ {
		for i := 0; i < 800; i++ {
			k := randKey(r, 300)
			if r.IntN(4) == 0 {
				must(t, e.Delete(k))
				delete(m, string(k))
			} else {
				v := randVal(r)
				must(t, e.Put(k, v))
				m[string(k)] = v
			}
		}
		snaps = append(snaps, snap{e.NewSnapshot(), m.clone()})
		if round%3 == 2 {
			must(t, e.Flush())
		}
		for _, s := range snaps {
			checkFull(t, s.s, s.m)
			checkIter(t, r, s.s, s.m, 300)
		}
		if round == 4 {
			snaps[0].s.Close()
			snaps = snaps[1:]
		}
	}
	for _, s := range snaps {
		s.s.Close()
	}
	checkFull(t, e, m)
}

func testIterSnapshot(t *testing.T, e storage.Engine) {
	defer mustClose(t, e)
	for i := 0; i < 100; i++ {
		must(t, e.Put([]byte(fmt.Sprintf("%03d", i)), []byte("old")))
	}
	it := e.NewIter(nil, nil)
	defer it.Close()
	for i := 0; i < 100; i++ {
		k := []byte(fmt.Sprintf("%03d", i))
		if i%2 == 0 {
			must(t, e.Delete(k))
		} else {
			must(t, e.Put(k, []byte("new")))
		}
	}
	must(t, e.Put([]byte("zzz"), []byte("new")))
	must(t, e.Flush())
	n := 0
	for it.First(); it.Valid(); it.Next() {
		if string(it.Value()) != "old" {
			t.Fatalf("iterator saw later write %q=%q", it.Key(), it.Value())
		}
		n++
	}
	if n != 100 {
		t.Fatalf("iterator saw %d keys, want 100", n)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectGet(t *testing.T, e storage.Reader, k, want string) {
	t.Helper()
	v, err := e.Get([]byte(k))
	if err != nil || string(v) != want {
		t.Fatalf("Get(%q) = %q, %v; want %q", k, v, err, want)
	}
}
