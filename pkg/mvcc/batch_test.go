package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/Otheneus/distsql/pkg/storage"
)

// TestBatchIterFuzz compares the merged batch iterator against a plain
// engine holding the same logical contents, under random movements.
func TestBatchIterFuzz(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		r := rand.New(rand.NewSource(seed))
		base := storage.NewMemEngine()
		model := storage.NewMemEngine()
		key := func() []byte { return []byte(fmt.Sprintf("k%02d", r.Intn(30))) }
		for i := r.Intn(25); i > 0; i-- {
			k, v := key(), []byte(fmt.Sprint("b", i))
			base.Put(k, v)
			model.Put(k, v)
		}
		b := NewBatch(base)
		for i := r.Intn(25); i > 0; i-- {
			k := key()
			if r.Intn(3) == 0 {
				b.Delete(k)
				model.Delete(k)
			} else {
				v := []byte(fmt.Sprint("o", i))
				b.Put(k, v)
				model.Put(k, v)
			}
			// Point reads agree.
			k = key()
			gv, gerr := b.Get(k)
			wv, werr := model.Get(k)
			if !bytes.Equal(gv, wv) || errors.Is(gerr, storage.ErrNotFound) != errors.Is(werr, storage.ErrNotFound) {
				t.Fatalf("seed %d: Get(%s) = %q,%v want %q,%v", seed, k, gv, gerr, wv, werr)
			}
		}
		var lo, hi []byte
		if r.Intn(2) == 0 {
			lo, hi = key(), key()
			if bytes.Compare(lo, hi) > 0 {
				lo, hi = hi, lo
			}
		}
		got, want := b.NewIter(lo, hi), model.NewIter(lo, hi)
		positioned := false
		for step := 0; step < 200; step++ {
			op := r.Intn(6)
			if !positioned || !want.Valid() {
				op = r.Intn(4)
			}
			var desc string
			switch op {
			case 0:
				got.First()
				want.First()
				desc = "First"
			case 1:
				got.Last()
				want.Last()
				desc = "Last"
			case 2:
				k := key()
				got.SeekGE(k)
				want.SeekGE(k)
				desc = "SeekGE " + string(k)
			case 3:
				k := key()
				got.SeekLT(k)
				want.SeekLT(k)
				desc = "SeekLT " + string(k)
			case 4:
				got.Next()
				want.Next()
				desc = "Next"
			case 5:
				got.Prev()
				want.Prev()
				desc = "Prev"
			}
			positioned = true
			if got.Valid() != want.Valid() {
				t.Fatalf("seed %d step %d %s: valid %v want %v", seed, step, desc, got.Valid(), want.Valid())
			}
			if got.Valid() && (!bytes.Equal(got.Key(), want.Key()) || !bytes.Equal(got.Value(), want.Value())) {
				t.Fatalf("seed %d step %d %s: %s=%s want %s=%s", seed, step, desc, got.Key(), got.Value(), want.Key(), want.Value())
			}
		}
		got.Close()
		// Applying the batch makes the base equal to the model.
		if err := b.Commit(base, false); err != nil {
			t.Fatal(err)
		}
		a, m := base.NewIter(nil, nil), model.NewIter(nil, nil)
		a.First()
		m.First()
		for ; a.Valid() || m.Valid(); a.Next() {
			if a.Valid() != m.Valid() || !bytes.Equal(a.Key(), m.Key()) || !bytes.Equal(a.Value(), m.Value()) {
				t.Fatalf("seed %d: applied batch differs from model", seed)
			}
			m.Next()
		}
	}
}

func TestBatchIterSnapshotAndNewBatchOn(t *testing.T) {
	eng := storage.NewMemEngine()
	eng.Put([]byte("a"), []byte("1"))
	b := NewBatch(eng)
	b.Put([]byte("b"), []byte("2"))
	it := b.NewIter(nil, nil)
	b.Put([]byte("c"), []byte("3")) // not visible to the open iterator
	b.Delete([]byte("a"))
	var keys []string
	for it.First(); it.Valid(); it.Next() {
		keys = append(keys, string(it.Key()))
	}
	if fmt.Sprint(keys) != "[a b]" {
		t.Fatalf("%v", keys)
	}
	// A second wrapper over the same storage.Batch sees all pending ops.
	b2 := NewBatchOn(eng, b.Repr())
	keys = nil
	it = b2.NewIter(nil, nil)
	for it.Last(); it.Valid(); it.Prev() {
		keys = append(keys, string(it.Key()))
	}
	sort.Strings(keys)
	if fmt.Sprint(keys) != "[b c]" {
		t.Fatalf("%v", keys)
	}
	if _, err := eng.Get([]byte("b")); !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("batch leaked into engine before commit")
	}
}
