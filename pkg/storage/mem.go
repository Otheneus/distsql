package storage

import (
	"bytes"
	"sort"
	"sync"
)

// MemEngine is a simple in-memory Engine for tests. Writes copy-on-write
// a sorted slice so snapshots/iterators are cheap and consistent.
// Not fast; fine for unit tests of upper layers.
type MemEngine struct {
	mu   sync.RWMutex
	data *memData
}

type memKV struct{ k, v []byte }

type memData struct{ kvs []memKV }

func NewMemEngine() *MemEngine { return &MemEngine{data: &memData{}} }

func (d *memData) find(k []byte) (int, bool) {
	i := sort.Search(len(d.kvs), func(i int) bool { return bytes.Compare(d.kvs[i].k, k) >= 0 })
	return i, i < len(d.kvs) && bytes.Equal(d.kvs[i].k, k)
}

func (d *memData) get(k []byte) ([]byte, error) {
	if i, ok := d.find(k); ok {
		return append([]byte(nil), d.kvs[i].v...), nil
	}
	return nil, ErrNotFound
}

func (e *MemEngine) Get(k []byte) ([]byte, error) {
	e.mu.RLock()
	d := e.data
	e.mu.RUnlock()
	return d.get(k)
}

func (e *MemEngine) Put(k, v []byte) error {
	var b Batch
	b.Put(k, v)
	return e.Apply(&b, false)
}

func (e *MemEngine) Delete(k []byte) error {
	var b Batch
	b.Delete(k)
	return e.Apply(&b, false)
}

func (e *MemEngine) Apply(b *Batch, _ bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	kvs := make([]memKV, len(e.data.kvs))
	copy(kvs, e.data.kvs)
	nd := &memData{kvs: kvs}
	for _, op := range b.Ops {
		i, ok := nd.find(op.Key)
		switch op.Kind {
		case OpPut:
			kv := memKV{append([]byte(nil), op.Key...), append([]byte(nil), op.Value...)}
			if ok {
				nd.kvs[i] = kv
			} else {
				nd.kvs = append(nd.kvs, memKV{})
				copy(nd.kvs[i+1:], nd.kvs[i:])
				nd.kvs[i] = kv
			}
		case OpDelete:
			if ok {
				nd.kvs = append(nd.kvs[:i], nd.kvs[i+1:]...)
			}
		}
	}
	e.data = nd
	return nil
}

func (e *MemEngine) NewIter(lo, hi []byte) Iterator {
	e.mu.RLock()
	d := e.data
	e.mu.RUnlock()
	return newMemIter(d, lo, hi)
}

func (e *MemEngine) NewSnapshot() Snapshot {
	e.mu.RLock()
	d := e.data
	e.mu.RUnlock()
	return &memSnap{d}
}

func (e *MemEngine) Flush() error { return nil }
func (e *MemEngine) Close() error { return nil }

type memSnap struct{ d *memData }

func (s *memSnap) Get(k []byte) ([]byte, error)   { return s.d.get(k) }
func (s *memSnap) NewIter(lo, hi []byte) Iterator { return newMemIter(s.d, lo, hi) }
func (s *memSnap) Close()                         {}

type memIter struct {
	kvs []memKV // already clipped to [lo,hi)
	i   int
}

func newMemIter(d *memData, lo, hi []byte) *memIter {
	start, end := 0, len(d.kvs)
	if lo != nil {
		start, _ = d.find(lo)
	}
	if hi != nil {
		end, _ = d.find(hi)
	}
	if end < start {
		end = start
	}
	return &memIter{kvs: d.kvs[start:end], i: -1}
}

func (it *memIter) First() { it.i = 0 }
func (it *memIter) Last()  { it.i = len(it.kvs) - 1 }
func (it *memIter) SeekGE(k []byte) {
	it.i = sort.Search(len(it.kvs), func(i int) bool { return bytes.Compare(it.kvs[i].k, k) >= 0 })
}
func (it *memIter) SeekLT(k []byte) {
	it.i = sort.Search(len(it.kvs), func(i int) bool { return bytes.Compare(it.kvs[i].k, k) >= 0 }) - 1
}
func (it *memIter) Next()         { it.i++ }
func (it *memIter) Prev()         { it.i-- }
func (it *memIter) Valid() bool   { return it.i >= 0 && it.i < len(it.kvs) }
func (it *memIter) Key() []byte   { return it.kvs[it.i].k }
func (it *memIter) Value() []byte { return it.kvs[it.i].v }
func (it *memIter) Close() error  { return nil }
