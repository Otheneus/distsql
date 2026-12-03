package mvcc

import (
	"bytes"
	"sort"

	"github.com/Otheneus/distsql/pkg/storage"
)

// ReadWriter is what MVCC write operations need: reads that observe
// the writes made earlier through the same ReadWriter. *Batch is the
// standard implementation.
type ReadWriter interface {
	storage.Reader
	Put(key, value []byte)
	Delete(key []byte)
}

// Batch layers pending writes over a storage.Reader (an Engine or a
// Snapshot), giving read-your-writes within one command, while
// accumulating the writes in a storage.Batch that can be applied
// atomically (e.g. as one Raft command).
//
// A Batch is not safe for concurrent use. Iterators see a snapshot of
// the pending writes taken when the iterator was created.
type Batch struct {
	base storage.Reader
	sb   *storage.Batch
	ov   []ovEntry // sorted by key, unique
}

type ovEntry struct {
	key, val []byte
	del      bool
}

// NewBatch creates an empty batch reading through to base.
func NewBatch(base storage.Reader) *Batch {
	return &Batch{base: base, sb: &storage.Batch{}}
}

// NewBatchOn is like NewBatch but appends to an existing storage.Batch;
// ops already in sb are visible to reads.
func NewBatchOn(base storage.Reader, sb *storage.Batch) *Batch {
	b := &Batch{base: base, sb: sb}
	for i := range sb.Ops {
		op := &sb.Ops[i]
		b.set(ovEntry{key: op.Key, val: op.Value, del: op.Kind == storage.OpDelete})
	}
	return b
}

// Repr returns the accumulated writes, ready for Engine.Apply.
func (b *Batch) Repr() *storage.Batch { return b.sb }

// Len is the number of accumulated ops.
func (b *Batch) Len() int { return b.sb.Len() }

// Commit applies the accumulated writes to eng.
func (b *Batch) Commit(eng storage.Engine, sync bool) error { return eng.Apply(b.sb, sync) }

func (b *Batch) search(key []byte) (int, bool) {
	i := sort.Search(len(b.ov), func(i int) bool { return bytes.Compare(b.ov[i].key, key) >= 0 })
	return i, i < len(b.ov) && bytes.Equal(b.ov[i].key, key)
}

func (b *Batch) set(e ovEntry) {
	// Fast path: ascending inserts.
	if n := len(b.ov); n == 0 || bytes.Compare(b.ov[n-1].key, e.key) < 0 {
		b.ov = append(b.ov, e)
		return
	}
	i, ok := b.search(e.key)
	if ok {
		b.ov[i] = e
		return
	}
	b.ov = append(b.ov, ovEntry{})
	copy(b.ov[i+1:], b.ov[i:])
	b.ov[i] = e
}

func (b *Batch) Put(key, value []byte) {
	b.sb.Put(key, value)
	op := &b.sb.Ops[len(b.sb.Ops)-1] // Batch.Put copied key and value
	b.set(ovEntry{key: op.Key, val: op.Value})
}

func (b *Batch) Delete(key []byte) {
	b.sb.Delete(key)
	b.set(ovEntry{key: b.sb.Ops[len(b.sb.Ops)-1].Key, del: true})
}

func (b *Batch) Get(key []byte) ([]byte, error) {
	if i, ok := b.search(key); ok {
		if b.ov[i].del {
			return nil, storage.ErrNotFound
		}
		return append([]byte(nil), b.ov[i].val...), nil
	}
	return b.base.Get(key)
}

func (b *Batch) NewIter(lo, hi []byte) storage.Iterator {
	start, end := 0, len(b.ov)
	if lo != nil {
		start, _ = b.search(lo)
	}
	if hi != nil {
		end, _ = b.search(hi)
	}
	if end < start {
		end = start
	}
	base := b.base.NewIter(lo, hi)
	if start == end {
		return base
	}
	ov := make([]ovEntry, end-start)
	copy(ov, b.ov[start:end])
	return &batchIter{base: base, ov: ov, oi: -1}
}

// batchIter merges the base iterator with the overlay; overlay entries
// shadow base entries with the same key, deletions hide them.
type batchIter struct {
	base   storage.Iterator
	ov     []ovEntry
	oi     int
	dir    int // +1 forward, -1 backward
	baseAt bool
	ovAt   bool
	valid  bool
	key    []byte
	val    []byte
}

func (it *batchIter) lowerBound(k []byte) int {
	return sort.Search(len(it.ov), func(i int) bool { return bytes.Compare(it.ov[i].key, k) >= 0 })
}

func (it *batchIter) advance() {
	if it.baseAt {
		if it.dir > 0 {
			it.base.Next()
		} else {
			it.base.Prev()
		}
	}
	if it.ovAt {
		it.oi += it.dir
	}
}

func (it *batchIter) settle() {
	for {
		bv := it.base.Valid()
		ov := it.oi >= 0 && it.oi < len(it.ov)
		if !bv && !ov {
			it.valid, it.baseAt, it.ovAt = false, false, false
			it.key, it.val = nil, nil
			return
		}
		c := 0
		switch {
		case !bv:
			c = 1
		case !ov:
			c = -1
		default:
			c = bytes.Compare(it.base.Key(), it.ov[it.oi].key) * it.dir
		}
		it.baseAt, it.ovAt = c <= 0, c >= 0
		if it.ovAt {
			e := &it.ov[it.oi]
			if e.del {
				it.advance()
				continue
			}
			it.key, it.val = e.key, e.val
		} else {
			it.key, it.val = it.base.Key(), it.base.Value()
		}
		it.valid = true
		return
	}
}

func (it *batchIter) First() {
	it.base.First()
	it.oi, it.dir = 0, 1
	it.settle()
}

func (it *batchIter) Last() {
	it.base.Last()
	it.oi, it.dir = len(it.ov)-1, -1
	it.settle()
}

func (it *batchIter) SeekGE(k []byte) {
	it.base.SeekGE(k)
	it.oi, it.dir = it.lowerBound(k), 1
	it.settle()
}

func (it *batchIter) SeekLT(k []byte) {
	it.base.SeekLT(k)
	it.oi, it.dir = it.lowerBound(k)-1, -1
	it.settle()
}

func (it *batchIter) Next() {
	if !it.valid {
		return
	}
	if it.dir < 0 {
		cur := append([]byte(nil), it.key...)
		it.base.SeekGE(cur)
		if it.base.Valid() && bytes.Equal(it.base.Key(), cur) {
			it.base.Next()
		}
		it.oi = it.lowerBound(cur)
		if it.oi < len(it.ov) && bytes.Equal(it.ov[it.oi].key, cur) {
			it.oi++
		}
		it.dir = 1
	} else {
		it.advance()
	}
	it.settle()
}

func (it *batchIter) Prev() {
	if !it.valid {
		return
	}
	if it.dir > 0 {
		cur := append([]byte(nil), it.key...)
		it.base.SeekLT(cur)
		it.oi = it.lowerBound(cur) - 1
		it.dir = -1
	} else {
		it.advance()
	}
	it.settle()
}

func (it *batchIter) Valid() bool   { return it.valid }
func (it *batchIter) Key() []byte   { return it.key }
func (it *batchIter) Value() []byte { return it.val }
func (it *batchIter) Close() error  { return it.base.Close() }
