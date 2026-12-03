package lsm

import (
	"math/rand/v2"
	"sync/atomic"
)

// memtable is a skiplist of internal keys. One writer (the commit leader)
// inserts while any number of readers traverse without locks: next pointers
// are atomic and a node is fully initialised before it is published.
// Entries with seq above the DB's visible seq are ignored by readers, so
// a half-applied batch is never observed.

const maxHeight = 12

type skipNode struct {
	ikey []byte
	val  []byte
	next []atomic.Pointer[skipNode]
}

type memtable struct {
	head   *skipNode
	height atomic.Int32
	size   atomic.Int64
	rnd    *rand.Rand
	logNum uint64 // WAL holding this memtable's writes
}

func newMemtable(logNum uint64) *memtable {
	m := &memtable{
		head:   &skipNode{next: make([]atomic.Pointer[skipNode], maxHeight)},
		rnd:    rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		logNum: logNum,
	}
	m.height.Store(1)
	return m
}

func (m *memtable) randomHeight() int {
	h := 1
	for h < maxHeight && m.rnd.IntN(4) == 0 {
		h++
	}
	return h
}

func (m *memtable) empty() bool { return m.head.next[0].Load() == nil }

// findGE returns the first node >= key; fills prev if non-nil.
func (m *memtable) findGE(key []byte, prev *[maxHeight]*skipNode) *skipNode {
	x := m.head
	for level := int(m.height.Load()) - 1; level >= 0; level-- {
		for {
			nx := x.next[level].Load()
			if nx != nil && icmp(nx.ikey, key) < 0 {
				x = nx
				continue
			}
			if prev != nil {
				prev[level] = x
			}
			if level == 0 {
				return nx
			}
			break
		}
	}
	return nil
}

// findLT returns the last node < key, or nil.
func (m *memtable) findLT(key []byte) *skipNode {
	x := m.head
	for level := int(m.height.Load()) - 1; level >= 0; level-- {
		for {
			nx := x.next[level].Load()
			if nx != nil && icmp(nx.ikey, key) < 0 {
				x = nx
				continue
			}
			break
		}
	}
	if x == m.head {
		return nil
	}
	return x
}

func (m *memtable) findLast() *skipNode {
	x := m.head
	for level := int(m.height.Load()) - 1; level >= 0; level-- {
		for nx := x.next[level].Load(); nx != nil; nx = x.next[level].Load() {
			x = nx
		}
	}
	if x == m.head {
		return nil
	}
	return x
}

// add inserts an entry. Single writer only.
func (m *memtable) add(seq uint64, k kind, ukey, val []byte) {
	// One allocation for key+value.
	buf := make([]byte, 0, len(ukey)+8+len(val))
	buf = makeIKey(buf, ukey, seq, k)
	ik := buf[:len(buf):len(buf)]
	v := append(buf[len(buf):], val...)

	var prev [maxHeight]*skipNode
	m.findGE(ik, &prev)
	h := m.randomHeight()
	if cur := int(m.height.Load()); h > cur {
		for i := cur; i < h; i++ {
			prev[i] = m.head
		}
		m.height.Store(int32(h))
	}
	n := &skipNode{ikey: ik, val: v, next: make([]atomic.Pointer[skipNode], h)}
	for i := 0; i < h; i++ {
		n.next[i].Store(prev[i].next[i].Load())
	}
	for i := 0; i < h; i++ {
		prev[i].next[i].Store(n)
	}
	m.size.Add(int64(len(buf)+len(val)) + int64(h*8) + 48)
}

// get looks up ukey at snapshot seq. found reports whether any visible
// entry exists; deleted reports a tombstone.
func (m *memtable) get(ukey []byte, seq uint64, scratch []byte) (val []byte, found, deleted bool) {
	n := m.findGE(makeIKey(scratch[:0], ukey, seq, kindMax), nil)
	if n == nil {
		return nil, false, false
	}
	uk, _, k := parseIKey(n.ikey)
	if string(uk) != string(ukey) {
		return nil, false, false
	}
	if k == kindDelete {
		return nil, true, true
	}
	return n.val, true, false
}

type memIter struct {
	m *memtable
	n *skipNode
}

func (m *memtable) newIter() *memIter { return &memIter{m: m} }

func (it *memIter) First()           { it.n = it.m.head.next[0].Load() }
func (it *memIter) Last()            { it.n = it.m.findLast() }
func (it *memIter) SeekGE(ik []byte) { it.n = it.m.findGE(ik, nil) }
func (it *memIter) SeekLT(ik []byte) { it.n = it.m.findLT(ik) }
func (it *memIter) Next()            { it.n = it.n.next[0].Load() }
func (it *memIter) Prev()            { it.n = it.m.findLT(it.n.ikey) }
func (it *memIter) Valid() bool      { return it.n != nil }
func (it *memIter) Key() []byte      { return it.n.ikey }
func (it *memIter) Value() []byte    { return it.n.val }
func (it *memIter) Close() error     { return nil }
