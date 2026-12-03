package lsm

import (
	"encoding/binary"
	"sort"
)

// Block format: entries, then restart offsets (uint32 LE each), then the
// restart count (uint32 LE). Each entry:
//
//	uvarint shared | uvarint unshared | uvarint vlen | key[shared:] | value
//
// Keys at restart points have shared == 0, which allows binary search.

type blockBuilder struct {
	buf      []byte
	restarts []uint32
	counter  int
	interval int
	lastKey  []byte
	entries  int
}

func newBlockBuilder(interval int) *blockBuilder {
	return &blockBuilder{interval: interval, restarts: []uint32{0}}
}

func (b *blockBuilder) add(key, val []byte) {
	shared := 0
	if b.counter < b.interval {
		n := min(len(key), len(b.lastKey))
		for shared < n && key[shared] == b.lastKey[shared] {
			shared++
		}
	} else {
		b.restarts = append(b.restarts, uint32(len(b.buf)))
		b.counter = 0
	}
	b.buf = binary.AppendUvarint(b.buf, uint64(shared))
	b.buf = binary.AppendUvarint(b.buf, uint64(len(key)-shared))
	b.buf = binary.AppendUvarint(b.buf, uint64(len(val)))
	b.buf = append(b.buf, key[shared:]...)
	b.buf = append(b.buf, val...)
	b.lastKey = append(b.lastKey[:0], key...)
	b.counter++
	b.entries++
}

func (b *blockBuilder) estimatedSize() int { return len(b.buf) + 4*len(b.restarts) + 4 }

func (b *blockBuilder) finish() []byte {
	for _, r := range b.restarts {
		b.buf = binary.LittleEndian.AppendUint32(b.buf, r)
	}
	return binary.LittleEndian.AppendUint32(b.buf, uint32(len(b.restarts)))
}

func (b *blockBuilder) reset() {
	b.buf = b.buf[:0]
	b.restarts = b.restarts[:1]
	b.counter = 0
	b.lastKey = b.lastKey[:0]
	b.entries = 0
}

// blockIter iterates a finished block. Key() is valid until the next move.
type blockIter struct {
	data       []byte
	restartOff int // start of restart array == end of entries
	nRestarts  int
	off        int // offset of current entry; == restartOff when invalid-at-end
	nextOff    int
	key        []byte
	val        []byte
	valid      bool
	err        error
}

func (it *blockIter) init(data []byte) {
	*it = blockIter{key: it.key[:0]}
	if len(data) < 4 {
		it.err = errCorrupt
		return
	}
	n := int(binary.LittleEndian.Uint32(data[len(data)-4:]))
	ro := len(data) - 4 - 4*n
	if n < 1 || ro < 0 {
		it.err = errCorrupt
		return
	}
	it.data, it.nRestarts, it.restartOff = data, n, ro
}

func (it *blockIter) restartPoint(i int) int {
	return int(binary.LittleEndian.Uint32(it.data[it.restartOff+4*i:]))
}

// parseAt decodes the entry at off, building on it.key (the previous key).
func (it *blockIter) parseAt(off int) bool {
	if off >= it.restartOff {
		it.valid = false
		return false
	}
	p := it.data[off:it.restartOff]
	shared, n1 := binary.Uvarint(p)
	unshared, n2 := binary.Uvarint(p[max(n1, 0):])
	vlen, n3 := binary.Uvarint(p[max(n1+n2, 0):])
	h := n1 + n2 + n3
	if n1 <= 0 || n2 <= 0 || n3 <= 0 || uint64(len(p)-h) < unshared+vlen || shared > uint64(len(it.key)) {
		it.err = errCorrupt
		it.valid = false
		return false
	}
	it.key = append(it.key[:shared], p[h:h+int(unshared)]...)
	vs := h + int(unshared)
	it.val = p[vs : vs+int(vlen) : vs+int(vlen)]
	it.off = off
	it.nextOff = off + vs + int(vlen)
	it.valid = true
	return true
}

func (it *blockIter) seekRestart(i int) bool {
	it.key = it.key[:0]
	return it.parseAt(it.restartPoint(i))
}

func (it *blockIter) First() {
	if it.err != nil {
		return
	}
	it.seekRestart(0)
}

func (it *blockIter) Last() {
	if it.err != nil {
		return
	}
	if !it.seekRestart(it.nRestarts - 1) {
		return
	}
	for it.nextOff < it.restartOff && it.parseAt(it.nextOff) {
	}
}

// SeekGE positions at the first entry with internal key >= target.
func (it *blockIter) SeekGE(target []byte) {
	if it.err != nil {
		return
	}
	// Find the last restart point whose key < target.
	i := sort.Search(it.nRestarts, func(i int) bool {
		if !it.seekRestart(i) {
			return true
		}
		return icmp(it.key, target) >= 0
	})
	if i > 0 {
		i--
	}
	if !it.seekRestart(i) {
		return
	}
	for icmp(it.key, target) < 0 {
		if !it.parseAt(it.nextOff) {
			return
		}
	}
}

func (it *blockIter) SeekLT(target []byte) {
	it.SeekGE(target)
	if it.valid {
		it.Prev()
	} else if it.err == nil {
		it.Last()
	}
}

func (it *blockIter) Next() { it.parseAt(it.nextOff) }

func (it *blockIter) Prev() {
	cur := it.off
	if cur == 0 {
		it.valid = false
		return
	}
	// Last restart point strictly before cur.
	i := sort.Search(it.nRestarts, func(i int) bool { return it.restartPoint(i) >= cur }) - 1
	if !it.seekRestart(i) {
		return
	}
	for it.nextOff < cur && it.parseAt(it.nextOff) {
	}
}

func (it *blockIter) Valid() bool   { return it.valid }
func (it *blockIter) Key() []byte   { return it.key }
func (it *blockIter) Value() []byte { return it.val }
