package lsm

import (
	"bytes"
	"sort"
)

// internalIterator walks internal keys. Key/Value are valid until the next
// move on that iterator.
type internalIterator interface {
	First()
	Last()
	SeekGE(ikey []byte)
	SeekLT(ikey []byte)
	Next()
	Prev()
	Valid() bool
	Key() []byte
	Value() []byte
	Close() error
}

// mergingIter merges children in internal-key order. Internal keys are
// unique across children (every write has its own seq), so direction
// changes can reposition the other children with a plain seek.
type mergingIter struct {
	iters []internalIterator
	cur   int
	fwd   bool
	buf   []byte
}

func newMergingIter(iters []internalIterator) *mergingIter {
	return &mergingIter{iters: iters, cur: -1, fwd: true}
}

func (m *mergingIter) pickMin() {
	m.cur = -1
	for i, it := range m.iters {
		if it.Valid() && (m.cur < 0 || icmp(it.Key(), m.iters[m.cur].Key()) < 0) {
			m.cur = i
		}
	}
}

func (m *mergingIter) pickMax() {
	m.cur = -1
	for i, it := range m.iters {
		if it.Valid() && (m.cur < 0 || icmp(it.Key(), m.iters[m.cur].Key()) > 0) {
			m.cur = i
		}
	}
}

func (m *mergingIter) First() {
	for _, it := range m.iters {
		it.First()
	}
	m.fwd = true
	m.pickMin()
}

func (m *mergingIter) Last() {
	for _, it := range m.iters {
		it.Last()
	}
	m.fwd = false
	m.pickMax()
}

func (m *mergingIter) SeekGE(k []byte) {
	for _, it := range m.iters {
		it.SeekGE(k)
	}
	m.fwd = true
	m.pickMin()
}

func (m *mergingIter) SeekLT(k []byte) {
	for _, it := range m.iters {
		it.SeekLT(k)
	}
	m.fwd = false
	m.pickMax()
}

func (m *mergingIter) Next() {
	if !m.fwd {
		m.buf = append(m.buf[:0], m.Key()...)
		for i, it := range m.iters {
			if i != m.cur {
				it.SeekGE(m.buf)
			}
		}
		m.fwd = true
	}
	m.iters[m.cur].Next()
	m.pickMin()
}

func (m *mergingIter) Prev() {
	if m.fwd {
		m.buf = append(m.buf[:0], m.Key()...)
		for i, it := range m.iters {
			if i != m.cur {
				it.SeekLT(m.buf)
			}
		}
		m.fwd = false
	}
	m.iters[m.cur].Prev()
	m.pickMax()
}

func (m *mergingIter) Valid() bool   { return m.cur >= 0 }
func (m *mergingIter) Key() []byte   { return m.iters[m.cur].Key() }
func (m *mergingIter) Value() []byte { return m.iters[m.cur].Value() }

func (m *mergingIter) Close() error {
	var err error
	for _, it := range m.iters {
		if e := it.Close(); e != nil && err == nil {
			err = e
		}
	}
	return err
}

// levelIter concatenates the disjoint, sorted files of one level (L1+),
// opening tables lazily.
type levelIter struct {
	db    *DB
	files []*fileMeta
	idx   int
	cur   *tableIter
	fill  bool
	err   error
}

func (l *levelIter) open(i int) bool {
	if l.cur != nil {
		if e := l.cur.Close(); e != nil && l.err == nil {
			l.err = e
		}
		l.cur = nil
	}
	l.idx = i
	if i < 0 || i >= len(l.files) || l.err != nil {
		return false
	}
	t, err := l.db.tables.get(l.files[i].num)
	if err != nil {
		l.err = err
		return false
	}
	l.cur = t.newIter(l.fill)
	return true
}

func (l *levelIter) skipForward() {
	for l.cur != nil && !l.cur.Valid() {
		if l.cur.err != nil {
			l.open(-1)
			return
		}
		if !l.open(l.idx + 1) {
			return
		}
		l.cur.First()
	}
}

func (l *levelIter) skipBackward() {
	for l.cur != nil && !l.cur.Valid() {
		if l.cur.err != nil {
			l.open(-1)
			return
		}
		if !l.open(l.idx - 1) {
			return
		}
		l.cur.Last()
	}
}

func (l *levelIter) First() {
	if l.open(0) {
		l.cur.First()
		l.skipForward()
	}
}

func (l *levelIter) Last() {
	if l.open(len(l.files) - 1) {
		l.cur.Last()
		l.skipBackward()
	}
}

func (l *levelIter) SeekGE(k []byte) {
	i := sort.Search(len(l.files), func(i int) bool { return icmp(l.files[i].largest, k) >= 0 })
	if l.open(i) {
		l.cur.SeekGE(k)
		l.skipForward()
	}
}

func (l *levelIter) SeekLT(k []byte) {
	i := sort.Search(len(l.files), func(i int) bool { return icmp(l.files[i].smallest, k) >= 0 }) - 1
	if l.open(i) {
		l.cur.SeekLT(k)
		l.skipBackward()
	}
}

func (l *levelIter) Next() { l.cur.Next(); l.skipForward() }
func (l *levelIter) Prev() { l.cur.Prev(); l.skipBackward() }

func (l *levelIter) Valid() bool   { return l.cur != nil && l.cur.Valid() }
func (l *levelIter) Key() []byte   { return l.cur.Key() }
func (l *levelIter) Value() []byte { return l.cur.Value() }

func (l *levelIter) Close() error {
	l.open(-1)
	return l.err
}

// dbIter turns the merged internal stream into user-visible keys at a
// snapshot seq, hiding newer writes, shadowed versions and tombstones,
// and enforcing [lo, hi).
type dbIter struct {
	it      *mergingIter
	seq     uint64
	lo, hi  []byte
	fwd     bool
	valid   bool
	key     []byte
	val     []byte
	saveKey []byte
	saveVal []byte
	skip    []byte
	ikbuf   []byte
	release func()
	closed  bool
}

func (d *dbIter) findNext(skipping bool) {
	d.fwd = true
	for ; d.it.Valid(); d.it.Next() {
		uk, seq, k := parseIKey(d.it.Key())
		if seq > d.seq {
			continue
		}
		if d.hi != nil && bytes.Compare(uk, d.hi) >= 0 {
			break
		}
		if skipping && bytes.Compare(uk, d.skip) <= 0 {
			continue
		}
		if k == kindDelete {
			d.skip = append(d.skip[:0], uk...)
			skipping = true
			continue
		}
		d.valid, d.key, d.val = true, uk, d.it.Value()
		return
	}
	d.valid = false
}

func (d *dbIter) findPrev() {
	d.fwd = false
	vk := kindDelete
	for d.it.Valid() {
		uk, seq, k := parseIKey(d.it.Key())
		if d.lo != nil && bytes.Compare(uk, d.lo) < 0 {
			break
		}
		if seq <= d.seq {
			if vk != kindDelete && bytes.Compare(uk, d.saveKey) < 0 {
				break
			}
			vk = k
			if k == kindDelete {
				d.saveKey = d.saveKey[:0]
				d.saveVal = d.saveVal[:0]
			} else {
				d.saveKey = append(d.saveKey[:0], uk...)
				d.saveVal = append(d.saveVal[:0], d.it.Value()...)
			}
		}
		d.it.Prev()
	}
	if vk == kindDelete {
		d.valid = false
		return
	}
	d.valid, d.key, d.val = true, d.saveKey, d.saveVal
}

func (d *dbIter) First() {
	if d.lo != nil {
		d.SeekGE(d.lo)
		return
	}
	d.it.First()
	d.findNext(false)
}

func (d *dbIter) Last() {
	if d.hi != nil {
		d.SeekLT(d.hi)
		return
	}
	d.it.Last()
	d.findPrev()
}

func (d *dbIter) SeekGE(k []byte) {
	if d.lo != nil && bytes.Compare(k, d.lo) < 0 {
		k = d.lo
	}
	d.ikbuf = makeIKey(d.ikbuf[:0], k, d.seq, kindMax)
	d.it.SeekGE(d.ikbuf)
	d.findNext(false)
}

func (d *dbIter) SeekLT(k []byte) {
	if d.hi != nil && bytes.Compare(k, d.hi) > 0 {
		k = d.hi
	}
	d.ikbuf = makeIKey(d.ikbuf[:0], k, maxSeq, kindMax)
	d.it.SeekLT(d.ikbuf)
	d.findPrev()
}

func (d *dbIter) Next() {
	if !d.valid {
		return
	}
	d.skip = append(d.skip[:0], d.key...)
	if d.fwd {
		d.it.Next()
	} else {
		d.ikbuf = makeIKey(d.ikbuf[:0], d.skip, maxSeq, kindMax)
		d.it.SeekGE(d.ikbuf)
	}
	d.findNext(true)
}

func (d *dbIter) Prev() {
	if !d.valid {
		return
	}
	if d.fwd {
		d.ikbuf = makeIKey(d.ikbuf[:0], d.key, maxSeq, kindMax)
		d.it.SeekLT(d.ikbuf)
	}
	// In reverse mode the merged iterator already sits before saveKey.
	d.findPrev()
}

func (d *dbIter) Valid() bool   { return d.valid }
func (d *dbIter) Key() []byte   { return d.key }
func (d *dbIter) Value() []byte { return d.val }

func (d *dbIter) Close() error {
	if d.closed {
		return nil
	}
	d.closed = true
	d.valid = false
	err := d.it.Close()
	if d.release != nil {
		d.release()
	}
	return err
}
