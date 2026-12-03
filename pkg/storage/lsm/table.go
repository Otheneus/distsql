package lsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
)

// SSTable layout:
//
//	data block 0 | crc32c | data block 1 | crc32c | ... |
//	filter block | crc32c | index block | crc32c | footer (48 bytes)
//
// Index block entries map the last internal key of each data block to its
// handle (uvarint offset, uvarint size; size excludes the crc). Footer:
//
//	indexOff u64 | indexLen u64 | filterOff u64 | filterLen u64 |
//	crc32c(first 32 bytes) u32 | pad u32 | magic u64

const (
	footerLen    = 48
	tableMagic   = uint64(0x4c534d7461626c65) // "LSMtable"
	blockTrailer = 4
)

type tableBuilder struct {
	f        *os.File
	w        *bufio.Writer
	opts     *Options
	off      uint64
	data     *blockBuilder
	index    *blockBuilder
	hashes   []uint64
	lastUK   []byte
	hasLast  bool
	smallest []byte
	largest  []byte
	entries  int
	handle   []byte
	err      error
}

func newTableBuilder(path string, opts *Options) (*tableBuilder, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableBuilder{
		f: f, w: bufio.NewWriterSize(f, 256<<10), opts: opts,
		data:  newBlockBuilder(opts.RestartInterval),
		index: newBlockBuilder(1),
	}, nil
}

// add appends an entry; keys must be added in increasing internal order.
func (b *tableBuilder) add(ikey, val []byte) {
	if b.err != nil {
		return
	}
	if b.entries == 0 {
		b.smallest = append([]byte(nil), ikey...)
	}
	b.largest = append(b.largest[:0], ikey...)
	b.entries++
	uk := userKey(ikey)
	if !b.hasLast || string(uk) != string(b.lastUK) {
		if b.opts.BloomBitsPerKey > 0 {
			b.hashes = append(b.hashes, bloomHash(uk))
		}
		b.lastUK = append(b.lastUK[:0], uk...)
		b.hasLast = true
	}
	b.data.add(ikey, val)
	if b.data.estimatedSize() >= b.opts.BlockSize {
		b.flushData()
	}
}

func (b *tableBuilder) writeBlock(contents []byte) (off, size uint64) {
	off, size = b.off, uint64(len(contents))
	if _, err := b.w.Write(contents); err != nil {
		b.err = err
	}
	var t [4]byte
	binary.LittleEndian.PutUint32(t[:], crc(contents))
	if _, err := b.w.Write(t[:]); err != nil {
		b.err = err
	}
	b.off += size + blockTrailer
	return
}

func (b *tableBuilder) flushData() {
	if b.data.entries == 0 {
		return
	}
	off, size := b.writeBlock(b.data.finish())
	b.handle = binary.AppendUvarint(b.handle[:0], off)
	b.handle = binary.AppendUvarint(b.handle, size)
	b.index.add(b.data.lastKey, b.handle)
	b.data.reset()
}

// estimatedSize is the file size so far.
func (b *tableBuilder) estimatedSize() uint64 { return b.off + uint64(b.data.estimatedSize()) }

// finish writes the trailer blocks, fsyncs and closes the file.
func (b *tableBuilder) finish() (uint64, error) {
	b.flushData()
	var filter []byte
	if b.opts.BloomBitsPerKey > 0 {
		filter = buildBloom(b.hashes, b.opts.BloomBitsPerKey)
	}
	fOff, fLen := b.writeBlock(filter)
	iOff, iLen := b.writeBlock(b.index.finish())
	var ft [footerLen]byte
	binary.LittleEndian.PutUint64(ft[0:], iOff)
	binary.LittleEndian.PutUint64(ft[8:], iLen)
	binary.LittleEndian.PutUint64(ft[16:], fOff)
	binary.LittleEndian.PutUint64(ft[24:], fLen)
	binary.LittleEndian.PutUint32(ft[32:], crc(ft[:32]))
	binary.LittleEndian.PutUint64(ft[40:], tableMagic)
	if _, err := b.w.Write(ft[:]); err != nil && b.err == nil {
		b.err = err
	}
	b.off += footerLen
	if err := b.w.Flush(); err != nil && b.err == nil {
		b.err = err
	}
	if err := b.f.Sync(); err != nil && b.err == nil {
		b.err = err
	}
	if err := b.f.Close(); err != nil && b.err == nil {
		b.err = err
	}
	return b.off, b.err
}

func (b *tableBuilder) abandon() {
	b.f.Close()
	os.Remove(b.f.Name())
}

// table is an open, immutable SSTable. Index and filter stay in memory;
// data blocks go through the shared block cache.
type table struct {
	num    uint64
	f      *os.File
	index  []byte
	filter []byte
	cache  *blockCache
	m      *metrics
}

func openTable(path string, num uint64, cache *blockCache, m *metrics) (*table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	t := &table{num: num, f: f, cache: cache, m: m}
	fail := func(err error) (*table, error) {
		f.Close()
		return nil, fmt.Errorf("lsm: table %d: %w", num, err)
	}
	if st.Size() < footerLen {
		return fail(errCorrupt)
	}
	var ft [footerLen]byte
	if _, err := f.ReadAt(ft[:], st.Size()-footerLen); err != nil {
		return fail(err)
	}
	if binary.LittleEndian.Uint64(ft[40:]) != tableMagic || binary.LittleEndian.Uint32(ft[32:]) != crc(ft[:32]) {
		return fail(errors.New("bad footer"))
	}
	if t.index, err = t.readRaw(binary.LittleEndian.Uint64(ft[0:]), binary.LittleEndian.Uint64(ft[8:])); err != nil {
		return fail(err)
	}
	if t.filter, err = t.readRaw(binary.LittleEndian.Uint64(ft[16:]), binary.LittleEndian.Uint64(ft[24:])); err != nil {
		return fail(err)
	}
	return t, nil
}

func (t *table) readRaw(off, size uint64) ([]byte, error) {
	buf := make([]byte, size+blockTrailer)
	if _, err := t.f.ReadAt(buf, int64(off)); err != nil {
		return nil, err
	}
	data := buf[:size:size]
	if crc(data) != binary.LittleEndian.Uint32(buf[size:]) {
		return nil, fmt.Errorf("lsm: table %d: block checksum mismatch at %d", t.num, off)
	}
	return data, nil
}

func (t *table) readBlock(handle []byte, fill bool) ([]byte, error) {
	off, n := binary.Uvarint(handle)
	size, n2 := binary.Uvarint(handle[max(n, 0):])
	if n <= 0 || n2 <= 0 {
		return nil, errCorrupt
	}
	k := cacheKey{t.num, off}
	if b, ok := t.cache.get(k); ok {
		return b, nil
	}
	b, err := t.readRaw(off, size)
	if err != nil {
		return nil, err
	}
	if fill {
		t.cache.put(k, b)
	}
	return b, nil
}

// get finds the newest entry for ukey with seq <= the seq encoded in ikey.
func (t *table) get(ikey []byte, h uint64) (val []byte, k kind, found bool, err error) {
	if t.filter != nil {
		t.m.bloomChecks.Add(1)
		if !bloomMayContain(t.filter, h) {
			t.m.bloomUseful.Add(1)
			return nil, 0, false, nil
		}
	}
	var ii blockIter
	ii.init(t.index)
	ii.SeekGE(ikey)
	if !ii.Valid() {
		return nil, 0, false, ii.err
	}
	data, err := t.readBlock(ii.Value(), true)
	if err != nil {
		return nil, 0, false, err
	}
	var di blockIter
	di.init(data)
	di.SeekGE(ikey)
	if !di.Valid() {
		return nil, 0, false, di.err
	}
	uk, _, kk := parseIKey(di.Key())
	if string(uk) != string(userKey(ikey)) {
		return nil, 0, false, nil
	}
	if t.filter != nil {
		// Positive bloom answer that was a real hit.
		t.m.bloomTruePos.Add(1)
	}
	return di.Value(), kk, true, nil
}

func (t *table) close() error { return t.f.Close() }

// tableIter is a two-level iterator: index block -> data blocks.
type tableIter struct {
	t      *table
	fill   bool
	index  blockIter
	data   blockIter
	dataOK bool
	err    error
}

func (t *table) newIter(fill bool) *tableIter {
	it := &tableIter{t: t, fill: fill}
	it.index.init(t.index)
	return it
}

func (it *tableIter) loadBlock() bool {
	it.dataOK = false
	if !it.index.Valid() {
		if it.index.err != nil && it.err == nil {
			it.err = it.index.err
		}
		return false
	}
	b, err := it.t.readBlock(it.index.Value(), it.fill)
	if err != nil {
		it.err = err
		return false
	}
	it.data.init(b)
	it.dataOK = true
	return true
}

func (it *tableIter) skipForward() {
	for !it.data.Valid() || !it.dataOK {
		if it.err != nil {
			it.dataOK = false
			return
		}
		if it.dataOK && it.data.err != nil {
			it.err = it.data.err
			it.dataOK = false
			return
		}
		it.index.Next()
		if !it.loadBlock() {
			return
		}
		it.data.First()
	}
}

func (it *tableIter) skipBackward() {
	for !it.data.Valid() || !it.dataOK {
		if it.err != nil {
			it.dataOK = false
			return
		}
		if it.dataOK && it.data.err != nil {
			it.err = it.data.err
			it.dataOK = false
			return
		}
		it.index.Prev()
		if !it.loadBlock() {
			return
		}
		it.data.Last()
	}
}

func (it *tableIter) First() {
	it.index.First()
	if it.loadBlock() {
		it.data.First()
		it.skipForward()
	}
}

func (it *tableIter) Last() {
	it.index.Last()
	if it.loadBlock() {
		it.data.Last()
		it.skipBackward()
	}
}

func (it *tableIter) SeekGE(k []byte) {
	it.index.SeekGE(k)
	if it.loadBlock() {
		it.data.SeekGE(k)
		it.skipForward()
	}
}

func (it *tableIter) SeekLT(k []byte) {
	it.index.SeekGE(k)
	if !it.index.Valid() {
		it.index.Last()
	}
	if it.loadBlock() {
		it.data.SeekLT(k)
		it.skipBackward()
	}
}

func (it *tableIter) Next() {
	it.data.Next()
	it.skipForward()
}

func (it *tableIter) Prev() {
	it.data.Prev()
	it.skipBackward()
}

func (it *tableIter) Valid() bool   { return it.dataOK && it.data.Valid() }
func (it *tableIter) Key() []byte   { return it.data.Key() }
func (it *tableIter) Value() []byte { return it.data.Value() }
func (it *tableIter) Close() error  { return it.err }

// metrics are updated lock-free from the hot paths.
type metrics struct {
	bloomChecks, bloomUseful, bloomTruePos atomic.Uint64
	compactions, compactRead, compactWrite atomic.Uint64
	flushes, flushBytes                    atomic.Uint64
	walBytes, walSyncs, walGroups          atomic.Uint64
	syncWrites                             atomic.Uint64
	stalls, stallNanos                     atomic.Uint64
}
