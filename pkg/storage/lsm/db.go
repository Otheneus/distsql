package lsm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/storage"
)

// Options tunes the engine. Zero values pick the defaults noted.
type Options struct {
	MemtableSize        int   // bytes before rotation; default 4 MiB
	BlockSize           int   // data block target; default 4 KiB
	RestartInterval     int   // keys between restart points; default 16
	BloomBitsPerKey     int   // default 10 (~1% FPR); negative disables
	BlockCacheSize      int64 // shared LRU capacity; default 8 MiB
	L0CompactionTrigger int   // L0 files that trigger compaction; default 4
	L0SlowdownTrigger   int   // L0 files that delay each write 1ms; default 8
	L0StopTrigger       int   // L0 files that block writes; default 12
	BaseLevelSize       int64 // L1 target bytes; default 10 MiB
	LevelMultiplier     int   // size ratio between levels; default 10
	TargetFileSize      int64 // compaction output file size; default 2 MiB
	DisableCompaction   bool  // tests only: never run background compaction
}

func (o *Options) setDefaults() {
	def := func(p *int, v int) {
		if *p == 0 {
			*p = v
		}
	}
	def(&o.MemtableSize, 4<<20)
	def(&o.BlockSize, 4<<10)
	def(&o.RestartInterval, 16)
	def(&o.BloomBitsPerKey, 10)
	def(&o.L0CompactionTrigger, 4)
	def(&o.L0SlowdownTrigger, 8)
	def(&o.L0StopTrigger, 12)
	def(&o.LevelMultiplier, 10)
	if o.BlockCacheSize == 0 {
		o.BlockCacheSize = 8 << 20
	}
	if o.BaseLevelSize == 0 {
		o.BaseLevelSize = 10 << 20
	}
	if o.TargetFileSize == 0 {
		o.TargetFileSize = 2 << 20
	}
}

var ErrClosed = errors.New("lsm: closed")

// DB is an LSM-tree storage.Engine.
type DB struct {
	dir  string
	opts Options

	// mu guards mem, imm, current, snapshots, bgErr, closed.
	mu        sync.Mutex
	bgCond    *sync.Cond // broadcast on flush/compaction install and close
	mem, imm  *memtable
	current   *version
	snapshots map[uint64]int
	bgErr     error
	closed    bool

	visibleSeq atomic.Uint64 // highest seq readers may see
	lastSeq    uint64        // highest assigned seq; commit leader only

	// Commit queue (group commit). Leader is wq[0].
	wmu   sync.Mutex
	wcond *sync.Cond
	wq    []*writer
	wbuf  [][]byte
	log   *logWriter // commit leader only (and rotation, done by leader)

	compactMu  sync.Mutex // one compaction at a time (background or manual)
	manifestMu sync.Mutex
	man        *manifest
	compactPtr [numLevels][]byte // compactor goroutine only

	obsMu  sync.Mutex // guards fileMeta.refs and file deletion
	tables *tableCache
	cache  *blockCache
	m      metrics

	flushCh, compactCh chan struct{}
	closeCh            chan struct{}
	closeOnce          atomic.Bool
	wg                 sync.WaitGroup
}

var _ storage.Engine = (*DB)(nil)

type writer struct {
	b     *storage.Batch
	sync  bool
	flush bool // force memtable rotation
	close bool
	done  bool
	err   error
}

// Open opens or creates a DB in dir.
func Open(dir string, opts Options) (*DB, error) {
	opts.setDefaults()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &DB{
		dir: dir, opts: opts,
		snapshots: map[uint64]int{},
		cache:     newBlockCache(opts.BlockCacheSize),
		flushCh:   make(chan struct{}, 1),
		compactCh: make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
	}
	d.bgCond = sync.NewCond(&d.mu)
	d.wcond = sync.NewCond(&d.wmu)
	d.tables = &tableCache{dir: dir, cache: d.cache, m: &d.m, open: map[uint64]*table{}}

	man, v, existed, err := recoverManifest(dir, d)
	if err != nil {
		return nil, err
	}
	d.man = man
	d.lastSeq = man.lastSeq
	if existed {
		for l := range v.files {
			for _, f := range v.files[l] {
				f.refs = 0
			}
		}
	}
	if err := d.replayLogs(&v); err != nil {
		d.tables.closeAll()
		return nil, err
	}
	// New WAL, then a fresh MANIFEST that points at it.
	logNum := man.newFileNum()
	if d.log, err = createLog(fileName(dir, logNum, "log"), logNum); err != nil {
		d.tables.closeAll()
		return nil, err
	}
	man.logNum = logNum
	man.lastSeq = d.lastSeq
	if err := man.rotate(v); err != nil {
		d.log.close()
		d.tables.closeAll()
		return nil, err
	}
	d.installVersion(v)
	d.visibleSeq.Store(d.lastSeq)
	d.mem = newMemtable(logNum)
	d.removeObsoleteFiles()

	d.wg.Add(2)
	go d.flushLoop()
	go d.compactLoop()
	d.maybeScheduleCompaction()
	return d, nil
}

// replayLogs replays WALs not yet covered by tables and writes their
// contents to a new L0 table.
func (d *DB) replayLogs(v **version) error {
	ents, err := os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	var logs []uint64
	for _, e := range ents {
		var n uint64
		if _, err := fmt.Sscanf(e.Name(), "%d.log", &n); err == nil && strings.HasSuffix(e.Name(), ".log") && n >= d.man.logNum {
			logs = append(logs, n)
		}
	}
	sort.Slice(logs, func(i, j int) bool { return logs[i] < logs[j] })
	mem := newMemtable(0)
	for _, n := range logs {
		_, err := readRecords(fileName(d.dir, n, "log"), func(p []byte) error {
			return decodeBatch(p, func(seq uint64, k kind, key, val []byte) {
				mem.add(seq, k, key, val)
				d.lastSeq = max(d.lastSeq, seq)
			})
		})
		if err != nil {
			return fmt.Errorf("lsm: replay log %d: %w", n, err)
		}
	}
	if mem.empty() {
		return nil
	}
	meta, err := d.writeL0(mem)
	if err != nil {
		return err
	}
	e := &versionEdit{added: []addedFile{{0, meta}}}
	*v = e.apply(*v, d)
	return nil
}

// writeL0 writes a memtable out as a new table file.
func (d *DB) writeL0(mem *memtable) (*fileMeta, error) {
	num := d.man.newFileNum()
	tb, err := newTableBuilder(fileName(d.dir, num, "sst"), &d.opts)
	if err != nil {
		return nil, err
	}
	it := mem.newIter()
	for it.First(); it.Valid(); it.Next() {
		tb.add(it.Key(), it.Value())
	}
	size, err := tb.finish()
	if err != nil {
		os.Remove(fileName(d.dir, num, "sst"))
		return nil, err
	}
	d.m.flushes.Add(1)
	d.m.flushBytes.Add(size)
	return &fileMeta{num: num, size: size, smallest: tb.smallest, largest: append([]byte(nil), tb.largest...)}, nil
}

// installVersion makes v current; caller holds d.mu (or is in Open).
func (d *DB) installVersion(v *version) {
	d.obsMu.Lock()
	for l := range v.files {
		for _, f := range v.files[l] {
			f.refs++
		}
	}
	d.obsMu.Unlock()
	v.refs.Store(1)
	old := d.current
	d.current = v
	if old != nil {
		old.unref()
	}
}

// releaseFiles drops a dead version's file refs and deletes files that
// no live version references any more.
func (d *DB) releaseFiles(v *version) {
	var dead []uint64
	d.obsMu.Lock()
	for l := range v.files {
		for _, f := range v.files[l] {
			if f.refs--; f.refs == 0 {
				dead = append(dead, f.num)
			}
		}
	}
	d.obsMu.Unlock()
	for _, n := range dead {
		d.tables.evict(n)
		d.cache.evictFile(n)
		os.Remove(fileName(d.dir, n, "sst"))
	}
}

// removeObsoleteFiles deletes files not referenced by the current state
// (old WALs, old MANIFESTs, orphaned tables from crashed compactions).
func (d *DB) removeObsoleteFiles() {
	live := map[uint64]bool{}
	for l := range d.current.files {
		for _, f := range d.current.files[l] {
			live[f.num] = true
		}
	}
	ents, _ := os.ReadDir(d.dir)
	for _, e := range ents {
		name := e.Name()
		var n uint64
		switch {
		case strings.HasSuffix(name, ".log"):
			if _, err := fmt.Sscanf(name, "%d.log", &n); err == nil && n < d.man.logNum {
				os.Remove(filepath.Join(d.dir, name))
			}
		case strings.HasSuffix(name, ".sst"):
			if _, err := fmt.Sscanf(name, "%d.sst", &n); err == nil && !live[n] {
				os.Remove(filepath.Join(d.dir, name))
			}
		case strings.HasPrefix(name, "MANIFEST-"):
			if name != manifestName(d.man.num) {
				os.Remove(filepath.Join(d.dir, name))
			}
		case name == "CURRENT.tmp":
			os.Remove(filepath.Join(d.dir, name))
		}
	}
}

// ---- write path ----

func (d *DB) Put(key, value []byte) error {
	b := storage.Batch{Ops: []storage.Op{{Kind: storage.OpPut, Key: key, Value: value}}}
	return d.Apply(&b, false)
}

func (d *DB) Delete(key []byte) error {
	b := storage.Batch{Ops: []storage.Op{{Kind: storage.OpDelete, Key: key}}}
	return d.Apply(&b, false)
}

// Apply commits a batch atomically. Concurrent callers are grouped: the
// queue head becomes leader, writes every queued batch to the WAL with one
// write (and one fsync if any member asked for sync), applies them to the
// memtable, and wakes the group.
func (d *DB) Apply(b *storage.Batch, sync bool) error {
	if b == nil || len(b.Ops) == 0 {
		return d.checkOpen()
	}
	return d.commit(&writer{b: b, sync: sync})
}

func (d *DB) checkOpen() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	return nil
}

func (d *DB) commit(w *writer) error {
	d.wmu.Lock()
	d.wq = append(d.wq, w)
	for !w.done && d.wq[0] != w {
		d.wcond.Wait()
	}
	if w.done {
		d.wmu.Unlock()
		return w.err
	}
	// Leader: take a group of plain writes (special ops go alone).
	group := d.wq[:1]
	if !w.flush && !w.close {
		size := 0
		for _, x := range d.wq[1:] {
			if x.flush || x.close || size > 1<<20 {
				break
			}
			group = d.wq[:len(group)+1]
			size += len(x.b.Ops) * 32
		}
	}
	group = append([]*writer(nil), group...)
	d.wmu.Unlock()

	err := d.leaderWrite(w, group)

	d.wmu.Lock()
	for _, x := range group {
		x.err, x.done = err, true
	}
	d.wq = d.wq[len(group):]
	d.wcond.Broadcast()
	d.wmu.Unlock()
	return err
}

func (d *DB) leaderWrite(w *writer, group []*writer) error {
	if w.close {
		d.mu.Lock()
		d.closed = true
		d.bgCond.Broadcast()
		d.mu.Unlock()
		return nil
	}
	if err := d.makeRoomForWrite(w.flush); err != nil {
		return err
	}
	if w.flush {
		return nil
	}
	seq := d.lastSeq + 1
	doSync := false
	d.wbuf = d.wbuf[:0]
	for _, x := range group {
		d.wbuf = append(d.wbuf, encodeBatch(nil, seq, x.b))
		seq += uint64(len(x.b.Ops))
		doSync = doSync || x.sync
	}
	if err := d.log.write(d.wbuf...); err != nil {
		return d.setBgErr(fmt.Errorf("lsm: wal write: %w", err))
	}
	d.m.walGroups.Add(1)
	for _, p := range d.wbuf {
		d.m.walBytes.Add(uint64(len(p) + recHeader))
	}
	if doSync {
		if err := d.log.sync(); err != nil {
			return d.setBgErr(fmt.Errorf("lsm: wal sync: %w", err))
		}
		d.m.walSyncs.Add(1)
		for _, x := range group {
			if x.sync {
				d.m.syncWrites.Add(1)
			}
		}
	}
	seq = d.lastSeq + 1
	for _, x := range group {
		for _, op := range x.b.Ops {
			k := kindSet
			if op.Kind == storage.OpDelete {
				k = kindDelete
			}
			d.mem.add(seq, k, op.Key, op.Value)
			seq++
		}
	}
	d.lastSeq = seq - 1
	d.visibleSeq.Store(d.lastSeq)
	return nil
}

func (d *DB) setBgErr(err error) error {
	d.mu.Lock()
	if d.bgErr == nil {
		d.bgErr = err
	}
	d.bgCond.Broadcast()
	d.mu.Unlock()
	return err
}

// makeRoomForWrite applies backpressure and rotates the memtable when
// full. Runs on the commit leader only.
func (d *DB) makeRoomForWrite(force bool) error {
	slowed := false
	start := time.Now()
	stalled := false
	defer func() {
		if stalled {
			d.m.stalls.Add(1)
			d.m.stallNanos.Add(uint64(time.Since(start)))
		}
	}()
	d.mu.Lock()
	defer d.mu.Unlock()
	for {
		switch {
		case d.closed:
			return ErrClosed
		case d.bgErr != nil:
			return d.bgErr
		case !force && !slowed && len(d.current.files[0]) >= d.opts.L0SlowdownTrigger:
			// Soft limit: delay this write a little to let compaction catch up.
			slowed, stalled = true, true
			d.mu.Unlock()
			time.Sleep(time.Millisecond)
			d.mu.Lock()
		case !force && d.mem.size.Load() < int64(d.opts.MemtableSize):
			return nil
		case force && d.mem.empty():
			return nil
		case d.imm != nil:
			// Previous memtable still flushing.
			stalled = true
			d.bgCond.Wait()
		case !d.opts.DisableCompaction && len(d.current.files[0]) >= d.opts.L0StopTrigger:
			stalled = true
			d.signal(d.compactCh)
			d.bgCond.Wait()
		default:
			num := d.man.newFileNum()
			lw, err := createLog(fileName(d.dir, num, "log"), num)
			if err != nil {
				return err
			}
			old := d.log
			d.log = lw
			old.close()
			d.imm = d.mem
			d.mem = newMemtable(num)
			d.signal(d.flushCh)
			force = false
		}
	}
}

func (d *DB) signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// ---- read path ----

type readState struct {
	mem, imm *memtable
	v        *version
}

func (d *DB) acquire() (readState, uint64) {
	d.mu.Lock()
	rs := readState{d.mem, d.imm, d.current}
	rs.v.ref()
	seq := d.visibleSeq.Load()
	d.mu.Unlock()
	return rs, seq
}

func (d *DB) Get(key []byte) ([]byte, error) {
	rs, seq := d.acquire()
	defer rs.v.unref()
	return d.get(rs, key, seq)
}

func (d *DB) get(rs readState, key []byte, seq uint64) ([]byte, error) {
	var scratch [64]byte
	for _, m := range []*memtable{rs.mem, rs.imm} {
		if m == nil {
			continue
		}
		if v, found, del := m.get(key, seq, scratch[:0]); found {
			if del {
				return nil, storage.ErrNotFound
			}
			return append([]byte(nil), v...), nil
		}
	}
	ik := makeIKey(scratch[:0], key, seq, kindMax)
	h := bloomHash(key)
	check := func(f *fileMeta) ([]byte, bool, error) {
		t, err := d.tables.get(f.num)
		if err != nil {
			return nil, false, err
		}
		v, k, found, err := t.get(ik, h)
		if err != nil || !found {
			return nil, false, err
		}
		if k == kindDelete {
			return nil, true, storage.ErrNotFound
		}
		return append([]byte(nil), v...), true, nil
	}
	for _, f := range rs.v.files[0] {
		if !f.overlaps(key, key) {
			continue
		}
		if v, done, err := check(f); done || err != nil {
			return v, err
		}
	}
	for l := 1; l < numLevels; l++ {
		fs := rs.v.files[l]
		i := sort.Search(len(fs), func(i int) bool { return string(userKey(fs[i].largest)) >= string(key) })
		if i < len(fs) && fs[i].overlaps(key, key) {
			if v, done, err := check(fs[i]); done || err != nil {
				return v, err
			}
		}
	}
	return nil, storage.ErrNotFound
}

func (d *DB) NewIter(lo, hi []byte) storage.Iterator {
	rs, seq := d.acquire()
	return d.newIter(rs, seq, lo, hi, func() { rs.v.unref() })
}

func (d *DB) newIter(rs readState, seq uint64, lo, hi []byte, release func()) *dbIter {
	var its []internalIterator
	its = append(its, rs.mem.newIter())
	if rs.imm != nil {
		its = append(its, rs.imm.newIter())
	}
	for _, f := range rs.v.files[0] {
		if t, err := d.tables.get(f.num); err == nil {
			its = append(its, t.newIter(true))
		} else {
			its = append(its, &errIter{err})
		}
	}
	for l := 1; l < numLevels; l++ {
		if len(rs.v.files[l]) > 0 {
			its = append(its, &levelIter{db: d, files: rs.v.files[l], fill: true})
		}
	}
	cp := func(b []byte) []byte {
		if b == nil {
			return nil
		}
		return append([]byte{}, b...)
	}
	return &dbIter{it: newMergingIter(its), seq: seq, lo: cp(lo), hi: cp(hi), release: release}
}

type errIter struct{ err error }

func (e *errIter) First()        {}
func (e *errIter) Last()         {}
func (e *errIter) SeekGE([]byte) {}
func (e *errIter) SeekLT([]byte) {}
func (e *errIter) Next()         {}
func (e *errIter) Prev()         {}
func (e *errIter) Valid() bool   { return false }
func (e *errIter) Key() []byte   { return nil }
func (e *errIter) Value() []byte { return nil }
func (e *errIter) Close() error  { return e.err }

// snapshot pins a seq; compaction keeps every version it can see.
type snapshot struct {
	d      *DB
	seq    uint64
	closed atomic.Bool
}

func (d *DB) NewSnapshot() storage.Snapshot {
	d.mu.Lock()
	seq := d.visibleSeq.Load()
	d.snapshots[seq]++
	d.mu.Unlock()
	return &snapshot{d: d, seq: seq}
}

func (s *snapshot) Get(key []byte) ([]byte, error) {
	rs, _ := s.d.acquire()
	defer rs.v.unref()
	return s.d.get(rs, key, s.seq)
}

func (s *snapshot) NewIter(lo, hi []byte) storage.Iterator {
	rs, _ := s.d.acquire()
	return s.d.newIter(rs, s.seq, lo, hi, func() { rs.v.unref() })
}

func (s *snapshot) Close() {
	if s.closed.Swap(true) {
		return
	}
	s.d.mu.Lock()
	if s.d.snapshots[s.seq]--; s.d.snapshots[s.seq] <= 0 {
		delete(s.d.snapshots, s.seq)
	}
	s.d.mu.Unlock()
}

// smallestSnapshot is the oldest seq any reader may still ask for.
func (d *DB) smallestSnapshot() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.visibleSeq.Load()
	for seq := range d.snapshots {
		s = min(s, seq)
	}
	return s
}

// ---- lifecycle ----

// Flush rotates the memtable and waits until it is written to an L0 table.
func (d *DB) Flush() error {
	if err := d.commit(&writer{flush: true}); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for d.imm != nil && d.bgErr == nil && !d.closed {
		d.bgCond.Wait()
	}
	if d.closed {
		return ErrClosed
	}
	return d.bgErr
}

// Close stops background work and closes files. Unflushed memtable data
// stays in the WAL and is replayed on the next Open.
func (d *DB) Close() error {
	if d.closeOnce.Swap(true) {
		return ErrClosed
	}
	d.commit(&writer{close: true}) // waits for in-flight writes
	close(d.closeCh)
	d.wg.Wait()
	err := d.log.close()
	d.manifestMu.Lock()
	if e := d.man.w.close(); e != nil && err == nil {
		err = e
	}
	d.manifestMu.Unlock()
	d.tables.closeAll()
	return err
}

// ---- table cache ----

type tableCache struct {
	dir   string
	cache *blockCache
	m     *metrics
	mu    sync.RWMutex
	open  map[uint64]*table
}

func (tc *tableCache) get(num uint64) (*table, error) {
	tc.mu.RLock()
	t, ok := tc.open[num]
	tc.mu.RUnlock()
	if ok {
		return t, nil
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if t, ok := tc.open[num]; ok {
		return t, nil
	}
	t, err := openTable(fileName(tc.dir, num, "sst"), num, tc.cache, tc.m)
	if err != nil {
		return nil, err
	}
	tc.open[num] = t
	return t, nil
}

func (tc *tableCache) evict(num uint64) {
	tc.mu.Lock()
	t := tc.open[num]
	delete(tc.open, num)
	tc.mu.Unlock()
	if t != nil {
		t.close()
	}
}

func (tc *tableCache) closeAll() {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	for n, t := range tc.open {
		t.close()
		delete(tc.open, n)
	}
}

// ---- metrics ----

// Metrics is a point-in-time view of engine statistics.
type Metrics struct {
	BloomChecks    uint64 // table lookups that consulted a filter
	BloomUseful    uint64 // lookups a filter answered "absent" (no block read)
	BloomFalsePos  uint64 // filter said "maybe" but the key was absent
	CacheHits      uint64
	CacheMisses    uint64
	CacheHitRate   float64
	CacheBytes     int64
	Flushes        uint64
	FlushBytes     uint64
	Compactions    uint64
	CompactRead    uint64 // bytes read by compactions
	CompactWritten uint64 // bytes written by compactions
	WALBytes       uint64
	WALGroups      uint64 // leader commits (each one write syscall)
	WALSyncs       uint64 // fsyncs issued
	SyncWrites     uint64 // Apply(sync=true) calls satisfied (>= WALSyncs with group commit)
	WriteStalls    uint64
	StallTime      time.Duration
	LevelFiles     [numLevels]int
	LevelBytes     [numLevels]uint64
	MemtableBytes  int64
	SeqNum         uint64
}

func (d *DB) Metrics() Metrics {
	var m Metrics
	m.BloomChecks = d.m.bloomChecks.Load()
	m.BloomUseful = d.m.bloomUseful.Load()
	if tp := d.m.bloomTruePos.Load(); m.BloomChecks >= m.BloomUseful+tp {
		m.BloomFalsePos = m.BloomChecks - m.BloomUseful - tp
	}
	m.CacheHits, m.CacheMisses = d.cache.hits.Load(), d.cache.misses.Load()
	if t := m.CacheHits + m.CacheMisses; t > 0 {
		m.CacheHitRate = float64(m.CacheHits) / float64(t)
	}
	m.CacheBytes = d.cache.usedBytes()
	m.Flushes, m.FlushBytes = d.m.flushes.Load(), d.m.flushBytes.Load()
	m.Compactions = d.m.compactions.Load()
	m.CompactRead, m.CompactWritten = d.m.compactRead.Load(), d.m.compactWrite.Load()
	m.WALBytes, m.WALGroups, m.WALSyncs = d.m.walBytes.Load(), d.m.walGroups.Load(), d.m.walSyncs.Load()
	m.SyncWrites = d.m.syncWrites.Load()
	m.WriteStalls, m.StallTime = d.m.stalls.Load(), time.Duration(d.m.stallNanos.Load())
	d.mu.Lock()
	for l := 0; l < numLevels; l++ {
		m.LevelFiles[l] = len(d.current.files[l])
		m.LevelBytes[l] = d.current.levelBytes(l)
	}
	m.MemtableBytes = d.mem.size.Load()
	if d.imm != nil {
		m.MemtableBytes += d.imm.size.Load()
	}
	d.mu.Unlock()
	m.SeqNum = d.visibleSeq.Load()
	return m
}

func (m Metrics) String() string {
	return fmt.Sprintf("levels=%v bloom useful=%d/%d fp=%d cache hit=%.1f%% flushes=%d compactions=%d read=%dB written=%dB wal syncs=%d syncWrites=%d stalls=%d (%v)",
		m.LevelFiles, m.BloomUseful, m.BloomChecks, m.BloomFalsePos, 100*m.CacheHitRate,
		m.Flushes, m.Compactions, m.CompactRead, m.CompactWritten, m.WALSyncs, m.SyncWrites, m.WriteStalls, m.StallTime)
}
