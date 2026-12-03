package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/storage"
	"github.com/Otheneus/distsql/pkg/storage/storagetest"
)

// smallOpts forces frequent flushes, multiple levels and many blocks.
func smallOpts() Options {
	return Options{
		MemtableSize:      32 << 10,
		BlockSize:         512,
		BlockCacheSize:    256 << 10,
		BaseLevelSize:     64 << 10,
		TargetFileSize:    32 << 10,
		L0StopTrigger:     8,
		L0SlowdownTrigger: 6,
	}
}

func openT(t testing.TB, dir string, o Options) *DB {
	t.Helper()
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Engine { return openT(t, t.TempDir(), smallOpts()) })
}

func TestConformanceDefaultOpts(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Engine { return openT(t, t.TempDir(), Options{}) })
}

func key(i int) []byte { return []byte(fmt.Sprintf("key%08d", i)) }

func verify(t *testing.T, r storage.Reader, m map[string]string) {
	t.Helper()
	for k, v := range m {
		got, err := r.Get([]byte(k))
		if err != nil || string(got) != v {
			t.Fatalf("Get(%s) = %q, %v; want %q", k, got, err, v)
		}
	}
	n := 0
	it := r.NewIter(nil, nil)
	var prev []byte
	for it.First(); it.Valid(); it.Next() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("out of order %q >= %q", prev, it.Key())
		}
		prev = append(prev[:0], it.Key()...)
		if m[string(it.Key())] != string(it.Value()) {
			t.Fatalf("scan %q = %q want %q", it.Key(), it.Value(), m[string(it.Key())])
		}
		n++
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if n != len(m) {
		t.Fatalf("scan saw %d keys, want %d", n, len(m))
	}
}

func TestReopenWithoutFlush(t *testing.T) {
	dir := t.TempDir()
	m := map[string]string{}
	d := openT(t, dir, smallOpts())
	for i := 0; i < 3000; i++ { // spans several memtables
		k, v := key(i%1000), fmt.Sprintf("v%d", i)
		if err := d.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		m[string(k)] = v
	}
	for i := 0; i < 1000; i += 7 {
		d.Delete(key(i))
		delete(m, string(key(i)))
	}
	seq := d.Metrics().SeqNum
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 3; round++ {
		d = openT(t, dir, smallOpts())
		verify(t, d, m)
		if got := d.Metrics().SeqNum; got < seq {
			t.Fatalf("seq went backwards: %d < %d", got, seq)
		}
		// Overwrites after reopen must win over recovered data.
		k := string(key(round))
		m[k] = fmt.Sprintf("round%d", round)
		d.Put([]byte(k), []byte(m[k]))
		seq = d.Metrics().SeqNum
		d.Close()
	}
	d = openT(t, dir, smallOpts())
	verify(t, d, m)
	d.Close()
}

func lastLog(t *testing.T, dir string) string {
	ents, _ := os.ReadDir(dir)
	var logs []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".log") {
			logs = append(logs, e.Name())
		}
	}
	sort.Strings(logs)
	if len(logs) == 0 {
		t.Fatal("no log")
	}
	return filepath.Join(dir, logs[len(logs)-1])
}

func TestTruncatedWALTail(t *testing.T) {
	for _, chop := range []int{1, 5, 9, 20} {
		t.Run(fmt.Sprint(chop), func(t *testing.T) {
			dir := t.TempDir()
			d := openT(t, dir, Options{})
			for i := 0; i < 100; i++ {
				var b storage.Batch
				for j := 0; j < 5; j++ {
					b.Put(key(i*5+j), []byte(fmt.Sprint(i)))
				}
				if err := d.Apply(&b, true); err != nil {
					t.Fatal(err)
				}
			}
			d.Close()
			// Tear the last record: drop some bytes and append garbage.
			p := lastLog(t, dir)
			st, _ := os.Stat(p)
			if err := os.Truncate(p, st.Size()-int64(chop)); err != nil {
				t.Fatal(err)
			}
			f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
			f.Write([]byte{0xde, 0xad})
			f.Close()

			d = openT(t, dir, Options{})
			for i := 0; i < 500; i++ {
				v, err := d.Get(key(i))
				switch {
				case i < 495 && (err != nil || string(v) != fmt.Sprint(i/5)):
					t.Fatalf("key %d lost: %q %v", i, v, err)
				case i >= 495 && !errors.Is(err, storage.ErrNotFound):
					t.Fatalf("torn batch partially applied: key %d = %q %v", i, v, err)
				}
			}
			// New writes after recovery are durable too.
			d.Apply(&storage.Batch{Ops: []storage.Op{{Kind: storage.OpPut, Key: []byte("after"), Value: []byte("x")}}}, true)
			d.Close()
			d = openT(t, dir, Options{})
			if v, err := d.Get([]byte("after")); err != nil || string(v) != "x" {
				t.Fatalf("post-recovery write lost: %q %v", v, err)
			}
			d.Close()
		})
	}
}

func TestCorruptManifestTail(t *testing.T) {
	dir := t.TempDir()
	d := openT(t, dir, smallOpts())
	m := map[string]string{}
	for i := 0; i < 5000; i++ {
		m[string(key(i))] = fmt.Sprint(i)
		d.Put(key(i), []byte(fmt.Sprint(i)))
	}
	d.Flush()
	d.Close()
	cur, _ := os.ReadFile(filepath.Join(dir, "CURRENT"))
	f, _ := os.OpenFile(filepath.Join(dir, strings.TrimSpace(string(cur))), os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{1, 2, 3, 4, 200, 0, 0, 0, 9}) // torn record
	f.Close()
	d = openT(t, dir, smallOpts())
	verify(t, d, m)
	d.Close()
}

func tableEntries(t *testing.T, d *DB) (entries, tombstones int) {
	d.mu.Lock()
	v := d.current
	v.ref()
	d.mu.Unlock()
	defer v.unref()
	for l := range v.files {
		for _, f := range v.files[l] {
			tb, err := d.tables.get(f.num)
			if err != nil {
				t.Fatal(err)
			}
			it := tb.newIter(false)
			for it.First(); it.Valid(); it.Next() {
				entries++
				if _, _, k := parseIKey(it.Key()); k == kindDelete {
					tombstones++
				}
			}
		}
	}
	return
}

func TestCompactionDropsTombstonesRespectingSnapshots(t *testing.T) {
	d := openT(t, t.TempDir(), smallOpts())
	defer d.Close()
	for i := 0; i < 2000; i++ {
		d.Put(key(i), []byte("v1"))
	}
	for i := 0; i < 2000; i++ {
		d.Put(key(i), []byte("v2"))
	}
	snap := d.NewSnapshot()
	for i := 0; i < 2000; i++ {
		d.Delete(key(i))
	}
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	// Snapshot pins v2 and the tombstones; v1 is shadowed for everyone.
	entries, tombs := tableEntries(t, d)
	if entries != 4000 || tombs != 2000 {
		t.Fatalf("with snapshot: entries=%d tombstones=%d, want 4000/2000", entries, tombs)
	}
	for i := 0; i < 2000; i += 97 {
		if v, err := snap.Get(key(i)); err != nil || string(v) != "v2" {
			t.Fatalf("snapshot Get = %q %v", v, err)
		}
		if _, err := d.Get(key(i)); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("deleted key visible: %v", err)
		}
	}
	snap.Close()
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	if entries, _ := tableEntries(t, d); entries != 0 {
		t.Fatalf("after snapshot release: %d entries remain", entries)
	}
	m := d.Metrics()
	if m.Compactions == 0 || m.CompactWritten == 0 {
		t.Fatalf("metrics not updated: %v", m)
	}
}

func countSST(dir string) int {
	ents, _ := os.ReadDir(dir)
	n := 0
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			n++
		}
	}
	return n
}

func TestFilesKeptWhileIteratorLive(t *testing.T) {
	dir := t.TempDir()
	d := openT(t, dir, smallOpts())
	defer d.Close()
	m := map[string]string{}
	for i := 0; i < 3000; i++ {
		m[string(key(i))] = "a"
		d.Put(key(i), []byte("a"))
	}
	d.Flush()
	it := d.NewIter(nil, nil)
	snapFiles := countSST(dir)
	for i := 0; i < 3000; i++ {
		d.Put(key(i), []byte("b"))
	}
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.First(); it.Valid(); it.Next() {
		if string(it.Value()) != "a" {
			t.Fatalf("iterator sees %q", it.Value())
		}
		n++
	}
	if n != 3000 {
		t.Fatalf("iterator saw %d", n)
	}
	if countSST(dir) < snapFiles {
		t.Fatalf("files deleted under live iterator")
	}
	it.Close()
	live := 0
	for _, f := range d.Metrics().LevelFiles {
		live += f
	}
	if got := countSST(dir); got != live {
		t.Fatalf("after iterator close: %d sst files on disk, %d live", got, live)
	}
}

func TestConcurrentWritesReadsCompaction(t *testing.T) {
	d := openT(t, t.TempDir(), smallOpts())
	const writers, perWriter = 4, 4000
	var wg sync.WaitGroup
	var stop atomic.Bool
	var failed atomic.Value
	fail := func(f string, a ...any) { failed.CompareAndSwap(nil, fmt.Sprintf(f, a...)) }

	// Writer w owns keys w*N..w*N+N; value encodes a version counter that
	// only increases, so readers can check monotonicity.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 1))
			for i := 0; i < perWriter; i++ {
				k := key(w*1000 + r.IntN(1000))
				var b storage.Batch
				b.Put(k, []byte(fmt.Sprintf("%08d", i)))
				// Mirror key in the same batch: atomicity check.
				b.Put(append([]byte("m"), k...), []byte(fmt.Sprintf("%08d", i)))
				if err := d.Apply(&b, i%100 == 0); err != nil {
					fail("apply: %v", err)
					return
				}
			}
		}(w)
	}
	var rwg sync.WaitGroup
	// Point readers: versions per key never go backwards.
	for g := 0; g < 2; g++ {
		rwg.Add(1)
		go func(g int) {
			defer rwg.Done()
			seen := map[string]string{}
			r := rand.New(rand.NewPCG(uint64(g), 9))
			for !stop.Load() {
				k := string(key(r.IntN(writers * 1000)))
				v, err := d.Get([]byte(k))
				if errors.Is(err, storage.ErrNotFound) {
					if seen[k] != "" {
						fail("key %s disappeared", k)
					}
					continue
				}
				if err != nil {
					fail("get: %v", err)
					return
				}
				if string(v) < seen[k] {
					fail("key %s went back %s -> %s", k, seen[k], v)
				}
				seen[k] = string(v)
			}
		}(g)
	}
	// Snapshot readers: a snapshot's scan is repeatable and batches are atomic.
	for g := 0; g < 2; g++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for !stop.Load() {
				s := d.NewSnapshot()
				scan := func(lo, hi string) map[string]string {
					out := map[string]string{}
					it := s.NewIter([]byte(lo), []byte(hi))
					for it.Last(); it.Valid(); it.Prev() {
						out[string(it.Key())] = string(it.Value())
					}
					if err := it.Close(); err != nil {
						fail("iter: %v", err)
					}
					return out
				}
				a := scan("key", "kez")
				mirror := scan("mkey", "mkez")
				time.Sleep(time.Millisecond)
				b := scan("key", "kez")
				if len(a) != len(b) || len(a) != len(mirror) {
					fail("snapshot not repeatable/atomic: %d %d %d", len(a), len(b), len(mirror))
				}
				for k, v := range a {
					if b[k] != v || mirror["m"+k] != v {
						fail("snapshot mismatch at %s: %s %s %s", k, v, b[k], mirror["m"+k])
						break
					}
				}
				s.Close()
			}
		}()
	}
	wg.Wait()
	stop.Store(true)
	rwg.Wait()
	if f := failed.Load(); f != nil {
		t.Fatal(f)
	}
	m := d.Metrics()
	t.Logf("metrics: %v", m)
	if m.Compactions == 0 {
		t.Fatal("no compactions ran")
	}
	deep := 0
	for l := 1; l < numLevels; l++ {
		deep += m.LevelFiles[l]
	}
	if deep == 0 {
		t.Fatal("nothing below L0")
	}
	// Final state equals a sequential replay; check it survives reopen.
	final := map[string]string{}
	it := d.NewIter(nil, nil)
	for it.First(); it.Valid(); it.Next() {
		final[string(it.Key())] = string(it.Value())
	}
	it.Close()
	dir := d.dir
	d.Close()
	d = openT(t, dir, smallOpts())
	verify(t, d, final)
	d.Close()
}

func TestGroupCommit(t *testing.T) {
	d := openT(t, t.TempDir(), Options{})
	defer d.Close()
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				var b storage.Batch
				b.Put(key(g*100+i), []byte("v"))
				if err := d.Apply(&b, true); err != nil {
					t.Error(err)
				}
			}
		}(g)
	}
	wg.Wait()
	m := d.Metrics()
	t.Logf("sync writes=%d fsyncs=%d", m.SyncWrites, m.WALSyncs)
	if m.SyncWrites != 1600 || m.WALSyncs >= m.SyncWrites {
		t.Fatalf("no group commit: %d writes, %d syncs", m.SyncWrites, m.WALSyncs)
	}
}

func TestWriteStall(t *testing.T) {
	o := smallOpts()
	o.DisableCompaction = true
	o.L0SlowdownTrigger = 2
	d := openT(t, t.TempDir(), o)
	defer d.Close()
	for i := 0; i < 3; i++ {
		d.Put(key(i), []byte("x"))
		d.Flush()
	}
	before := d.Metrics().WriteStalls
	d.Put(key(99), []byte("x"))
	if d.Metrics().WriteStalls <= before {
		t.Fatal("expected a write stall with L0 over the slowdown trigger")
	}
}

func TestBloomFPR(t *testing.T) {
	o := Options{}
	o.setDefaults()
	path := filepath.Join(t.TempDir(), "000001.sst")
	tb, err := newTableBuilder(path, &o)
	if err != nil {
		t.Fatal(err)
	}
	const n = 20000
	for i := 0; i < n; i++ {
		tb.add(makeIKey(nil, key(i), 1, kindSet), []byte("v"))
	}
	if _, err := tb.finish(); err != nil {
		t.Fatal(err)
	}
	var m metrics
	tbl, err := openTable(path, 1, newBlockCache(1<<20), &m)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.close()
	for i := 0; i < n; i++ {
		ik := makeIKey(nil, key(i), maxSeq, kindMax)
		if _, _, found, err := tbl.get(ik, bloomHash(key(i))); !found || err != nil {
			t.Fatalf("present key %d not found: %v", i, err)
		}
	}
	fp := 0
	const probes = 200000
	for i := 0; i < probes; i++ {
		k := []byte(fmt.Sprintf("absent%09d", i))
		if bloomMayContain(tbl.filter, bloomHash(k)) {
			fp++
		}
	}
	rate := float64(fp) / probes
	t.Logf("bloom FPR at 10 bits/key: %.3f%%", 100*rate)
	if rate > 0.015 {
		t.Fatalf("FPR %.4f too high", rate)
	}
}

func TestBloomAndCacheMetrics(t *testing.T) {
	d := openT(t, t.TempDir(), smallOpts())
	defer d.Close()
	for i := 0; i < 5000; i += 2 {
		d.Put(key(i), []byte("v"))
	}
	d.Compact()
	for r := 0; r < 2; r++ {
		for i := 0; i < 5000; i++ {
			_, err := d.Get(key(i))
			if (i%2 == 0) != (err == nil) {
				t.Fatalf("key %d: %v", i, err)
			}
		}
	}
	m := d.Metrics()
	t.Logf("%v", m)
	if m.BloomUseful < 4000 {
		t.Fatalf("bloom useful=%d, expected most of 5000 absent lookups", m.BloomUseful)
	}
	if m.CacheHitRate < 0.5 {
		t.Fatalf("cache hit rate %.2f", m.CacheHitRate)
	}
}

func TestCorruptBlockDetected(t *testing.T) {
	dir := t.TempDir()
	d := openT(t, dir, Options{})
	for i := 0; i < 1000; i++ {
		d.Put(key(i), bytes.Repeat([]byte("x"), 50))
	}
	d.Flush()
	d.Close()
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			p := filepath.Join(dir, e.Name())
			b, _ := os.ReadFile(p)
			b[100] ^= 0xff
			os.WriteFile(p, b, 0o644)
		}
	}
	d = openT(t, dir, Options{})
	defer d.Close()
	if _, err := d.Get(key(0)); err == nil || errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected checksum error, got %v", err)
	}
	it := d.NewIter(nil, nil)
	for it.First(); it.Valid(); it.Next() {
	}
	if err := it.Close(); err == nil {
		t.Fatal("iterator did not report corruption")
	}
}
