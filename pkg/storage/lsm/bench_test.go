package lsm

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/Otheneus/distsql/pkg/storage"
)

const benchKeys = 200_000

func benchKey(dst []byte, i uint64) []byte {
	// 16-byte keys: hashed prefix spreads writes, index suffix keeps them unique.
	dst = binary.BigEndian.AppendUint64(dst[:0], i*0x9e3779b97f4a7c15)
	return binary.BigEndian.AppendUint64(dst, i)
}

var benchVal = make([]byte, 100)

func BenchmarkPut(b *testing.B) {
	d := openT(b, b.TempDir(), Options{})
	defer d.Close()
	var k []byte
	b.SetBytes(116)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k = benchKey(k, uint64(i))
		if err := d.Put(k, benchVal); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(d.Metrics().WriteStalls), "stalls")
}

// BenchmarkPutSyncParallel shows group commit: many concurrent durable
// writers share fsyncs.
func BenchmarkPutSyncParallel(b *testing.B) {
	d := openT(b, b.TempDir(), Options{})
	defer d.Close()
	var ctr uint64
	var mu = make(chan struct{}, 1)
	mu <- struct{}{}
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		<-mu
		base := ctr
		ctr += 1 << 32
		mu <- struct{}{}
		var k []byte
		for i := uint64(0); pb.Next(); i++ {
			k = benchKey(k, base+i)
			var bt storage.Batch
			bt.Ops = append(bt.Ops, storage.Op{Kind: storage.OpPut, Key: k, Value: benchVal})
			if err := d.Apply(&bt, true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.StopTimer()
	m := d.Metrics()
	if m.WALSyncs > 0 {
		b.ReportMetric(float64(m.SyncWrites)/float64(m.WALSyncs), "writes/fsync")
	}
}

func loadedDB(b *testing.B) *DB {
	d := openT(b, b.TempDir(), Options{})
	var bt storage.Batch
	for i := uint64(0); i < benchKeys; i++ {
		bt.Put(benchKey(nil, i), benchVal)
		if bt.Len() == 1000 {
			if err := d.Apply(&bt, false); err != nil {
				b.Fatal(err)
			}
			bt.Reset()
		}
	}
	if err := d.Compact(); err != nil {
		b.Fatal(err)
	}
	return d
}

func BenchmarkGet(b *testing.B) {
	d := loadedDB(b)
	defer d.Close()
	r := rand.New(rand.NewPCG(1, 2))
	var k []byte
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k = benchKey(k, r.Uint64N(benchKeys))
		if _, err := d.Get(k); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(d.Metrics().CacheHitRate*100, "cache-hit%")
}

func BenchmarkGetParallel(b *testing.B) {
	d := loadedDB(b)
	defer d.Close()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewPCG(rand.Uint64(), 2))
		var k []byte
		for pb.Next() {
			k = benchKey(k, r.Uint64N(benchKeys))
			if _, err := d.Get(k); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGetMissing(b *testing.B) {
	d := loadedDB(b)
	defer d.Close()
	var k []byte
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k = benchKey(k, benchKeys+uint64(i))
		if _, err := d.Get(k); err != storage.ErrNotFound {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	m := d.Metrics()
	b.ReportMetric(float64(m.BloomUseful)/float64(max(m.BloomChecks, 1))*100, "bloom-useful%")
}

// BenchmarkScan measures a 100-key range scan from a random start.
func BenchmarkScan(b *testing.B) {
	d := loadedDB(b)
	defer d.Close()
	r := rand.New(rand.NewPCG(3, 4))
	var k []byte
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k = benchKey(k, r.Uint64N(benchKeys))
		it := d.NewIter(nil, nil)
		n := 0
		for it.SeekGE(k); it.Valid() && n < 100; it.Next() {
			n++
		}
		it.Close()
	}
}
