package kvapi

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// MemDB is a single-process snapshot-isolation DB for SQL-layer tests.
// Multi-version map, first-committer-wins on write-write conflicts.
type MemDB struct {
	mu      sync.Mutex
	clock   uint64
	vers    map[string][]memVer // ascending ts
	nextTxn atomic.Uint64
}

type memVer struct {
	ts  uint64
	val []byte // nil = tombstone
}

func NewMemDB() *MemDB { return &MemDB{vers: map[string][]memVer{}} }

func (db *MemDB) Begin(_ context.Context, iso Isolation) (Txn, error) {
	db.mu.Lock()
	ts := db.clock
	db.mu.Unlock()
	return &memTxn{db: db, readTS: ts, writes: map[string][]byte{}, id: fmt.Sprintf("mem-%d", db.nextTxn.Add(1))}, nil
}

func (db *MemDB) readAt(k string, ts uint64) []byte {
	vs := db.vers[k]
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].ts <= ts {
			return vs[i].val
		}
	}
	return nil
}

type memTxn struct {
	db     *MemDB
	readTS uint64
	writes map[string][]byte // nil value = delete
	done   bool
	id     string
}

var tomb = []byte(nil)

func (t *memTxn) ID() string { return t.id }

func (t *memTxn) Get(_ context.Context, key []byte) ([]byte, bool, error) {
	if v, ok := t.writes[string(key)]; ok {
		return v, v != nil, nil
	}
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	v := t.db.readAt(string(key), t.readTS)
	return v, v != nil, nil
}

func (t *memTxn) Put(_ context.Context, k, v []byte) error {
	t.writes[string(k)] = append([]byte{}, v...)
	return nil
}

func (t *memTxn) CPut(ctx context.Context, k, v, exp []byte) error {
	cur, _, _ := t.Get(ctx, k)
	if !bytes.Equal(cur, exp) || (cur == nil) != (exp == nil) {
		return ErrConditionFailed
	}
	return t.Put(ctx, k, v)
}

func (t *memTxn) Delete(_ context.Context, k []byte) error {
	t.writes[string(k)] = tomb
	return nil
}

func (t *memTxn) DeleteRange(ctx context.Context, lo, hi []byte) error {
	kvs, _ := t.Scan(ctx, lo, hi, 0)
	for _, kv := range kvs {
		t.writes[string(kv.Key)] = tomb
	}
	return nil
}

func (t *memTxn) merged(lo, hi []byte) []KeyValue {
	t.db.mu.Lock()
	m := map[string][]byte{}
	for k := range t.db.vers {
		if inRange([]byte(k), lo, hi) {
			if v := t.db.readAt(k, t.readTS); v != nil {
				m[k] = v
			}
		}
	}
	t.db.mu.Unlock()
	for k, v := range t.writes {
		if inRange([]byte(k), lo, hi) {
			if v == nil {
				delete(m, k)
			} else {
				m[k] = v
			}
		}
	}
	out := make([]KeyValue, 0, len(m))
	for k, v := range m {
		out = append(out, KeyValue{Key: []byte(k), Value: v})
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

func inRange(k, lo, hi []byte) bool {
	return (lo == nil || bytes.Compare(k, lo) >= 0) && (hi == nil || bytes.Compare(k, hi) < 0)
}

func (t *memTxn) Scan(_ context.Context, lo, hi []byte, limit int) ([]KeyValue, error) {
	out := t.merged(lo, hi)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (t *memTxn) ReverseScan(_ context.Context, lo, hi []byte, limit int) ([]KeyValue, error) {
	out := t.merged(lo, hi)
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (t *memTxn) Commit(context.Context) error {
	if t.done {
		return ErrTxnAborted
	}
	t.done = true
	t.db.mu.Lock()
	defer t.db.mu.Unlock()
	for k := range t.writes {
		vs := t.db.vers[k]
		if len(vs) > 0 && vs[len(vs)-1].ts > t.readTS {
			return ErrTxnRetry
		}
	}
	t.db.clock++
	for k, v := range t.writes {
		t.db.vers[k] = append(t.db.vers[k], memVer{ts: t.db.clock, val: v})
	}
	return nil
}

func (t *memTxn) Rollback(context.Context) error { t.done = true; return nil }
