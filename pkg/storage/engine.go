// Package storage defines the local key-value engine contract.
// The LSM engine (pkg/storage/lsm) and the in-memory engine (MemEngine)
// both implement it. Everything above (mvcc, kv, raft log) uses only this.
package storage

import "errors"

// ErrNotFound is returned by Get when the key does not exist.
var ErrNotFound = errors.New("storage: not found")

// Engine is an ordered byte-key store. Keys compare with bytes.Compare.
// All methods are safe for concurrent use.
type Engine interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	// Apply writes a batch atomically. If sync, it is durable on return.
	Apply(b *Batch, sync bool) error
	// NewIter iterates [lo, hi). nil lo = start, nil hi = end.
	// The iterator sees a consistent snapshot taken at creation.
	NewIter(lo, hi []byte) Iterator
	// NewSnapshot returns a read-only point-in-time view.
	NewSnapshot() Snapshot
	// Flush forces in-memory data to disk (no-op for memory engines).
	Flush() error
	Close() error
}

// Reader is the read part shared by Engine and Snapshot.
type Reader interface {
	Get(key []byte) ([]byte, error)
	NewIter(lo, hi []byte) Iterator
}

// Snapshot is a consistent read-only view. Close releases it.
type Snapshot interface {
	Reader
	Close()
}

// Iterator walks keys in order. Usage:
//
//	for it.First(); it.Valid(); it.Next() { it.Key(); it.Value() }
//
// Key/Value slices are only valid until the next move; copy to keep.
type Iterator interface {
	First()
	Last()
	SeekGE(key []byte)
	// SeekLT positions at the last key < key.
	SeekLT(key []byte)
	Next()
	Prev()
	Valid() bool
	Key() []byte
	Value() []byte
	Close() error
}

// OpKind is a batch op type.
type OpKind uint8

const (
	OpPut OpKind = iota + 1
	OpDelete
)

// Op is one batch entry.
type Op struct {
	Kind  OpKind
	Key   []byte
	Value []byte
}

// Batch groups writes to apply atomically.
type Batch struct {
	Ops []Op
}

func (b *Batch) Put(k, v []byte) {
	b.Ops = append(b.Ops, Op{Kind: OpPut, Key: append([]byte(nil), k...), Value: append([]byte(nil), v...)})
}

func (b *Batch) Delete(k []byte) {
	b.Ops = append(b.Ops, Op{Kind: OpDelete, Key: append([]byte(nil), k...)})
}

func (b *Batch) Len() int { return len(b.Ops) }
func (b *Batch) Reset()   { b.Ops = b.Ops[:0] }
