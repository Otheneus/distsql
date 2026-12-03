// Package kvapi is the contract between the SQL layer and the
// distributed transactional KV layer. pkg/kv implements DB for the real
// cluster; MemDB here is a simple single-process stand-in for SQL tests.
package kvapi

import (
	"context"
	"errors"
)

// Isolation level of a transaction.
type Isolation int

const (
	Snapshot Isolation = iota
	Serializable
)

func (i Isolation) String() string {
	if i == Serializable {
		return "SERIALIZABLE"
	}
	return "SNAPSHOT"
}

// KeyValue is a scan result row.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// Retryable errors: the SQL layer (or client) should retry the whole txn.
var (
	ErrTxnRetry   = errors.New("kv: transaction retry required (write conflict)")
	ErrTxnAborted = errors.New("kv: transaction aborted")
)

// IsRetryable reports whether err means "restart the transaction".
func IsRetryable(err error) bool {
	return errors.Is(err, ErrTxnRetry) || errors.Is(err, ErrTxnAborted)
}

// DB starts transactions.
type DB interface {
	Begin(ctx context.Context, iso Isolation) (Txn, error)
}

// Txn is one ACID transaction. Reads see a snapshot at the txn's read
// timestamp plus the txn's own writes. Not safe for concurrent use.
type Txn interface {
	Get(ctx context.Context, key []byte) (value []byte, found bool, err error)
	Put(ctx context.Context, key, value []byte) error
	// CPut writes only if the current value equals expValue (nil = absent).
	// Used for unique index checks. Returns ErrConditionFailed otherwise.
	CPut(ctx context.Context, key, value, expValue []byte) error
	Delete(ctx context.Context, key []byte) error
	// DeleteRange deletes all keys in [lo, hi).
	DeleteRange(ctx context.Context, lo, hi []byte) error
	// Scan returns up to limit rows in [lo, hi) (limit <= 0 = no limit).
	Scan(ctx context.Context, lo, hi []byte, limit int) ([]KeyValue, error)
	// ReverseScan is Scan in descending key order.
	ReverseScan(ctx context.Context, lo, hi []byte, limit int) ([]KeyValue, error)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
	// ID is a unique txn id (debug / history recording).
	ID() string
}

var ErrConditionFailed = errors.New("kv: condition failed")
