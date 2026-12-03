package catalog

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/encoding"
)

func descKey(id uint64) []byte  { return encoding.EncodeUvarint([]byte{sysPrefix, 'd'}, id) }
func nsKey(name string) []byte  { return append([]byte{sysPrefix, 'n'}, name...) }
func idGenKey() []byte          { return []byte{sysPrefix, 'i'} }
func statsKey(id uint64) []byte { return encoding.EncodeUvarint([]byte{sysPrefix, 's'}, id) }
func leasePrefix(id uint64) []byte {
	return encoding.EncodeUvarint([]byte{sysPrefix, 'l'}, id)
}
func leaseKey(id, version uint64, inst string) []byte {
	return append(encoding.EncodeUvarint(leasePrefix(id), version), inst...)
}

// Txn runs fn in a KV transaction, retrying on retryable errors.
func Txn(ctx context.Context, db kvapi.DB, fn func(txn kvapi.Txn) error) error {
	for attempt := 0; ; attempt++ {
		txn, err := db.Begin(ctx, kvapi.Snapshot)
		if err != nil {
			return err
		}
		err = fn(txn)
		if err == nil {
			err = txn.Commit(ctx)
		} else {
			_ = txn.Rollback(ctx)
		}
		if err == nil || !kvapi.IsRetryable(err) || attempt > 200 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(min(attempt+1, 20)) * 500 * time.Microsecond):
		}
	}
}

// GetDesc reads a descriptor (nil if absent).
func GetDesc(ctx context.Context, txn kvapi.Txn, id uint64) (*Table, error) {
	v, ok, err := txn.Get(ctx, descKey(id))
	if err != nil || !ok {
		return nil, err
	}
	t := &Table{}
	if err := json.Unmarshal(v, t); err != nil {
		return nil, err
	}
	return t.Init(), nil
}

func PutDesc(ctx context.Context, txn kvapi.Txn, t *Table) error {
	v, err := json.Marshal(t)
	if err != nil {
		return err
	}
	return txn.Put(ctx, descKey(t.ID), v)
}

func DeleteDesc(ctx context.Context, txn kvapi.Txn, id uint64) error {
	if err := txn.Delete(ctx, statsKey(id)); err != nil {
		return err
	}
	return txn.Delete(ctx, descKey(id))
}

func LookupName(ctx context.Context, txn kvapi.Txn, name string) (uint64, bool, error) {
	v, ok, err := txn.Get(ctx, nsKey(name))
	if err != nil || !ok || len(v) != 8 {
		return 0, false, err
	}
	return binary.BigEndian.Uint64(v), true, nil
}

func PutName(ctx context.Context, txn kvapi.Txn, name string, id uint64) error {
	return txn.Put(ctx, nsKey(name), binary.BigEndian.AppendUint64(nil, id))
}

func DeleteName(ctx context.Context, txn kvapi.Txn, name string) error {
	return txn.Delete(ctx, nsKey(name))
}

// AllocID allocates a descriptor ID (IDs start at 100).
func AllocID(ctx context.Context, txn kvapi.Txn) (uint64, error) {
	v, ok, err := txn.Get(ctx, idGenKey())
	if err != nil {
		return 0, err
	}
	id := uint64(100)
	if ok && len(v) == 8 {
		id = binary.BigEndian.Uint64(v) + 1
	}
	return id, txn.Put(ctx, idGenKey(), binary.BigEndian.AppendUint64(nil, id))
}

// ListTables returns all non-dropped tables ordered by name.
func ListTables(ctx context.Context, txn kvapi.Txn) ([]*Table, error) {
	p := []byte{sysPrefix, 'n'}
	kvs, err := txn.Scan(ctx, p, encoding.PrefixEnd(p), 0)
	if err != nil {
		return nil, err
	}
	var out []*Table
	for _, kv := range kvs {
		if len(kv.Value) != 8 {
			continue
		}
		t, err := GetDesc(ctx, txn, binary.BigEndian.Uint64(kv.Value))
		if err != nil {
			return nil, err
		}
		if t != nil && !t.Dropped {
			out = append(out, t)
		}
	}
	return out, nil
}

// ErrVersionMismatch-like condition: UpdateDesc reads the descriptor, applies
// fn to a copy, bumps the version and writes it back, all in one txn. fn may
// return a *pgerr.Error to abort.
func UpdateDesc(ctx context.Context, db kvapi.DB, id uint64, fn func(t *Table) error) (*Table, error) {
	var out *Table
	err := Txn(ctx, db, func(txn kvapi.Txn) error {
		t, err := GetDesc(ctx, txn, id)
		if err != nil {
			return err
		}
		if t == nil || t.Dropped {
			return pgerr.New(pgerr.UndefinedTable, "relation does not exist")
		}
		if err := fn(t); err != nil {
			return err
		}
		t.Version++
		t.Init()
		out = t
		return PutDesc(ctx, txn, t)
	})
	return out, err
}
