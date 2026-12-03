package mvcc

import (
	"bytes"
	"errors"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// valueFn computes the new value from the value currently visible to
// the writer (exists=false if absent or deleted).
type valueFn func(cur []byte, exists bool) (val []byte, del bool, err error)

// newestCommitted returns the newest committed version of the key with
// meta key mk, skipping the provisional version if hasIntent.
func newestCommitted(r storage.Reader, mk []byte, hasIntent bool) (raw []byte, ts hlc.Timestamp, ok bool) {
	it := r.NewIter(mk, prefixEnd(mk))
	defer it.Close()
	it.First()
	if hasIntent {
		// meta, then provisional version.
		if it.Valid() {
			it.Next()
		}
		if it.Valid() {
			it.Next()
		}
	}
	if !it.Valid() {
		return nil, hlc.Timestamp{}, false
	}
	return append([]byte(nil), it.Value()...), decodeTSDesc(it.Key()[len(mk):]), true
}

// write is the core of all MVCC writes.
//
// txn == nil: a non-transactional write of a committed version at ts.
// txn != nil: writes an intent at txn.WriteTimestamp (ts is ignored).
func write(rw ReadWriter, key []byte, ts hlc.Timestamp, txn *TxnMeta, fn valueFn) error {
	mk := EncodeMetaKey(key)
	meta, hasIntent, err := loadMeta(rw, mk)
	if err != nil {
		return err
	}
	readTS, writeTS := ts, ts
	if txn != nil {
		readTS, writeTS = txn.readTS(), txn.WriteTimestamp
	}
	if writeTS.IsZero() {
		return errors.New("mvcc: write at zero timestamp")
	}

	var curRaw []byte
	var history []seqValue
	if hasIntent {
		if txn == nil || meta.txn.ID != txn.ID {
			return &WriteIntentError{Intents: []Intent{meta.intent(key)}}
		}
		its := meta.txn.WriteTimestamp
		switch {
		case meta.txn.Epoch > txn.Epoch:
			return ErrEpochRegression
		case meta.txn.Epoch == txn.Epoch:
			if txn.Sequence <= meta.txn.Sequence {
				// Replay of a write that was already applied (retried
				// RPC / reproposed command): idempotent no-op.
				return nil
			}
			if curRaw, err = rw.Get(versionKey(mk, its)); err != nil {
				return err
			}
			history = append(meta.history, seqValue{seq: meta.txn.Sequence, raw: curRaw})
		default:
			// Intent from an earlier epoch of this txn: replace it. The
			// value the txn sees is the committed one beneath it.
			curRaw, _, _ = newestCommitted(rw, mk, true)
		}
		// Never move an intent backwards (it may have been pushed).
		writeTS = writeTS.Forward(its)
		if its != writeTS {
			rw.Delete(versionKey(mk, its))
		}
	} else {
		raw, vts, ok := newestCommitted(rw, mk, false)
		if ok {
			if readTS.Less(vts) || writeTS.LessEq(vts) {
				return &WriteTooOldError{
					Key: append([]byte(nil), key...), Timestamp: writeTS, ExistingTS: vts,
					ActualTimestamp: vts.Next().Forward(writeTS),
				}
			}
			curRaw = raw
		}
	}

	var cur []byte
	exists := false
	if curRaw != nil {
		v, tomb, err := decodeValue(curRaw)
		if err != nil {
			return err
		}
		if !tomb {
			cur, exists = v, true
		}
	}
	val, del, err := fn(cur, exists)
	if err != nil {
		return err
	}
	newRaw := rawTombstone
	if !del {
		newRaw = encodeValue(val)
	}
	rw.Put(versionKey(mk, writeTS), newRaw)
	if txn != nil {
		m := intentMeta{txn: *txn, history: history}
		m.txn.WriteTimestamp = writeTS
		rw.Put(mk, m.encode())
	}
	return nil
}

// Put writes value for key.
//
// With txn != nil it lays down (or updates) the txn's intent at
// txn.WriteTimestamp; ts is ignored. With txn == nil it writes a
// committed version at ts.
//
// Errors: *WriteIntentError (another txn's intent on the key),
// *WriteTooOldError (a committed version above the txn's read timestamp
// or at/above the write timestamp; nothing is written).
func Put(rw ReadWriter, key, value []byte, ts hlc.Timestamp, txn *TxnMeta) error {
	return write(rw, key, ts, txn, func([]byte, bool) ([]byte, bool, error) { return value, false, nil })
}

// Delete writes a tombstone for key (see Put for the rules). existed
// reports whether a live value was visible to the writer.
func Delete(rw ReadWriter, key []byte, ts hlc.Timestamp, txn *TxnMeta) (existed bool, err error) {
	err = write(rw, key, ts, txn, func(_ []byte, exists bool) ([]byte, bool, error) {
		existed = exists
		return nil, true, nil
	})
	return existed, err
}

// ConditionalPut writes value only if the current value (the latest
// committed one, or the txn's own intent) equals expValue; nil expValue
// means the key must not exist. Returns *ConditionFailedError otherwise.
// Conflict checks (see Put) run first.
func ConditionalPut(rw ReadWriter, key, value, expValue []byte, ts hlc.Timestamp, txn *TxnMeta) error {
	return write(rw, key, ts, txn, func(cur []byte, exists bool) ([]byte, bool, error) {
		if exists != (expValue != nil) || (exists && !bytes.Equal(cur, expValue)) {
			return nil, false, &ConditionFailedError{Key: append([]byte(nil), key...), ActualValue: cur, Exists: exists}
		}
		return value, false, nil
	})
}

// DeleteRange deletes every key in [lo, hi) visible to the writer (at
// the txn's read timestamp, including its own writes; at ts if txn is
// nil). At most maxKeys keys are deleted if maxKeys > 0; resume is then
// the key to continue from. Returns the deleted keys.
func DeleteRange(rw ReadWriter, lo, hi []byte, ts hlc.Timestamp, txn *TxnMeta, maxKeys int) (deleted [][]byte, resume []byte, err error) {
	readTS := ts
	if txn != nil {
		readTS = txn.readTS()
	}
	res, err := Scan(rw, lo, hi, readTS, txn, ReadOptions{MaxKeys: maxKeys})
	if err != nil {
		return nil, nil, err
	}
	for _, kv := range res.KVs {
		if _, err := Delete(rw, kv.Key, ts, txn); err != nil {
			return nil, nil, err
		}
		deleted = append(deleted, kv.Key)
	}
	return deleted, res.ResumeKey, nil
}
