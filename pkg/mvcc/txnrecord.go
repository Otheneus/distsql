package mvcc

import (
	"errors"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// TxnRecord is the durable state of a transaction, stored on the range
// that holds the txn's anchor key. Its status flipping to Committed is
// the commit point; Meta.WriteTimestamp is then the commit timestamp.
type TxnRecord struct {
	Meta          TxnMeta
	Status        TxnStatus
	LastHeartbeat hlc.Timestamp
	IntentSpans   []Span
}

const txnRecordVersion byte = 1

// Encode serializes the record (compact hand-written binary format).
func (r *TxnRecord) Encode() []byte {
	e := encBuf{b: make([]byte, 0, 96+len(r.Meta.Key)+32*len(r.IntentSpans))}
	e.byte(txnRecordVersion)
	e.txn(&r.Meta)
	e.byte(byte(r.Status))
	e.ts(r.LastHeartbeat)
	e.uvarint(uint64(len(r.IntentSpans)))
	for _, s := range r.IntentSpans {
		e.bytes(s.Key)
		if s.EndKey == nil {
			e.byte(0)
		} else {
			e.byte(1)
			e.bytes(s.EndKey)
		}
	}
	return e.b
}

// DecodeTxnRecord parses a record produced by Encode.
func DecodeTxnRecord(b []byte) (*TxnRecord, error) {
	d := decBuf{b: b}
	if d.byte() != txnRecordVersion {
		return nil, ErrCorruptValue
	}
	r := &TxnRecord{}
	d.txn(&r.Meta)
	r.Status = TxnStatus(d.byte())
	r.LastHeartbeat = d.ts()
	n := d.uvarint()
	if d.err != nil || n > uint64(len(d.b)) {
		return nil, ErrCorruptValue
	}
	if n > 0 {
		r.IntentSpans = make([]Span, n)
	}
	for i := range r.IntentSpans {
		s := &r.IntentSpans[i]
		s.Key = d.bytes()
		if s.Key == nil {
			s.Key = []byte{}
		}
		if d.byte() == 1 {
			if s.EndKey = d.bytes(); s.EndKey == nil {
				s.EndKey = []byte{}
			}
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	return r, nil
}

// GetTxnRecord loads the record of txn id anchored at anchor.
func GetTxnRecord(r storage.Reader, anchor []byte, id TxnID) (*TxnRecord, bool, error) {
	raw, err := r.Get(TxnRecordKey(anchor, id))
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	rec, err := DecodeTxnRecord(raw)
	if err != nil {
		return nil, false, err
	}
	return rec, true, nil
}

// PutTxnRecord writes rec at the key derived from rec.Meta.Key / ID.
func PutTxnRecord(rw ReadWriter, rec *TxnRecord) {
	rw.Put(TxnRecordKey(rec.Meta.Key, rec.Meta.ID), rec.Encode())
}

// DeleteTxnRecord removes a record (after all intents are resolved).
func DeleteTxnRecord(rw ReadWriter, anchor []byte, id TxnID) {
	rw.Delete(TxnRecordKey(anchor, id))
}

// ScanTxnRecords returns the records anchored in [lo, hi).
func ScanTxnRecords(r storage.Reader, lo, hi []byte) ([]*TxnRecord, error) {
	elo, ehi := TxnRecordSpan(lo, hi)
	it := r.NewIter(elo, ehi)
	defer it.Close()
	var out []*TxnRecord
	for it.First(); it.Valid(); it.Next() {
		rec, err := DecodeTxnRecord(it.Value())
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}
