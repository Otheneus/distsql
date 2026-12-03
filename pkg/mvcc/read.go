package mvcc

import (
	"bytes"
	"errors"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// ReadOptions tune Get / Scan / ReverseScan.
type ReadOptions struct {
	// GlobalUncertaintyLimit, if above the read timestamp, makes the
	// read fail with ReadWithinUncertaintyIntervalError when a committed
	// version (or WriteIntentError when another txn's intent) exists in
	// (readTS, GlobalUncertaintyLimit].
	GlobalUncertaintyLimit hlc.Timestamp
	// Inconsistent reads skip intents of other transactions instead of
	// failing; the skipped intents are returned in the result.
	Inconsistent bool
	// Tombstones makes deleted keys visible (Value nil, Tombstone true).
	Tombstones bool
	// MaxKeys limits the number of rows of a scan (<= 0: unlimited).
	MaxKeys int
	// MaxIntents caps the intents collected into a WriteIntentError by
	// a scan (<= 0: DefaultMaxIntents).
	MaxIntents int
}

// DefaultMaxIntents is the default cap on intents reported by one scan.
const DefaultMaxIntents = 1000

// GetResult is the outcome of a point read.
type GetResult struct {
	Value     []byte        // non-nil iff Exists
	Timestamp hlc.Timestamp // timestamp of the version read (also set for tombstones)
	Exists    bool
	Tombstone bool    // only reported with ReadOptions.Tombstones
	Intent    *Intent // intent skipped by an inconsistent read
}

// KeyValue is one scan row.
type KeyValue struct {
	Key       []byte
	Value     []byte
	Timestamp hlc.Timestamp
	Tombstone bool
}

// ScanResult is the outcome of a scan.
type ScanResult struct {
	KVs []KeyValue
	// ResumeKey is set when MaxKeys stopped the scan early. Continue a
	// forward scan with lo = ResumeKey, a reverse scan with hi = ResumeKey.
	ResumeKey []byte
	Intents   []Intent // intents skipped by an inconsistent scan
}

type keyRead struct {
	raw      []byte // encoded version value (copy)
	ts       hlc.Timestamp
	found    bool
	conflict *Intent // blocking intent of another txn
	skipped  *Intent // skipped by inconsistent read
}

// readKey reads the user key whose meta key is mk. it must be
// positioned at the first engine entry of that key (its meta record if
// an intent exists, else its newest version). On return the iterator is
// positioned somewhere within or after the key's entries.
func readKey(it storage.Iterator, key, mk []byte, ts hlc.Timestamp, txn *TxnMeta, o *ReadOptions) (r keyRead, err error) {
	bound := ts              // newest version timestamp we may return
	ceil := hlc.MaxTimestamp // newest committed version that can exist below an intent we skip
	needSeek := true
	if k := it.Key(); len(k) == len(mk) {
		meta, err := decodeIntentMeta(it.Value())
		if err != nil {
			return r, err
		}
		its := meta.txn.WriteTimestamp
		if txn != nil && meta.txn.ID == txn.ID {
			if meta.txn.Epoch == txn.Epoch {
				if txn.Sequence >= meta.txn.Sequence {
					it.Next()
					if !it.Valid() || !bytes.Equal(it.Key(), versionKey(mk, its)) {
						return r, errors.New("mvcc: intent without provisional version")
					}
					return keyRead{raw: append([]byte(nil), it.Value()...), ts: its, found: true}, nil
				}
				for i := len(meta.history) - 1; i >= 0; i-- {
					if meta.history[i].seq <= txn.Sequence {
						return keyRead{raw: meta.history[i].raw, ts: its, found: true}, nil
					}
				}
			}
			// Own intent from an older epoch or a later sequence: invisible.
			ceil = its.Prev()
		} else if its.LessEq(ts.Forward(o.GlobalUncertaintyLimit)) {
			in := meta.intent(key)
			if !o.Inconsistent {
				return keyRead{conflict: &in}, nil
			}
			r.skipped = &in
			ceil = its.Prev()
		}
		bound = bound.Backward(ceil)
	} else {
		// Positioned at the newest version; avoid a seek if it is visible
		// and there is no uncertainty window to inspect.
		if vts := decodeTSDesc(k[len(mk):]); vts.LessEq(ts) {
			needSeek = false
		}
	}
	if needSeek {
		seekTS := bound
		if u := o.GlobalUncertaintyLimit.Backward(ceil); bound.Less(u) {
			seekTS = u
		}
		it.SeekGE(versionKey(mk, seekTS))
		if !it.Valid() || !bytes.HasPrefix(it.Key(), mk) {
			return r, nil
		}
	}
	vts := decodeTSDesc(it.Key()[len(mk):])
	if bound.Less(vts) {
		return r, &ReadWithinUncertaintyIntervalError{
			Key: append([]byte(nil), key...), ReadTimestamp: ts, ValueTimestamp: vts,
			GlobalUncertaintyLimit: o.GlobalUncertaintyLimit,
		}
	}
	r.raw = append([]byte(nil), it.Value()...)
	r.ts = vts
	r.found = true
	return r, nil
}

// Get reads key at timestamp ts. If txn is non-nil the read also sees
// the txn's own intents (at txn.Epoch, with sequence <= txn.Sequence)
// regardless of their timestamp.
//
// Errors: *WriteIntentError if another txn has an intent at or below ts
// (or within the uncertainty window), *ReadWithinUncertaintyIntervalError.
func Get(r storage.Reader, key []byte, ts hlc.Timestamp, txn *TxnMeta, opts ReadOptions) (GetResult, error) {
	mk := EncodeMetaKey(key)
	it := r.NewIter(mk, prefixEnd(mk))
	defer it.Close()
	it.First()
	if !it.Valid() {
		return GetResult{}, nil
	}
	kr, err := readKey(it, key, mk, ts, txn, &opts)
	if err != nil {
		return GetResult{}, err
	}
	if kr.conflict != nil {
		return GetResult{}, &WriteIntentError{Intents: []Intent{*kr.conflict}}
	}
	res := GetResult{Intent: kr.skipped}
	if !kr.found {
		return res, nil
	}
	v, tomb, err := decodeValue(kr.raw)
	if err != nil {
		return GetResult{}, err
	}
	if tomb {
		if opts.Tombstones {
			res.Timestamp, res.Tombstone = kr.ts, true
		}
		return res, nil
	}
	res.Value, res.Timestamp, res.Exists = v, kr.ts, true
	return res, nil
}

// Scan reads the keys in [lo, hi) in ascending order at timestamp ts.
// nil bounds are unbounded. All conflicting intents in the span (up to
// MaxIntents) are reported in a single *WriteIntentError.
func Scan(r storage.Reader, lo, hi []byte, ts hlc.Timestamp, txn *TxnMeta, opts ReadOptions) (ScanResult, error) {
	return scan(r, lo, hi, ts, txn, &opts, false)
}

// ReverseScan is Scan in descending key order.
func ReverseScan(r storage.Reader, lo, hi []byte, ts hlc.Timestamp, txn *TxnMeta, opts ReadOptions) (ScanResult, error) {
	return scan(r, lo, hi, ts, txn, &opts, true)
}

func scan(r storage.Reader, lo, hi []byte, ts hlc.Timestamp, txn *TxnMeta, o *ReadOptions, reverse bool) (ScanResult, error) {
	var res ScanResult
	elo, ehi := EncodeSpan(lo, hi)
	if bytes.Compare(elo, ehi) >= 0 {
		return res, nil
	}
	maxIntents := o.MaxIntents
	if maxIntents <= 0 {
		maxIntents = DefaultMaxIntents
	}
	var conflicts []Intent
	it := r.NewIter(elo, ehi)
	defer it.Close()
	if reverse {
		it.Last()
	} else {
		it.First()
	}
	for it.Valid() {
		n, _, err := splitKey(it.Key())
		if err != nil {
			return ScanResult{}, err
		}
		mk := append([]byte(nil), it.Key()[:n]...)
		key := unescape(mk[1:])
		if o.MaxKeys > 0 && len(res.KVs) >= o.MaxKeys && len(conflicts) == 0 {
			if reverse {
				res.ResumeKey = KeyNext(key)
			} else {
				res.ResumeKey = key
			}
			break
		}
		if reverse {
			it.SeekGE(mk) // first entry of this key
		}
		kr, err := readKey(it, key, mk, ts, txn, o)
		if err != nil {
			return ScanResult{}, err
		}
		switch {
		case kr.conflict != nil:
			conflicts = append(conflicts, *kr.conflict)
		case len(conflicts) == 0:
			if kr.skipped != nil {
				res.Intents = append(res.Intents, *kr.skipped)
			}
			if !kr.found {
				break
			}
			v, tomb, err := decodeValue(kr.raw)
			if err != nil {
				return ScanResult{}, err
			}
			if !tomb || o.Tombstones {
				res.KVs = append(res.KVs, KeyValue{Key: key, Value: v, Timestamp: kr.ts, Tombstone: tomb})
			}
		}
		if len(conflicts) >= maxIntents {
			break
		}
		if reverse {
			it.SeekLT(mk)
		} else {
			it.SeekGE(prefixEnd(mk))
		}
	}
	if len(conflicts) > 0 {
		return ScanResult{}, &WriteIntentError{Intents: conflicts}
	}
	return res, nil
}

// GetIntent returns the intent on key, if any, without reading values.
func GetIntent(r storage.Reader, key []byte) (*Intent, error) {
	meta, ok, err := loadMeta(r, EncodeMetaKey(key))
	if err != nil || !ok {
		return nil, err
	}
	in := meta.intent(key)
	return &in, nil
}

// ScanIntents returns the intents in [lo, hi) (at most max if max > 0).
func ScanIntents(r storage.Reader, lo, hi []byte, max int) ([]Intent, error) {
	var out []Intent
	err := forEachKey(r, lo, hi, func(key, mk []byte, meta *intentMeta) (bool, error) {
		if meta != nil {
			out = append(out, meta.intent(key))
		}
		return max > 0 && len(out) >= max, nil
	})
	return out, err
}

func loadMeta(r storage.Reader, mk []byte) (*intentMeta, bool, error) {
	raw, err := r.Get(mk)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	m, err := decodeIntentMeta(raw)
	if err != nil {
		return nil, false, err
	}
	return m, true, nil
}

// forEachKey calls fn once per user key that has any MVCC data in
// [lo, hi), with the key's decoded intent metadata (nil if none).
// fn returns true to stop.
func forEachKey(r storage.Reader, lo, hi []byte, fn func(key, mk []byte, meta *intentMeta) (stop bool, err error)) error {
	elo, ehi := EncodeSpan(lo, hi)
	if bytes.Compare(elo, ehi) >= 0 {
		return nil
	}
	it := r.NewIter(elo, ehi)
	defer it.Close()
	for it.First(); it.Valid(); {
		n, isMeta, err := splitKey(it.Key())
		if err != nil {
			return err
		}
		mk := append([]byte(nil), it.Key()[:n]...)
		var meta *intentMeta
		if isMeta {
			if meta, err = decodeIntentMeta(it.Value()); err != nil {
				return err
			}
		}
		stop, err := fn(unescape(mk[1:]), mk, meta)
		if err != nil || stop {
			return err
		}
		it.SeekGE(prefixEnd(mk))
	}
	return nil
}

// Refresh verifies that a transaction that read [lo, hi) at timestamp
// from can move its read timestamp to to: it fails with
// *RefreshFailedError if the span contains a committed version in
// (from, to] or an intent of another transaction at or below to.
// Used for serializable commits whose write timestamp was pushed.
func Refresh(r storage.Reader, lo, hi []byte, from, to hlc.Timestamp, txnID TxnID) error {
	elo, ehi := EncodeSpan(lo, hi)
	if bytes.Compare(elo, ehi) >= 0 {
		return nil
	}
	it := r.NewIter(elo, ehi)
	defer it.Close()
	for it.First(); it.Valid(); {
		n, isMeta, err := splitKey(it.Key())
		if err != nil {
			return err
		}
		mk := append([]byte(nil), it.Key()[:n]...)
		if isMeta {
			meta, err := decodeIntentMeta(it.Value())
			if err != nil {
				return err
			}
			its := meta.txn.WriteTimestamp
			if meta.txn.ID != txnID {
				if its.LessEq(to) {
					return &RefreshFailedError{Key: unescape(mk[1:]), Timestamp: its, Intent: true}
				}
				// Intent above `to`: every committed version is below it.
			}
			// Skip the provisional version; look at committed ones.
			it.SeekGE(versionKey(mk, to.Backward(its.Prev())))
		} else {
			it.SeekGE(versionKey(mk, to))
		}
		if it.Valid() && bytes.HasPrefix(it.Key(), mk) {
			if vts := decodeTSDesc(it.Key()[n:]); from.Less(vts) {
				return &RefreshFailedError{Key: unescape(mk[1:]), Timestamp: vts}
			}
		}
		it.SeekGE(prefixEnd(mk))
	}
	return nil
}
