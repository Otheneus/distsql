// Package mvcc implements CockroachDB-style multi-version concurrency
// control on top of storage.Engine.
//
// Engine layout (keys compare with bytes.Compare):
//
//	'm' <escaped user key>                 -> intent metadata (only while an intent exists)
//	'm' <escaped user key> <^timestamp>    -> one version (value or tombstone)
//	't' <escaped anchor key> <txn id>      -> transaction record
//
// The user key is escaped (0x00 -> 0x00 0xFF, terminator 0x00 0x01) so
// that the encoding is order-preserving and prefix-free. The timestamp
// is bit-inverted so that newer versions sort first. For one user key
// the engine therefore holds: [meta], newest version, ..., oldest.
package mvcc

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/Otheneus/distsql/pkg/hlc"
)

const (
	dataPrefix byte = 'm'
	txnPrefix  byte = 't'

	escape      byte = 0x00
	escapedTerm byte = 0x01
	escaped00   byte = 0xFF

	tsLen = hlc.EncodedLen
)

// ErrCorruptKey is returned when an engine key cannot be decoded.
var ErrCorruptKey = errors.New("mvcc: corrupt key")

func appendEscaped(b, key []byte) []byte {
	for {
		i := bytes.IndexByte(key, escape)
		if i < 0 {
			break
		}
		b = append(b, key[:i]...)
		b = append(b, escape, escaped00)
		key = key[i+1:]
	}
	b = append(b, key...)
	return append(b, escape, escapedTerm)
}

// escapedLen returns the length of the escaped key (including the
// terminator) at the start of b.
func escapedLen(b []byte) (int, bool) {
	off := 0
	for {
		i := bytes.IndexByte(b[off:], escape)
		if i < 0 || off+i+1 >= len(b) {
			return 0, false
		}
		switch b[off+i+1] {
		case escapedTerm:
			return off + i + 2, true
		case escaped00:
			off += i + 2
		default:
			return 0, false
		}
	}
}

// unescape decodes an escaped key (with terminator) into a fresh slice.
func unescape(b []byte) []byte {
	out := make([]byte, 0, len(b)-2)
	b = b[:len(b)-2]
	for {
		i := bytes.IndexByte(b, escape)
		if i < 0 {
			break
		}
		out = append(out, b[:i+1]...)
		b = b[i+2:]
	}
	return append(out, b...)
}

// EncodeMetaKey returns the engine key of the intent metadata record
// for a user key. It is also the prefix of all of the key's versions.
func EncodeMetaKey(key []byte) []byte {
	b := make([]byte, 0, len(key)+3+tsLen)
	b = append(b, dataPrefix)
	return appendEscaped(b, key)
}

func appendTSDesc(b []byte, ts hlc.Timestamp) []byte {
	b = binary.BigEndian.AppendUint64(b, ^(uint64(ts.WallTime) ^ (1 << 63)))
	return binary.BigEndian.AppendUint32(b, ^(uint32(ts.Logical) ^ (1 << 31)))
}

func decodeTSDesc(b []byte) hlc.Timestamp {
	return hlc.Timestamp{
		WallTime: int64(^binary.BigEndian.Uint64(b) ^ (1 << 63)),
		Logical:  int32(^binary.BigEndian.Uint32(b[8:]) ^ (1 << 31)),
	}
}

// EncodeVersionKey returns the engine key of the version of key at ts.
func EncodeVersionKey(key []byte, ts hlc.Timestamp) []byte {
	return appendTSDesc(EncodeMetaKey(key), ts)
}

// versionKey builds a version key from an already-encoded meta key.
func versionKey(mk []byte, ts hlc.Timestamp) []byte {
	b := make([]byte, 0, len(mk)+tsLen)
	b = append(b, mk...)
	return appendTSDesc(b, ts)
}

// prefixEnd returns the smallest engine key greater than every engine
// key belonging to the user key whose meta key is mk.
func prefixEnd(mk []byte) []byte {
	b := append([]byte(nil), mk...)
	b[len(b)-1] = escapedTerm + 1
	return b
}

// splitKey returns the length of the meta-key prefix of an engine data
// key and whether the key is a meta key (no timestamp suffix).
func splitKey(enc []byte) (mkLen int, isMeta bool, err error) {
	if len(enc) < 3 || enc[0] != dataPrefix {
		return 0, false, ErrCorruptKey
	}
	n, ok := escapedLen(enc[1:])
	if !ok {
		return 0, false, ErrCorruptKey
	}
	n++
	switch len(enc) - n {
	case 0:
		return n, true, nil
	case tsLen:
		return n, false, nil
	}
	return 0, false, ErrCorruptKey
}

// DecodeKey decodes an engine data key into the user key and version
// timestamp. isMeta is true (and ts zero) for an intent metadata key.
func DecodeKey(enc []byte) (key []byte, ts hlc.Timestamp, isMeta bool, err error) {
	n, isMeta, err := splitKey(enc)
	if err != nil {
		return nil, hlc.Timestamp{}, false, err
	}
	key = unescape(enc[1:n])
	if !isMeta {
		ts = decodeTSDesc(enc[n:])
	}
	return key, ts, isMeta, nil
}

// EncodeSpan maps the user key span [lo, hi) to the engine key span
// holding all of its MVCC data. nil lo / nil hi mean unbounded.
func EncodeSpan(lo, hi []byte) (elo, ehi []byte) {
	if lo == nil {
		elo = []byte{dataPrefix}
	} else {
		elo = EncodeMetaKey(lo)
	}
	if hi == nil {
		ehi = []byte{dataPrefix + 1}
	} else {
		ehi = EncodeMetaKey(hi)
	}
	return elo, ehi
}

// KeyNext returns the smallest user key greater than key.
func KeyNext(key []byte) []byte {
	b := make([]byte, len(key)+1)
	copy(b, key)
	return b
}

// TxnRecordKey returns the engine key of the transaction record for
// the txn with the given anchor key and id. Records sort by anchor key.
func TxnRecordKey(anchor []byte, id TxnID) []byte {
	b := make([]byte, 0, len(anchor)+3+len(id))
	b = append(b, txnPrefix)
	b = appendEscaped(b, anchor)
	return append(b, id[:]...)
}

// TxnRecordSpan maps the anchor key span [lo, hi) to the engine span
// holding the transaction records anchored in it (for range splits and
// snapshots). nil bounds mean unbounded.
func TxnRecordSpan(lo, hi []byte) (elo, ehi []byte) {
	elo = []byte{txnPrefix}
	if lo != nil {
		elo = appendEscaped(elo, lo)
	}
	if hi == nil {
		ehi = []byte{txnPrefix + 1}
	} else {
		ehi = appendEscaped([]byte{txnPrefix}, hi)
	}
	return elo, ehi
}

// DecodeTxnRecordKey decodes a key produced by TxnRecordKey.
func DecodeTxnRecordKey(enc []byte) (anchor []byte, id TxnID, err error) {
	if len(enc) < 3+len(id) || enc[0] != txnPrefix {
		return nil, id, ErrCorruptKey
	}
	n, ok := escapedLen(enc[1:])
	if !ok || len(enc)-1-n != len(id) {
		return nil, id, ErrCorruptKey
	}
	copy(id[:], enc[1+n:])
	return unescape(enc[1 : 1+n]), id, nil
}
