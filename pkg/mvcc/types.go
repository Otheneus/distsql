package mvcc

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/Otheneus/distsql/pkg/hlc"
)

// TxnID uniquely identifies a transaction.
type TxnID [16]byte

// NewTxnID returns a random transaction id.
func NewTxnID() TxnID {
	var id TxnID
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return id
}

func (id TxnID) String() string { return hex.EncodeToString(id[:]) }
func (id TxnID) Short() string  { return hex.EncodeToString(id[:4]) }

// IsolationLevel of a transaction (values match kvapi.Isolation).
type IsolationLevel uint8

const (
	Snapshot IsolationLevel = iota
	Serializable
)

// TxnStatus is the state of a transaction record.
type TxnStatus uint8

const (
	Pending TxnStatus = iota
	Committed
	Aborted
)

func (s TxnStatus) String() string {
	switch s {
	case Pending:
		return "PENDING"
	case Committed:
		return "COMMITTED"
	case Aborted:
		return "ABORTED"
	}
	return fmt.Sprintf("TxnStatus(%d)", uint8(s))
}

// TxnMeta is the part of a transaction's state that MVCC needs and
// that is stored inside every intent.
type TxnMeta struct {
	ID        TxnID
	Key       []byte // anchor key: locates the transaction record
	Isolation IsolationLevel
	// Epoch is incremented on every txn restart. Intents written at an
	// older epoch are invisible to the txn and are replaced on rewrite.
	Epoch uint32
	// ReadTimestamp is the snapshot the txn reads at. A committed
	// version above it is a write-write conflict (WriteTooOldError).
	// Zero means "same as WriteTimestamp".
	ReadTimestamp hlc.Timestamp
	// WriteTimestamp is the provisional commit timestamp at which
	// intents are written. In an intent it is the intent's timestamp;
	// in ResolveIntent it is the commit (or pushed) timestamp.
	WriteTimestamp hlc.Timestamp
	// Sequence must be incremented by the coordinator before every
	// write. A read at sequence S sees the txn's writes with seq <= S.
	Sequence int32
	Priority int32
}

func (t *TxnMeta) readTS() hlc.Timestamp {
	if t.ReadTimestamp.IsZero() || t.WriteTimestamp.Less(t.ReadTimestamp) {
		return t.WriteTimestamp
	}
	return t.ReadTimestamp
}

// Clone returns a deep copy.
func (t TxnMeta) Clone() TxnMeta {
	t.Key = append([]byte(nil), t.Key...)
	return t
}

func (t TxnMeta) String() string {
	return fmt.Sprintf("txn %s key=%q epo=%d rts=%s wts=%s seq=%d", t.ID.Short(), t.Key, t.Epoch, t.ReadTimestamp, t.WriteTimestamp, t.Sequence)
}

// Intent is a provisional write of an uncommitted transaction.
// Txn.WriteTimestamp is the timestamp of the provisional version.
type Intent struct {
	Key []byte
	Txn TxnMeta
}

// Span is the key range [Key, EndKey); EndKey == nil means the single key Key.
type Span struct {
	Key, EndKey []byte
}

// ---- errors ----
// All error types have only exported fields so they survive gob RPC.

// WriteIntentError reports intents of other transactions that block a
// read or write. The caller should push/resolve them and retry.
type WriteIntentError struct {
	Intents []Intent
}

func (e *WriteIntentError) Error() string {
	if len(e.Intents) == 0 {
		return "mvcc: conflicting intents"
	}
	return fmt.Sprintf("mvcc: conflicting intent on %q held by txn %s at %s (%d total)",
		e.Intents[0].Key, e.Intents[0].Txn.ID.Short(), e.Intents[0].Txn.WriteTimestamp, len(e.Intents))
}

// WriteTooOldError reports a write-write conflict: a committed version
// exists above the writer's read timestamp (or at/above its write
// timestamp). ActualTimestamp is the timestamp the writer must move to
// (strictly above the conflicting version). Nothing was written.
type WriteTooOldError struct {
	Key             []byte
	Timestamp       hlc.Timestamp // timestamp the write was attempted at
	ExistingTS      hlc.Timestamp // newest committed version
	ActualTimestamp hlc.Timestamp // push target
}

func (e *WriteTooOldError) Error() string {
	return fmt.Sprintf("mvcc: write too old on %q: write at %s, existing version at %s, push to %s",
		e.Key, e.Timestamp, e.ExistingTS, e.ActualTimestamp)
}

// ReadWithinUncertaintyIntervalError reports a committed value in
// (ReadTimestamp, GlobalUncertaintyLimit]: it may have been written
// before the read in real time. The reader should restart above
// ValueTimestamp.
type ReadWithinUncertaintyIntervalError struct {
	Key                    []byte
	ReadTimestamp          hlc.Timestamp
	ValueTimestamp         hlc.Timestamp
	GlobalUncertaintyLimit hlc.Timestamp
}

func (e *ReadWithinUncertaintyIntervalError) Error() string {
	return fmt.Sprintf("mvcc: read of %q at %s within uncertainty interval: value at %s (limit %s)",
		e.Key, e.ReadTimestamp, e.ValueTimestamp, e.GlobalUncertaintyLimit)
}

// ConditionFailedError is returned by ConditionalPut.
type ConditionFailedError struct {
	Key         []byte
	ActualValue []byte
	Exists      bool
}

func (e *ConditionFailedError) Error() string {
	if !e.Exists {
		return fmt.Sprintf("mvcc: condition failed on %q: key does not exist", e.Key)
	}
	return fmt.Sprintf("mvcc: condition failed on %q: unexpected value %q", e.Key, e.ActualValue)
}

// RefreshFailedError is returned by Refresh.
type RefreshFailedError struct {
	Key       []byte
	Timestamp hlc.Timestamp
	Intent    bool // conflicting write is an intent of another txn
}

func (e *RefreshFailedError) Error() string {
	return fmt.Sprintf("mvcc: refresh failed: %q was written at %s (intent=%v)", e.Key, e.Timestamp, e.Intent)
}

var (
	// ErrEpochRegression: an operation carried an epoch older than the
	// txn's existing intent.
	ErrEpochRegression = errors.New("mvcc: txn epoch older than existing intent")
	ErrCorruptValue    = errors.New("mvcc: corrupt value")
)

// ---- binary encoding ----

type encBuf struct{ b []byte }

func (e *encBuf) uvarint(v uint64) { e.b = binary.AppendUvarint(e.b, v) }
func (e *encBuf) byte(v byte)      { e.b = append(e.b, v) }
func (e *encBuf) bytes(p []byte) {
	e.uvarint(uint64(len(p)))
	e.b = append(e.b, p...)
}
func (e *encBuf) ts(t hlc.Timestamp) {
	e.uvarint(uint64(t.WallTime))
	e.uvarint(uint64(uint32(t.Logical)))
}
func (e *encBuf) txn(t *TxnMeta) {
	e.b = append(e.b, t.ID[:]...)
	e.bytes(t.Key)
	e.byte(byte(t.Isolation))
	e.uvarint(uint64(t.Epoch))
	e.ts(t.ReadTimestamp)
	e.ts(t.WriteTimestamp)
	e.uvarint(uint64(uint32(t.Sequence)))
	e.uvarint(uint64(uint32(t.Priority)))
}

type decBuf struct {
	b   []byte
	err error
}

func (d *decBuf) fail() { d.err = ErrCorruptValue; d.b = nil }
func (d *decBuf) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}
func (d *decBuf) byte() byte {
	if len(d.b) < 1 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}
func (d *decBuf) raw(n uint64) []byte {
	if uint64(len(d.b)) < n {
		d.fail()
		return nil
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

// bytes returns a copy.
func (d *decBuf) bytes() []byte {
	n := d.uvarint()
	p := d.raw(n)
	if d.err != nil || n == 0 {
		return nil
	}
	return append([]byte(nil), p...)
}
func (d *decBuf) ts() hlc.Timestamp {
	w := d.uvarint()
	l := d.uvarint()
	return hlc.Timestamp{WallTime: int64(w), Logical: int32(uint32(l))}
}
func (d *decBuf) txn(t *TxnMeta) {
	copy(t.ID[:], d.raw(uint64(len(t.ID))))
	t.Key = d.bytes()
	t.Isolation = IsolationLevel(d.byte())
	t.Epoch = uint32(d.uvarint())
	t.ReadTimestamp = d.ts()
	t.WriteTimestamp = d.ts()
	t.Sequence = int32(uint32(d.uvarint()))
	t.Priority = int32(uint32(d.uvarint()))
}

// ---- version values ----

const (
	tagTombstone byte = 0
	tagValue     byte = 1
)

var rawTombstone = []byte{tagTombstone}

func encodeValue(v []byte) []byte {
	b := make([]byte, 1+len(v))
	b[0] = tagValue
	copy(b[1:], v)
	return b
}

// decodeValue returns a copy of the payload. The returned slice is
// non-nil for existing values (even empty ones).
func decodeValue(raw []byte) (v []byte, tombstone bool, err error) {
	if len(raw) == 0 {
		return nil, false, ErrCorruptValue
	}
	switch raw[0] {
	case tagTombstone:
		return nil, true, nil
	case tagValue:
		v = make([]byte, len(raw)-1)
		copy(v, raw[1:])
		return v, false, nil
	}
	return nil, false, ErrCorruptValue
}

// ---- intent metadata ----

type seqValue struct {
	seq int32
	raw []byte // encoded version value
}

// intentMeta is the record stored at the meta key while an intent exists.
type intentMeta struct {
	txn TxnMeta // txn.WriteTimestamp == timestamp of the provisional version
	// history holds the values this txn (at this epoch) wrote to the
	// key at earlier sequence numbers, ascending by seq.
	history []seqValue
}

const metaVersion byte = 1

func (m *intentMeta) encode() []byte {
	e := encBuf{b: make([]byte, 0, 64+len(m.txn.Key))}
	e.byte(metaVersion)
	e.txn(&m.txn)
	e.uvarint(uint64(len(m.history)))
	for _, h := range m.history {
		e.uvarint(uint64(uint32(h.seq)))
		e.bytes(h.raw)
	}
	return e.b
}

func decodeIntentMeta(b []byte) (*intentMeta, error) {
	d := decBuf{b: b}
	if d.byte() != metaVersion {
		return nil, ErrCorruptValue
	}
	m := &intentMeta{}
	d.txn(&m.txn)
	n := d.uvarint()
	if d.err != nil || n > uint64(len(d.b)) {
		return nil, ErrCorruptValue
	}
	for i := uint64(0); i < n; i++ {
		seq := int32(uint32(d.uvarint()))
		l := d.uvarint()
		raw := append([]byte(nil), d.raw(l)...)
		m.history = append(m.history, seqValue{seq, raw})
	}
	if d.err != nil {
		return nil, d.err
	}
	return m, nil
}

func (m *intentMeta) intent(key []byte) Intent {
	return Intent{Key: append([]byte(nil), key...), Txn: m.txn.Clone()}
}
