package kv

import (
	"bytes"
	"encoding/gob"
	"fmt"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/mvcc"
)

// NodeID identifies a node (and its single store). It is also the Raft
// node ID of every replica living on that node.
type NodeID = uint64

// RangeID identifies a range; it is the Raft group ID.
type RangeID uint64

// ReplicaID is unique within a range's history.
type ReplicaID uint64

// ReplicaType is voter or learner.
type ReplicaType uint8

const (
	Voter ReplicaType = iota
	Learner
)

func (t ReplicaType) String() string {
	if t == Learner {
		return "LEARNER"
	}
	return "VOTER"
}

// ReplicaDescriptor is one member of a range.
type ReplicaDescriptor struct {
	NodeID    NodeID
	ReplicaID ReplicaID
	Type      ReplicaType
}

// RangeDescriptor describes the range [StartKey, EndKey) and its replicas.
// Generation increases with every change (split, membership).
type RangeDescriptor struct {
	RangeID       RangeID
	StartKey      []byte
	EndKey        []byte
	Replicas      []ReplicaDescriptor
	NextReplicaID ReplicaID
	Generation    uint64
}

func (d *RangeDescriptor) ContainsKey(k []byte) bool {
	return bytes.Compare(k, d.StartKey) >= 0 && bytes.Compare(k, d.EndKey) < 0
}

// ContainsSpan reports whether [lo, hi) lies within the range.
func (d *RangeDescriptor) ContainsSpan(lo, hi []byte) bool {
	return bytes.Compare(lo, d.StartKey) >= 0 && bytes.Compare(hi, d.EndKey) <= 0
}

func (d *RangeDescriptor) Clone() *RangeDescriptor {
	c := *d
	c.StartKey = append([]byte{}, d.StartKey...)
	c.EndKey = append([]byte{}, d.EndKey...)
	c.Replicas = append([]ReplicaDescriptor(nil), d.Replicas...)
	return &c
}

// Replica returns the replica on node id.
func (d *RangeDescriptor) Replica(id NodeID) (ReplicaDescriptor, bool) {
	for _, r := range d.Replicas {
		if r.NodeID == id {
			return r, true
		}
	}
	return ReplicaDescriptor{}, false
}

// Voters returns the node IDs of the voting replicas.
func (d *RangeDescriptor) Voters() []NodeID {
	var out []NodeID
	for _, r := range d.Replicas {
		if r.Type == Voter {
			out = append(out, r.NodeID)
		}
	}
	return out
}

func (d *RangeDescriptor) String() string {
	s := fmt.Sprintf("r%d[%q,%q) gen=%d (", d.RangeID, d.StartKey, d.EndKey, d.Generation)
	for i, r := range d.Replicas {
		if i > 0 {
			s += " "
		}
		s += fmt.Sprintf("n%d", r.NodeID)
		if r.Type == Learner {
			s += "L"
		}
	}
	return s + ")"
}

func gobEncode(v any) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		panic(fmt.Sprintf("kv: gob encode %T: %v", v, err))
	}
	return buf.Bytes()
}

func gobDecode(b []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(b)).Decode(v)
}

func (d *RangeDescriptor) encode() []byte { return gobEncode(d) }

func decodeDescriptor(b []byte) (*RangeDescriptor, error) {
	d := &RangeDescriptor{}
	if err := gobDecode(b, d); err != nil {
		return nil, err
	}
	return d, nil
}

// Method is a KV request type.
type Method uint8

const (
	Get Method = iota + 1
	Put
	CPut
	Delete
	DeleteRange
	Scan
	ReverseScan
	Refresh       // verify a read span can move from RefreshFrom to RefreshTo
	HeartbeatTxn  // create (Create) or refresh a txn record
	EndTxn        // commit / abort the txn record (the commit point)
	PushTxn       // push or abort another txn; evaluated on its anchor range
	ResolveIntent // finalize or move intents of a txn on Key / [Key, EndKey)
	TxnGC         // delete a finalized txn record
	GC            // MVCC garbage collection of [Key, EndKey) below GCThreshold
)

func (m Method) String() string {
	names := [...]string{"?", "Get", "Put", "CPut", "Delete", "DeleteRange", "Scan", "ReverseScan",
		"Refresh", "HeartbeatTxn", "EndTxn", "PushTxn", "ResolveIntent", "TxnGC", "GC"}
	if int(m) < len(names) {
		return names[m]
	}
	return "?"
}

func (m Method) readOnly() bool {
	return m == Get || m == Scan || m == ReverseScan || m == Refresh
}

// txnRecordOp reports whether the request addresses a txn record (Key
// is the anchor key) rather than MVCC data.
func (m Method) txnRecordOp() bool {
	return m == HeartbeatTxn || m == EndTxn || m == PushTxn || m == TxnGC
}

// PushType says what a pusher needs from the pushee.
type PushType uint8

const (
	// PushTimestamp moves the pushee's write timestamp above PushTo
	// (readers; always succeeds on a pending txn).
	PushTimestamp PushType = iota
	// PushAbort aborts the pushee (writers). Succeeds if the pushee is
	// expired, or Force is set and the pusher has the higher priority.
	PushAbort
)

// SplitTrigger rides on the EndTxn of a split transaction and is applied
// atomically with its commit on the left-hand range.
type SplitTrigger struct {
	ExpGeneration uint64
	LHS, RHS      RangeDescriptor
}

// ChangeReplicasTrigger rides on the EndTxn of a membership change.
type ChangeReplicasTrigger struct {
	ExpGeneration uint64
	Desc          RangeDescriptor
}

// Request is one KV operation (a flat union; fields used depend on Method).
type Request struct {
	Method Method
	Key    []byte
	EndKey []byte // span requests; empty = point
	Value  []byte

	// CPut: expected value; ExpExists=false means "must be absent".
	ExpValue  []byte
	ExpExists bool

	MaxKeys int // Scan / ReverseScan / DeleteRange (<= 0: unlimited)

	Create bool // HeartbeatTxn: create the record if missing

	// EndTxn
	Commit      bool
	IntentSpans []mvcc.Span
	Split       *SplitTrigger
	Change      *ChangeReplicasTrigger

	// PushTxn (Key = pushee anchor key)
	Pushee         mvcc.TxnMeta
	PushType       PushType
	PushTo         hlc.Timestamp
	PusherPriority int32
	PusherID       mvcc.TxnID
	Force          bool

	// ResolveIntent
	IntentTxn mvcc.TxnMeta
	Status    mvcc.TxnStatus

	// Refresh
	RefreshFrom hlc.Timestamp
	RefreshTo   hlc.Timestamp

	GCThreshold hlc.Timestamp
}

func (r *Request) isSpan() bool { return len(r.EndKey) > 0 }

// KeyValue is a scan row.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// Response is the result of one Request.
type Response struct {
	Value     []byte
	Exists    bool
	KVs       []KeyValue
	ResumeKey []byte
	Keys      [][]byte // DeleteRange: deleted keys
	TxnStatus mvcc.TxnStatus
	TxnMeta   mvcc.TxnMeta // record / pushee meta (write timestamp = commit or pushed ts)
	Num       int
}

// GossipInfo is what nodes tell each other periodically (liveness and
// store load for the allocator).
type GossipInfo struct {
	NodeID NodeID
	Ranges int
	Leases int
	Addrs  map[NodeID]string // known peer addresses (gRPC mode)
}

// BatchRequest is the unit of RPC: requests for one range, evaluated
// atomically.
type BatchRequest struct {
	RangeID RangeID
	// Timestamp is the read/write timestamp of a non-transactional
	// batch (zero: the leaseholder picks its clock's now; otherwise a floor).
	Timestamp hlc.Timestamp
	Txn       *mvcc.TxnMeta
	// UncertaintyLimit: txn start timestamp + max clock offset.
	UncertaintyLimit hlc.Timestamp
	Now              hlc.Timestamp // sender's clock, for HLC propagation
	// IgnoreTxns: transactions the reader pushed and found still
	// pending; their intents above the read timestamp are skipped.
	IgnoreTxns []mvcc.TxnID
	// Inconsistent (read-only, non-txn): return committed values and skip
	// intents instead of failing on them. Used for meta lookups, which
	// must not push transactions (pushing needs a lookup itself).
	Inconsistent bool
	From         NodeID
	Requests     []Request
	Gossip       *GossipInfo // node-level message; no Requests

	// aborted (client side only) lets a txn stop waiting on a
	// conflicting txn once it learns it was itself aborted.
	aborted func() bool
}

func (ba *BatchRequest) readOnly() bool {
	for i := range ba.Requests {
		if !ba.Requests[i].Method.readOnly() {
			return false
		}
	}
	return true
}

// BatchResponse answers a BatchRequest.
type BatchResponse struct {
	Responses []Response
	Err       *Error
	Now       hlc.Timestamp
	Txn       *mvcc.TxnMeta // updated txn (write timestamp may have been pushed)
	Timestamp hlc.Timestamp // timestamp a non-transactional batch ran at
}

// ErrorKind classifies an Error.
type ErrorKind uint8

const (
	ErrGeneric ErrorKind = iota
	ErrNotLeaseholder
	ErrRangeNotFound
	ErrRangeKeyMismatch
	ErrWriteIntent
	ErrWriteTooOld
	ErrUncertainty
	ErrConditionFailed
	ErrTxnAborted
	ErrTxnPushFailed
	ErrRefreshFailed
	ErrCommitRetry // serializable commit: record was pushed to Timestamp
	ErrUnavailable // node down / unreachable / no quorum (request not applied)
	ErrAmbiguous   // the write may or may not have been applied
	ErrTriggerFailed
)

// Error is the wire error of the KV API.
type Error struct {
	Kind        ErrorKind
	Msg         string
	Leader      NodeID           // NotLeaseholder hint (0 = unknown)
	Desc        *RangeDescriptor // NotLeaseholder / RangeKeyMismatch: replica's current descriptor
	WriteIntent *mvcc.WriteIntentError
	WriteTooOld *mvcc.WriteTooOldError
	Uncertainty *mvcc.ReadWithinUncertaintyIntervalError
	Timestamp   hlc.Timestamp
}

func (e *Error) Error() string {
	kinds := [...]string{"error", "not leaseholder", "range not found", "range key mismatch", "write intent",
		"write too old", "read within uncertainty interval", "condition failed", "txn aborted", "txn push failed",
		"refresh failed", "commit retry", "unavailable", "ambiguous result", "trigger failed"}
	k := "error"
	if int(e.Kind) < len(kinds) {
		k = kinds[e.Kind]
	}
	switch {
	case e.Msg != "":
		return "kv: " + k + ": " + e.Msg
	case e.WriteIntent != nil:
		return "kv: " + e.WriteIntent.Error()
	case e.WriteTooOld != nil:
		return "kv: " + e.WriteTooOld.Error()
	case e.Uncertainty != nil:
		return "kv: " + e.Uncertainty.Error()
	}
	return "kv: " + k
}

func newError(kind ErrorKind, format string, args ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...)}
}
