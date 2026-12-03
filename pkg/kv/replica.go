package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/mvcc"
	"github.com/Otheneus/distsql/pkg/raft"
	"github.com/Otheneus/distsql/pkg/storage"
)

// Command is what a range replicates through Raft. The leaseholder
// evaluates a batch against its engine ("evaluate, then replicate") and
// proposes the resulting physical write batch; followers just apply the
// ops. LeaseSeq fences commands evaluated under a superseded lease.
type Command struct {
	LeaseSeq uint64
	Ops      []storage.Op
	Lease    *Lease // lease acquisition by Lease.Holder (no Ops)
	Split    *SplitTrigger
	Change   *ChangeReplicasTrigger
}

type applyResult struct {
	Rejected bool  // lease sequence mismatch: nothing was applied
	Prev     Lease // lease before a lease command
	Lease    Lease
	Err      error
}

// Replica is one node's copy of a range: the Raft state machine plus,
// on the leaseholder, the latches and timestamp cache used to evaluate
// requests.
type Replica struct {
	store   *Store
	rangeID RangeID
	node    atomic.Pointer[raft.Node]
	latches latchManager
	leaseMu sync.Mutex // single-flight lease acquisition

	// mu is never held while calling into Raft (Apply runs under the
	// Raft node lock and takes mu).
	mu        sync.RWMutex
	desc      *RangeDescriptor // nil: uninitialized (waiting for a snapshot)
	lease     Lease
	applied   uint64
	destroyed bool
	// Volatile leaseholder state. The lease is usable only if
	// lease.Holder is this node, lease.Seq == leaseSeqMine and the Raft
	// term is still leaseTerm (leader continuously since acquisition).
	leaseTerm    uint64
	leaseSeqMine uint64
	// cacheSeq is the lease sequence up to which tsCache is known to
	// cover every read served on this range.
	cacheSeq uint64
	tsCache  *tsCache

	dirty           atomic.Int64 // bytes written since the last split check
	gcHint          atomic.Bool
	created         time.Time
	leaderlessSince time.Time // store scanner only
	hintSince       time.Time // store scanner only
	lastSplitSize   int64     // store admin loop only
}

func newReplica(s *Store, id RangeID) *Replica {
	return &Replica{store: s, rangeID: id, tsCache: newTSCache(), created: time.Now()}
}

// Desc returns the replica's descriptor (nil if uninitialized). The
// returned value must not be modified.
func (r *Replica) Desc() *RangeDescriptor {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.desc
}

func (r *Replica) RangeID() RangeID { return r.rangeID }

// ---- raft.StateMachine ----

func (r *Replica) AppliedIndex() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.applied
}

func (r *Replica) Apply(index uint64, data []byte) any {
	var cmd Command
	if err := gobDecode(data, &cmd); err != nil {
		return applyResult{Err: err}
	}
	s := r.store
	r.mu.RLock()
	lease, desc, destroyed := r.lease, r.desc, r.destroyed
	r.mu.RUnlock()
	if destroyed {
		return applyResult{Rejected: true}
	}
	var res applyResult
	var b storage.Batch
	var newDesc *RangeDescriptor
	var rhs *RangeDescriptor
	removed := false
	switch {
	case cmd.Lease != nil:
		res.Prev = lease
		lease = Lease{Seq: lease.Seq + 1, Holder: cmd.Lease.Holder}
	case cmd.LeaseSeq != lease.Seq:
		res.Rejected = true
	default:
		b.Ops = cmd.Ops
		if cmd.Split != nil && desc != nil {
			newDesc = cmd.Split.LHS.Clone()
			b.Put(rangeDescKey(r.rangeID), newDesc.encode())
			sr := cmd.Split.RHS.Clone()
			if _, member := sr.Replica(s.nodeID); !member {
				// Not part of the new range: drop its data here.
				for _, sp := range dataSpans(sr.StartKey, sr.EndKey) {
					clearSpan(s.eng, &b, sp[0], sp[1])
				}
			} else if !s.hasReplica(sr.RangeID) {
				b.Put(rangeDescKey(sr.RangeID), sr.encode())
				b.Put(rangeStateKey(sr.RangeID), encodeState(0, Lease{Seq: 1, Holder: lease.Holder}))
				b.Put(rangePeersKey(sr.RangeID), encodePeers(sr.Voters()))
				rhs = sr
			}
		}
		if cmd.Change != nil && desc != nil {
			newDesc = cmd.Change.Desc.Clone()
			b.Put(rangeDescKey(r.rangeID), newDesc.encode())
			_, member := newDesc.Replica(s.nodeID)
			removed = !member
		}
	}
	res.Lease = lease
	b.Put(rangeStateKey(r.rangeID), encodeState(index, lease))
	if err := s.eng.Apply(&b, false); err != nil {
		return applyResult{Err: err}
	}
	var size int64
	for i := range cmd.Ops {
		size += int64(len(cmd.Ops[i].Key) + len(cmd.Ops[i].Value))
	}
	r.dirty.Add(size)
	r.mu.Lock()
	r.applied, r.lease = index, lease
	if newDesc != nil {
		r.desc = newDesc
	}
	r.mu.Unlock()
	if rhs != nil {
		s.createSplitReplica(r, rhs, Lease{Seq: 1, Holder: lease.Holder})
	}
	if cmd.Split != nil && !res.Rejected {
		s.compactSoon(r)
	}
	if removed {
		r.gcHint.Store(true)
	}
	return res
}

type snapshotData struct {
	Desc    RangeDescriptor
	Lease   Lease
	Applied uint64
	KVs     []storage.Op
}

// Snapshot serializes the range: descriptor, lease and all MVCC data
// and txn records in its span. Called with the Raft node lock held, so
// no command is applying concurrently.
func (r *Replica) Snapshot() ([]byte, error) {
	r.mu.RLock()
	desc, lease, applied := r.desc, r.lease, r.applied
	r.mu.RUnlock()
	if desc == nil {
		return nil, errors.New("kv: snapshot of uninitialized replica")
	}
	sd := snapshotData{Desc: *desc, Lease: lease, Applied: applied}
	snap := r.store.eng.NewSnapshot()
	defer snap.Close()
	for _, sp := range dataSpans(desc.StartKey, desc.EndKey) {
		it := snap.NewIter(sp[0], sp[1])
		for it.First(); it.Valid(); it.Next() {
			sd.KVs = append(sd.KVs, storage.Op{Kind: storage.OpPut,
				Key: append([]byte(nil), it.Key()...), Value: append([]byte(nil), it.Value()...)})
		}
		it.Close()
	}
	return gobEncode(&sd), nil
}

// Restore replaces the replica's state with a snapshot. It fails if the
// snapshot's span overlaps another initialized replica on this store
// (a stale pre-split snapshot); the store then discards this replica
// and it is recreated from a newer snapshot.
func (r *Replica) Restore(data []byte) error {
	var sd snapshotData
	if err := gobDecode(data, &sd); err != nil {
		return err
	}
	if sd.Desc.RangeID != r.rangeID {
		return fmt.Errorf("kv: snapshot for r%d restored into r%d", sd.Desc.RangeID, r.rangeID)
	}
	s := r.store
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, o := range s.replicas {
		if o == r {
			continue
		}
		if od := o.Desc(); od != nil && spansOverlap(od.StartKey, od.EndKey, sd.Desc.StartKey, sd.Desc.EndKey) {
			return fmt.Errorf("kv: snapshot %s overlaps local replica %s", &sd.Desc, od)
		}
	}
	old := r.Desc()
	var b storage.Batch
	clear := func(lo, hi []byte) {
		for _, sp := range dataSpans(lo, hi) {
			clearSpan(s.eng, &b, sp[0], sp[1])
		}
	}
	clear(sd.Desc.StartKey, sd.Desc.EndKey)
	if old != nil {
		// Parts of the old span not covered by the new one (the replica
		// was behind a split) are orphaned: no other replica here owns them.
		if string(old.StartKey) < string(sd.Desc.StartKey) {
			clear(old.StartKey, minKey(old.EndKey, sd.Desc.StartKey))
		}
		if string(old.EndKey) > string(sd.Desc.EndKey) {
			clear(maxKey(old.StartKey, sd.Desc.EndKey), old.EndKey)
		}
	}
	b.Ops = append(b.Ops, sd.KVs...)
	b.Put(rangeDescKey(r.rangeID), sd.Desc.encode())
	b.Put(rangeStateKey(r.rangeID), encodeState(sd.Applied, sd.Lease))
	if err := s.eng.Apply(&b, false); err != nil {
		return err
	}
	r.mu.Lock()
	r.desc = sd.Desc.Clone()
	r.lease, r.applied = sd.Lease, sd.Applied
	r.leaseSeqMine, r.cacheSeq = 0, 0
	r.mu.Unlock()
	return nil
}

func spansOverlap(alo, ahi, blo, bhi []byte) bool {
	return string(alo) < string(bhi) && string(blo) < string(ahi)
}

// ---- lease ----

func (r *Replica) notLeaseholder(hint NodeID) *Error {
	if hint == r.store.nodeID {
		hint = 0
	}
	return &Error{Kind: ErrNotLeaseholder, Leader: hint, Desc: r.Desc()}
}

func (r *Replica) raftErr(err error) *Error {
	if hint, ok := raft.IsNotLeader(err); ok {
		return r.notLeaseholder(hint)
	}
	return newError(ErrUnavailable, "r%d: %v", r.rangeID, err)
}

func (r *Replica) leaseValidAt(st *raft.Status) (uint64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ok := st.Role == raft.Leader && r.lease.Holder == r.store.nodeID && r.lease.Seq == r.leaseSeqMine &&
		r.leaseSeqMine != 0 && r.leaseTerm == st.Term && !r.destroyed
	return r.lease.Seq, ok
}

// holdsLease reports whether this replica currently holds a usable lease.
func (r *Replica) holdsLease() bool {
	n := r.node.Load()
	if n == nil {
		return false
	}
	st := n.StatusLite()
	_, ok := r.leaseValidAt(&st)
	return ok
}

func (r *Replica) leaseStillValid(seq uint64) bool {
	n := r.node.Load()
	if n == nil {
		return false
	}
	st := n.StatusLite()
	cur, ok := r.leaseValidAt(&st)
	return ok && cur == seq
}

// ensureLease makes this replica the leaseholder if it is the Raft
// leader, and returns the lease sequence to evaluate under.
//
// A new lease is a replicated command; once applied, every command
// evaluated under an older lease is rejected at apply time. Unless this
// node also held the previous lease with an intact timestamp cache, it
// then waits out the maximum clock offset and sets the cache's
// low-water mark to (physical now + max offset) taken before the wait:
// HLC wall times never exceed some node's physical clock, so that mark
// is above every read the previous leaseholder can have served, and
// after the wait it is no longer in the future.
func (r *Replica) ensureLease(ctx context.Context) (uint64, *Error) {
	n := r.node.Load()
	if n == nil {
		return 0, newError(ErrRangeNotFound, "r%d not found on n%d", r.rangeID, r.store.nodeID)
	}
	for {
		st := n.StatusLite()
		if st.Role != raft.Leader {
			return 0, r.notLeaseholder(st.Leader)
		}
		if seq, ok := r.leaseValidAt(&st); ok {
			return seq, nil
		}
		if err := r.acquireLease(ctx, n); err != nil {
			return 0, err
		}
	}
}

func (r *Replica) acquireLease(ctx context.Context, n *raft.Node) *Error {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()
	st := n.StatusLite()
	if st.Role != raft.Leader {
		return r.notLeaseholder(st.Leader)
	}
	if _, ok := r.leaseValidAt(&st); ok {
		return nil
	}
	s := r.store
	pctx, cancel := context.WithTimeout(ctx, s.cfg.ProposeTimeout)
	defer cancel()
	v, err := n.Propose(pctx, gobEncode(&Command{Lease: &Lease{Holder: s.nodeID}}))
	if err != nil {
		return r.raftErr(err)
	}
	ar := v.(applyResult)
	if ar.Err != nil {
		return newError(ErrGeneric, "%v", ar.Err)
	}
	r.mu.RLock()
	intact := ar.Prev.Seq == 0 || (ar.Prev.Holder == s.nodeID && r.cacheSeq == ar.Prev.Seq)
	r.mu.RUnlock()
	if !intact {
		off := s.clock.MaxOffset()
		low := hlc.Timestamp{WallTime: s.clock.PhysicalNow() + int64(off)}
		t := time.NewTimer(off)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return newError(ErrUnavailable, "r%d: lease acquisition interrupted", r.rangeID)
		case <-s.stopc:
			t.Stop()
			return newError(ErrUnavailable, "node stopping")
		}
		s.clock.Forward(low)
		r.tsCache.reset(low)
	}
	st2 := n.StatusLite()
	if st2.Role != raft.Leader || st2.Term != st.Term {
		return r.notLeaseholder(st2.Leader)
	}
	r.mu.Lock()
	if r.lease.Seq == ar.Lease.Seq {
		r.leaseSeqMine, r.leaseTerm, r.cacheSeq = ar.Lease.Seq, st.Term, ar.Lease.Seq
	}
	r.mu.Unlock()
	return nil
}

// ---- request path ----

var descLatch = latchSpan{lo: []byte("x"), write: true}

func (r *Replica) latchSpans(ba *BatchRequest, desc *RangeDescriptor) []latchSpan {
	spans := make([]latchSpan, 0, len(ba.Requests)+1)
	for i := range ba.Requests {
		req := &ba.Requests[i]
		switch {
		case req.Method == PushTxn:
			spans = append(spans, txnLatch(req.Pushee.ID))
		case req.Method.txnRecordOp():
			if ba.Txn != nil {
				spans = append(spans, txnLatch(ba.Txn.ID))
			}
			if req.Split != nil {
				spans = append(spans, descLatch, dataLatch(desc.StartKey, desc.EndKey, true))
			}
			if req.Change != nil {
				spans = append(spans, descLatch)
			}
		default:
			spans = append(spans, dataLatch(req.Key, req.EndKey, !req.Method.readOnly()))
		}
	}
	return spans
}

func checkBounds(ba *BatchRequest, desc *RangeDescriptor) *Error {
	for i := range ba.Requests {
		req := &ba.Requests[i]
		ok := desc.ContainsKey(req.Key)
		if req.isSpan() && !req.Method.txnRecordOp() {
			ok = desc.ContainsSpan(req.Key, req.EndKey)
		}
		if !ok {
			return &Error{Kind: ErrRangeKeyMismatch, Desc: desc,
				Msg: fmt.Sprintf("%s %q-%q not in %s", req.Method, req.Key, req.EndKey, desc)}
		}
	}
	return nil
}

func errResp(e *Error) *BatchResponse { return &BatchResponse{Err: e} }

// Send evaluates a batch on this replica (which must be, or become, the
// leaseholder) and returns once its effects are applied.
func (r *Replica) Send(ctx context.Context, ba *BatchRequest) *BatchResponse {
	for {
		br, retry := r.sendOnce(ctx, ba)
		if !retry {
			return br
		}
		if ctx.Err() != nil {
			return errResp(newError(ErrUnavailable, "r%d: %v", r.rangeID, ctx.Err()))
		}
	}
}

type proposeResult struct {
	v   any
	err error
}

func (r *Replica) sendOnce(ctx context.Context, ba *BatchRequest) (_ *BatchResponse, retry bool) {
	s := r.store
	seq, perr := r.ensureLease(ctx)
	if perr != nil {
		return errResp(perr), false
	}
	n := r.node.Load()
	desc := r.Desc()
	if desc == nil || n == nil {
		return errResp(newError(ErrRangeNotFound, "r%d not initialized on n%d", r.rangeID, s.nodeID)), false
	}
	g, ok := r.latches.acquire(ctx, s.stopc, r.latchSpans(ba, desc))
	if !ok {
		return errResp(newError(ErrUnavailable, "r%d: interrupted waiting for latches", r.rangeID)), false
	}
	release := func() { r.latches.release(g) }
	desc = r.Desc() // a split may have applied while we waited
	if perr := checkBounds(ba, desc); perr != nil {
		release()
		return errResp(perr), false
	}
	now := s.clock.Now()
	// confirm verifies (with a quorum round) that this node is still
	// the leader, so the state just evaluated against was current.
	confirm := func() *Error {
		if err := n.ReadIndex(ctx); err != nil {
			return r.raftErr(err)
		}
		return nil
	}

	if ba.readOnly() {
		defer release()
		if perr := confirm(); perr != nil {
			return errResp(perr), false
		}
		if !r.leaseStillValid(seq) {
			return nil, true
		}
		return r.evalRead(ba, now), false
	}

	var txn *mvcc.TxnMeta
	ts := now.Forward(ba.Timestamp)
	var txnID mvcc.TxnID
	if ba.Txn != nil {
		c := ba.Txn.Clone()
		txn, txnID = &c, c.ID
	}
	// Never write at or below a timestamp already read by someone else.
	for i := range ba.Requests {
		req := &ba.Requests[i]
		switch req.Method {
		case Put, CPut, Delete, DeleteRange:
			rts := r.tsCache.get(req.Key, req.EndKey, txnID)
			if txn != nil {
				if txn.WriteTimestamp.LessEq(rts) {
					txn.WriteTimestamp = rts.Next()
				}
			} else if ts.LessEq(rts) {
				ts = rts.Next()
			}
		}
	}
	var resps []Response
	var cmd Command
	var err error
	for {
		b := mvcc.NewBatch(s.eng)
		cmd = Command{LeaseSeq: seq}
		resps, err = r.evalWrite(b, ba, txn, ts, now, &cmd, desc)
		var wto *mvcc.WriteTooOldError
		if errors.As(err, &wto) && (txn == nil || wto.ExistingTS.LessEq(txn.ReadTimestamp)) {
			// Not a conflict with anything this writer has (not) seen:
			// just write above the existing version.
			if txn != nil {
				txn.WriteTimestamp = wto.ActualTimestamp
			} else {
				ts = wto.ActualTimestamp
			}
			continue
		}
		cmd.Ops = b.Repr().Ops
		break
	}
	if err != nil {
		perr := toError(err)
		if cerr := confirm(); cerr != nil {
			perr = cerr
		}
		release()
		return errResp(perr), false
	}
	br := &BatchResponse{Responses: resps, Txn: txn, Timestamp: ts}
	if len(cmd.Ops) == 0 && cmd.Split == nil && cmd.Change == nil {
		perr := confirm()
		release()
		if perr != nil {
			return errResp(perr), false
		}
		return br, false
	}
	// Latches are released only when the proposal's fate is known, even
	// if the caller gives up earlier: a later evaluation must never run
	// against state that an in-flight command may still change.
	done := make(chan proposeResult, 1)
	data := gobEncode(&cmd)
	go func() {
		v, err := n.Propose(context.Background(), data)
		release()
		done <- proposeResult{v, err}
	}()
	select {
	case pr := <-done:
		if pr.err != nil {
			if _, ok := raft.IsNotLeader(pr.err); ok {
				return errResp(r.raftErr(pr.err)), false
			}
			if errors.Is(pr.err, raft.ErrProposalDropped) {
				return nil, true
			}
			return errResp(newError(ErrAmbiguous, "r%d: %v", r.rangeID, pr.err)), false
		}
		ar := pr.v.(applyResult)
		if ar.Err != nil {
			return errResp(newError(ErrGeneric, "r%d: apply: %v", r.rangeID, ar.Err)), false
		}
		if ar.Rejected {
			return nil, true
		}
		return br, false
	case <-ctx.Done():
		return errResp(newError(ErrAmbiguous, "r%d: %v", r.rangeID, ctx.Err())), false
	}
}

func toError(err error) *Error {
	var (
		ke  *Error
		wie *mvcc.WriteIntentError
		wto *mvcc.WriteTooOldError
		rue *mvcc.ReadWithinUncertaintyIntervalError
		cfe *mvcc.ConditionFailedError
		rfe *mvcc.RefreshFailedError
	)
	switch {
	case errors.As(err, &ke):
		return ke
	case errors.As(err, &wie):
		return &Error{Kind: ErrWriteIntent, WriteIntent: wie}
	case errors.As(err, &wto):
		return &Error{Kind: ErrWriteTooOld, WriteTooOld: wto}
	case errors.As(err, &rue):
		return &Error{Kind: ErrUncertainty, Uncertainty: rue}
	case errors.As(err, &cfe):
		return &Error{Kind: ErrConditionFailed, Msg: cfe.Error()}
	case errors.As(err, &rfe):
		return &Error{Kind: ErrRefreshFailed, Msg: rfe.Error()}
	}
	return newError(ErrGeneric, "%v", err)
}

// ---- evaluation ----

func (r *Replica) evalRead(ba *BatchRequest, now hlc.Timestamp) *BatchResponse {
	s := r.store
	txn := ba.Txn
	ts := now.Forward(ba.Timestamp)
	limit := ba.UncertaintyLimit
	var txnID mvcc.TxnID
	if txn != nil {
		ts, txnID = txn.ReadTimestamp, txn.ID
	} else {
		// A value committed by a txn coordinated elsewhere may carry a
		// timestamp slightly above this node's clock.
		limit = hlc.Timestamp{WallTime: ts.WallTime + int64(s.clock.MaxOffset()), Logical: ts.Logical}
	}
	br := &BatchResponse{Responses: make([]Response, len(ba.Requests))}
	// Intents of transactions the reader has verified (by pushing them)
	// to be still pending after it started, and that sit above its read
	// timestamp, cannot have committed before the read began: they are
	// skipped instead of treated as uncertain.
	ignorable := func(ins []mvcc.Intent) bool {
		for _, in := range ins {
			ok := ts.Less(in.Txn.WriteTimestamp)
			if ok {
				ok = false
				for _, id := range ba.IgnoreTxns {
					if id == in.Txn.ID {
						ok = true
						break
					}
				}
			}
			if !ok {
				return false
			}
		}
		return true
	}
	for i := 0; i < len(ba.Requests); i++ {
		req := &ba.Requests[i]
		resp := &br.Responses[i]
		opts := mvcc.ReadOptions{GlobalUncertaintyLimit: limit, MaxKeys: req.MaxKeys, Inconsistent: ba.Inconsistent && txn == nil}
		lo, hi := req.Key, req.EndKey
		readTS := ts
		do := func() (skipped []mvcc.Intent, err error) {
			switch req.Method {
			case Get:
				var res mvcc.GetResult
				if res, err = mvcc.Get(s.eng, req.Key, ts, txn, opts); err == nil {
					resp.Value, resp.Exists = res.Value, res.Exists
					if res.Intent != nil {
						skipped = append(skipped, *res.Intent)
					}
				}
			case Scan, ReverseScan:
				var res mvcc.ScanResult
				if req.Method == Scan {
					res, err = mvcc.Scan(s.eng, req.Key, req.EndKey, ts, txn, opts)
				} else {
					res, err = mvcc.ReverseScan(s.eng, req.Key, req.EndKey, ts, txn, opts)
				}
				if err == nil {
					skipped = res.Intents
					resp.KVs = make([]KeyValue, len(res.KVs))
					for j, kv := range res.KVs {
						resp.KVs[j] = KeyValue{Key: kv.Key, Value: kv.Value}
					}
					if resp.ResumeKey = res.ResumeKey; res.ResumeKey != nil {
						if req.Method == Scan {
							hi = res.ResumeKey
						} else {
							lo = res.ResumeKey
						}
					}
				}
			case Refresh:
				end := hi
				if len(end) == 0 {
					end = keyNext(lo)
				}
				err = mvcc.Refresh(s.eng, lo, end, req.RefreshFrom, req.RefreshTo, txnID)
				readTS = req.RefreshTo
			default:
				err = fmt.Errorf("kv: %s in read-only batch", req.Method)
			}
			return
		}
		_, err := do()
		var wie *mvcc.WriteIntentError
		if errors.As(err, &wie) && len(ba.IgnoreTxns) > 0 && ignorable(wie.Intents) {
			opts.Inconsistent = true
			var skipped []mvcc.Intent
			if skipped, err = do(); err == nil && !ignorable(skipped) {
				err = &mvcc.WriteIntentError{Intents: skipped}
			}
		}
		if err != nil {
			var rue *mvcc.ReadWithinUncertaintyIntervalError
			if txn == nil && errors.As(err, &rue) {
				// No snapshot to preserve: read above the uncertain value.
				ts = rue.ValueTimestamp
				s.clock.Forward(ts)
				i = -1
				continue
			}
			pe := toError(err)
			pe.Timestamp = ts
			return errResp(pe)
		}
		r.tsCache.add(lo, hi, readTS, txnID)
	}
	br.Timestamp = ts
	return br
}

func higherPriority(prio int32, id mvcc.TxnID, than *mvcc.TxnMeta) bool {
	if prio != than.Priority {
		return prio > than.Priority
	}
	return string(id[:]) > string(than.ID[:])
}

func (r *Replica) evalWrite(b *mvcc.Batch, ba *BatchRequest, txn *mvcc.TxnMeta, ts, now hlc.Timestamp,
	cmd *Command, desc *RangeDescriptor) ([]Response, error) {
	s := r.store
	resps := make([]Response, len(ba.Requests))
	for i := range ba.Requests {
		req := &ba.Requests[i]
		resp := &resps[i]
		if req.Method.txnRecordOp() && req.Method != PushTxn && txn == nil {
			return nil, newError(ErrGeneric, "%s without a transaction", req.Method)
		}
		switch req.Method {
		case Put:
			if err := mvcc.Put(b, req.Key, req.Value, ts, txn); err != nil {
				return nil, err
			}
		case CPut:
			var exp []byte
			if req.ExpExists {
				exp = append([]byte{}, req.ExpValue...)
			}
			if err := mvcc.ConditionalPut(b, req.Key, req.Value, exp, ts, txn); err != nil {
				return nil, err
			}
		case Delete:
			existed, err := mvcc.Delete(b, req.Key, ts, txn)
			if err != nil {
				return nil, err
			}
			resp.Exists = existed
		case DeleteRange:
			keys, resume, err := mvcc.DeleteRange(b, req.Key, req.EndKey, ts, txn, req.MaxKeys)
			if err != nil {
				return nil, err
			}
			resp.Keys, resp.ResumeKey = keys, resume
			// It also read the span: no phantoms below our read timestamp.
			rts, id := ts, mvcc.TxnID{}
			if txn != nil {
				rts, id = txn.ReadTimestamp, txn.ID
			}
			r.tsCache.add(req.Key, req.EndKey, rts, id)
		case ResolveIntent:
			if req.isSpan() {
				n, _, err := mvcc.ResolveIntentRange(b, req.Key, req.EndKey, &req.IntentTxn, req.Status, 0)
				if err != nil {
					return nil, err
				}
				resp.Num = n
			} else if ok, err := mvcc.ResolveIntent(b, req.Key, &req.IntentTxn, req.Status); err != nil {
				return nil, err
			} else if ok {
				resp.Num = 1
			}
		case GC:
			st, err := mvcc.GC(b, req.Key, req.EndKey, req.GCThreshold)
			if err != nil {
				return nil, err
			}
			resp.Num = st.VersionsRemoved

		case HeartbeatTxn:
			rec, ok, err := mvcc.GetTxnRecord(b, txn.Key, txn.ID)
			if err != nil {
				return nil, err
			}
			switch {
			case !ok && req.Create:
				rec = &mvcc.TxnRecord{Meta: txn.Clone(), Status: mvcc.Pending, LastHeartbeat: now}
				mvcc.PutTxnRecord(b, rec)
			case !ok || rec.Status == mvcc.Aborted:
				return nil, newError(ErrTxnAborted, "txn %s aborted", txn.ID.Short())
			case rec.Status == mvcc.Pending:
				rec.LastHeartbeat = now
				mvcc.PutTxnRecord(b, rec)
			}
			resp.TxnStatus, resp.TxnMeta = rec.Status, rec.Meta

		case EndTxn:
			rec, ok, err := mvcc.GetTxnRecord(b, txn.Key, txn.ID)
			if err != nil {
				return nil, err
			}
			if !ok {
				if !req.Commit {
					resp.TxnStatus, resp.TxnMeta = mvcc.Aborted, *txn
					break
				}
				// Never create a record at commit time: a pusher may have
				// aborted the txn and the record been collected since.
				return nil, newError(ErrTxnAborted, "txn %s: no record at commit", txn.ID.Short())
			}
			switch rec.Status {
			case mvcc.Aborted:
				if req.Commit {
					return nil, newError(ErrTxnAborted, "txn %s aborted", txn.ID.Short())
				}
			case mvcc.Committed:
				if !req.Commit {
					return nil, newError(ErrGeneric, "txn %s already committed", txn.ID.Short())
				}
			case mvcc.Pending:
				if !req.Commit {
					rec.Status = mvcc.Aborted
					mvcc.PutTxnRecord(b, rec)
					break
				}
				cts := txn.WriteTimestamp.Forward(rec.Meta.WriteTimestamp)
				if txn.Isolation == mvcc.Serializable && txn.ReadTimestamp.Less(cts) {
					// The coordinator must refresh its reads up to the
					// (pushed) commit timestamp first.
					return nil, &Error{Kind: ErrCommitRetry, Timestamp: cts}
				}
				if t := req.Split; t != nil {
					if desc.Generation != t.ExpGeneration || t.LHS.RangeID != r.rangeID {
						return nil, newError(ErrTriggerFailed, "split of %s: descriptor changed", desc)
					}
					cmd.Split = t
				}
				if t := req.Change; t != nil {
					if desc.Generation != t.ExpGeneration || t.Desc.RangeID != r.rangeID {
						return nil, newError(ErrTriggerFailed, "replica change of %s: descriptor changed", desc)
					}
					cmd.Change = t
				}
				rec.Status = mvcc.Committed
				rec.Meta.WriteTimestamp = cts
				rec.LastHeartbeat = now
				rec.IntentSpans = req.IntentSpans
				mvcc.PutTxnRecord(b, rec)
			}
			resp.TxnStatus, resp.TxnMeta = rec.Status, rec.Meta

		case PushTxn:
			p := &req.Pushee
			rec, ok, err := mvcc.GetTxnRecord(b, p.Key, p.ID)
			if err != nil {
				return nil, err
			}
			if !ok {
				// Records are created before the first intent and removed
				// only after all intents are resolved, so this intent
				// belongs to a finished (or never committed) attempt.
				// Leave an ABORTED record so it can never commit.
				rec = &mvcc.TxnRecord{Meta: p.Clone(), Status: mvcc.Aborted, LastHeartbeat: now}
				mvcc.PutTxnRecord(b, rec)
			} else if rec.Status == mvcc.Pending {
				expired := rec.LastHeartbeat.WallTime+int64(s.cfg.TxnExpiration) < now.WallTime
				switch {
				case expired:
					rec.Status = mvcc.Aborted
					mvcc.PutTxnRecord(b, rec)
				case req.PushType == PushTimestamp:
					if rec.Meta.WriteTimestamp.LessEq(req.PushTo) {
						rec.Meta.WriteTimestamp = req.PushTo.Next()
						mvcc.PutTxnRecord(b, rec)
					}
				case req.Force && higherPriority(req.PusherPriority, req.PusherID, &rec.Meta):
					rec.Status = mvcc.Aborted
					mvcc.PutTxnRecord(b, rec)
				default:
					return nil, &Error{Kind: ErrTxnPushFailed}
				}
			}
			resp.TxnStatus, resp.TxnMeta = rec.Status, rec.Meta

		case TxnGC:
			rec, ok, err := mvcc.GetTxnRecord(b, txn.Key, txn.ID)
			if err != nil {
				return nil, err
			}
			if ok && rec.Status != mvcc.Pending {
				mvcc.DeleteTxnRecord(b, txn.Key, txn.ID)
			}
		default:
			return nil, newError(ErrGeneric, "kv: %s in write batch", req.Method)
		}
	}
	return resps, nil
}
