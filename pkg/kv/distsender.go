package kv

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/mvcc"
)

// DistSender routes requests to ranges: it resolves keys to range
// descriptors through the meta index (cached), finds the leaseholder,
// splits span requests at range boundaries, retries on stale routing
// information and unavailable nodes, and pushes/resolves conflicting
// intents.
type DistSender struct {
	node   *Node
	self   NodeID
	clock  *hlc.Clock
	dialer Dialer
	cfg    *Config

	mu      sync.Mutex
	descs   []*RangeDescriptor // non-overlapping, sorted by StartKey
	leaders map[RangeID]NodeID
	r1      []NodeID // last known replicas of range 1
}

func newDistSender(n *Node) *DistSender {
	return &DistSender{node: n, self: n.cfg.NodeID, clock: n.clock, dialer: n.cfg.Dialer, cfg: &n.cfg, leaders: map[RangeID]NodeID{}}
}

// ---- range descriptor cache ----

func (ds *DistSender) cached(key []byte, inclusiveEnd bool) *RangeDescriptor {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	for _, d := range ds.descs {
		s, e := bytes.Compare(key, d.StartKey), bytes.Compare(key, d.EndKey)
		if (!inclusiveEnd && s >= 0 && e < 0) || (inclusiveEnd && s > 0 && e <= 0) {
			return d
		}
	}
	return nil
}

func (ds *DistSender) insert(d *RangeDescriptor) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	for _, o := range ds.descs {
		if o.RangeID == d.RangeID && o.Generation > d.Generation {
			return
		}
	}
	keep := ds.descs[:0]
	for _, o := range ds.descs {
		if o.RangeID != d.RangeID && !spansOverlap(o.StartKey, o.EndKey, d.StartKey, d.EndKey) {
			keep = append(keep, o)
		}
	}
	ds.descs = append(keep, d)
	if d.RangeID == 1 {
		ds.r1 = nodesOf(d)
	}
}

func (ds *DistSender) evict(id RangeID) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	keep := ds.descs[:0]
	for _, o := range ds.descs {
		if o.RangeID != id {
			keep = append(keep, o)
		}
	}
	ds.descs = keep
	delete(ds.leaders, id)
	if id == 1 {
		ds.r1 = nil
	}
}

func nodesOf(d *RangeDescriptor) []NodeID {
	out := make([]NodeID, len(d.Replicas))
	for i, r := range d.Replicas {
		out[i] = r.NodeID
	}
	return out
}

// firstRange is a stand-in descriptor for the part of range 1 that can
// never be split off, used to reach the meta index itself.
func (ds *DistSender) firstRange() *RangeDescriptor {
	ds.mu.Lock()
	nodes := append([]NodeID(nil), ds.r1...)
	ds.mu.Unlock()
	if len(nodes) == 0 {
		nodes = ds.dialer.Nodes()
	}
	d := &RangeDescriptor{RangeID: 1, StartKey: KeyMin, EndKey: UserKeyMin}
	for _, n := range nodes {
		d.Replicas = append(d.Replicas, ReplicaDescriptor{NodeID: n})
	}
	return d
}

// lookup returns the descriptor of the range containing key (or, with
// inclusiveEnd, the range whose span ends at or after key and starts
// before it: used by reverse scans).
func (ds *DistSender) lookup(ctx context.Context, key []byte, inclusiveEnd bool) (*RangeDescriptor, *Error) {
	if d := ds.cached(key, inclusiveEnd); d != nil {
		return d, nil
	}
	if c := bytes.Compare(key, UserKeyMin); c < 0 || (c == 0 && inclusiveEnd) {
		return ds.firstRange(), nil
	}
	d, perr := ds.lookupMeta(ctx, key, inclusiveEnd)
	if perr != nil {
		return nil, perr
	}
	ds.insert(d)
	return d, nil
}

// lookupMeta reads the descriptor from the meta index (an inconsistent
// read on range 1), bypassing the cache.
func (ds *DistSender) lookupMeta(ctx context.Context, key []byte, inclusiveEnd bool) (*RangeDescriptor, *Error) {
	from := MetaKey(keyNext(key))
	if inclusiveEnd {
		from = MetaKey(key)
	}
	for {
		ba := &BatchRequest{Requests: []Request{{Method: Scan, Key: from, EndKey: metaMax, MaxKeys: 1}}, Inconsistent: true}
		// sendRPC, not sendToDesc: an inconsistent read never returns
		// WriteIntentError, and pushing from here would recurse.
		br, perr := ds.sendRPC(ctx, ba, ds.firstRange())
		if perr != nil {
			if perr.Kind == ErrRangeKeyMismatch && ctx.Err() == nil {
				continue
			}
			return nil, perr
		}
		if len(br.Responses[0].KVs) == 0 {
			return nil, newError(ErrGeneric, "no range descriptor for key %q", key)
		}
		d, err := decodeDescriptor(br.Responses[0].KVs[0].Value)
		if err != nil {
			return nil, newError(ErrGeneric, "corrupt range descriptor: %v", err)
		}
		return d, nil
	}
}

// ---- sending ----

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// sendRPC sends ba to the replicas of desc until one (the leaseholder)
// evaluates it. ErrRangeKeyMismatch means "routing info was stale and
// has been dropped: look the range up again".
func (ds *DistSender) sendRPC(ctx context.Context, ba *BatchRequest, desc *RangeDescriptor) (*BatchResponse, *Error) {
	ba.RangeID, ba.From = desc.RangeID, ds.self
	sent := false
	ctxErr := func() *Error {
		if sent && !ba.readOnly() {
			return newError(ErrAmbiguous, "%v", ctx.Err())
		}
		return newError(ErrUnavailable, "%v", ctx.Err())
	}
	for round := 0; round < 2; round++ {
		ds.mu.Lock()
		leader := ds.leaders[desc.RangeID]
		ds.mu.Unlock()
		var queue []NodeID
		if leader != 0 {
			queue = append(queue, leader)
		}
		for _, n := range nodesOf(desc) {
			if n != leader {
				queue = append(queue, n)
			}
		}
		tries := map[NodeID]int{}
		for len(queue) > 0 {
			to := queue[0]
			queue = queue[1:]
			if tries[to] >= 2 {
				continue
			}
			tries[to]++
			if ctx.Err() != nil {
				return nil, ctxErr()
			}
			ba.Now = ds.clock.Now()
			br, err := ds.dialer.Send(ctx, to, ba)
			sent = true
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctxErr()
				}
				continue
			}
			_ = ds.clock.Update(br.Now)
			if br.Err == nil {
				ds.mu.Lock()
				ds.leaders[desc.RangeID] = to
				ds.mu.Unlock()
				return br, nil
			}
			switch e := br.Err; e.Kind {
			case ErrNotLeaseholder:
				if e.Desc != nil && e.Desc.RangeID == 1 {
					ds.mu.Lock()
					ds.r1 = nodesOf(e.Desc)
					ds.mu.Unlock()
				}
				if e.Desc != nil {
					for _, n := range nodesOf(e.Desc) {
						if _, seen := tries[n]; !seen && !contains(queue, n) {
							queue = append(queue, n)
						}
					}
				}
				if e.Leader != 0 {
					queue = append([]NodeID{e.Leader}, queue...)
				}
			case ErrRangeNotFound, ErrUnavailable, ErrAmbiguous:
			case ErrRangeKeyMismatch:
				ds.evict(desc.RangeID)
				if e.Desc != nil && e.Desc.RangeID != 1 {
					ds.insert(e.Desc)
				}
				return nil, e
			default:
				return nil, e
			}
		}
		if !sleepCtx(ctx, time.Duration(round+1)*10*time.Millisecond) {
			return nil, ctxErr()
		}
	}
	ds.evict(desc.RangeID)
	return nil, &Error{Kind: ErrRangeKeyMismatch, Msg: "no replica could serve the request"}
}

// sendToDesc is sendRPC plus conflict handling: intents of other
// transactions are pushed / resolved and the request retried.
func (ds *DistSender) sendToDesc(ctx context.Context, ba *BatchRequest, desc *RangeDescriptor) (*BatchResponse, *Error) {
	for {
		br, perr := ds.sendRPC(ctx, ba, desc)
		if perr == nil || perr.Kind != ErrWriteIntent {
			return br, perr
		}
		if perr = ds.handleWriteIntent(ctx, ba, perr); perr != nil {
			return nil, perr
		}
	}
}

// Send executes a single-request batch, wherever its keys live. Span
// requests are sent range by range in key order (reverse for
// ReverseScan) and their results combined. ba is modified.
func (ds *DistSender) Send(ctx context.Context, ba *BatchRequest) (*BatchResponse, *Error) {
	if len(ba.Requests) != 1 {
		return nil, newError(ErrGeneric, "DistSender.Send takes exactly one request")
	}
	orig := ba.Requests[0]
	if !orig.isSpan() || orig.Method.txnRecordOp() {
		for {
			desc, perr := ds.lookup(ctx, orig.Key, false)
			if perr != nil {
				return nil, perr
			}
			br, perr := ds.sendToDesc(ctx, ba, desc)
			if perr != nil && perr.Kind == ErrRangeKeyMismatch && ctx.Err() == nil {
				continue
			}
			return br, perr
		}
	}
	reverse := orig.Method == ReverseScan
	lo, hi := orig.Key, orig.EndKey
	remaining := orig.MaxKeys
	out := &BatchResponse{Responses: make([]Response, 1)}
	res := &out.Responses[0]
	for bytes.Compare(lo, hi) < 0 {
		var desc *RangeDescriptor
		var perr *Error
		if reverse {
			desc, perr = ds.lookup(ctx, hi, true)
		} else {
			desc, perr = ds.lookup(ctx, lo, false)
		}
		if perr != nil {
			return nil, perr
		}
		piece := orig
		piece.Key, piece.EndKey = maxKey(lo, desc.StartKey), minKey(hi, desc.EndKey)
		piece.MaxKeys = remaining
		ba.Requests = []Request{piece}
		br, perr := ds.sendToDesc(ctx, ba, desc)
		if perr != nil {
			if perr.Kind == ErrRangeKeyMismatch && ctx.Err() == nil {
				continue
			}
			return nil, perr
		}
		pr := &br.Responses[0]
		res.KVs = append(res.KVs, pr.KVs...)
		res.Keys = append(res.Keys, pr.Keys...)
		res.Num += pr.Num
		if br.Txn != nil {
			ba.Txn = br.Txn
		}
		out.Txn, out.Timestamp = br.Txn, br.Timestamp
		if orig.MaxKeys > 0 {
			remaining -= len(pr.KVs) + len(pr.Keys)
			if remaining <= 0 || pr.ResumeKey != nil {
				res.ResumeKey = pr.ResumeKey
				break
			}
		}
		if reverse {
			hi = piece.Key
		} else {
			lo = piece.EndKey
		}
	}
	return out, nil
}

// SendPoints executes a batch of point writes (Put/Delete/ResolveIntent, one per key)
// that may span ranges: requests are grouped by range and the groups
// sent in parallel, one Raft proposal per range. Responses are not
// returned (point writes have none worth keeping); the returned
// BatchResponse carries the highest pushed txn timestamp, if any.
func (ds *DistSender) SendPoints(ctx context.Context, ba *BatchRequest) (*BatchResponse, *Error) {
	pending := ba.Requests
	out := &BatchResponse{}
	for len(pending) > 0 {
		groups := map[RangeID][]Request{}
		descs := map[RangeID]*RangeDescriptor{}
		for _, req := range pending {
			desc, perr := ds.lookup(ctx, req.Key, false)
			if perr != nil {
				return nil, perr
			}
			groups[desc.RangeID] = append(groups[desc.RangeID], req)
			descs[desc.RangeID] = desc
		}
		type res struct {
			id   RangeID
			br   *BatchResponse
			perr *Error
		}
		ch := make(chan res, len(groups))
		for id, reqs := range groups {
			sub := *ba
			if ba.Txn != nil {
				m := ba.Txn.Clone()
				sub.Txn = &m
			}
			sub.Requests = reqs
			sub.IgnoreTxns = append([]mvcc.TxnID(nil), ba.IgnoreTxns...)
			go func(id RangeID, sub *BatchRequest) {
				br, perr := ds.sendToDesc(ctx, sub, descs[id])
				ch <- res{id, br, perr}
			}(id, &sub)
		}
		pending = nil
		var firstErr *Error
		for range groups {
			r := <-ch
			switch {
			case r.perr == nil:
				if r.br.Txn != nil {
					if out.Txn == nil {
						m := r.br.Txn.Clone()
						out.Txn = &m
					} else {
						out.Txn.WriteTimestamp = out.Txn.WriteTimestamp.Forward(r.br.Txn.WriteTimestamp)
					}
				}
			case r.perr.Kind == ErrRangeKeyMismatch && ctx.Err() == nil:
				pending = append(pending, groups[r.id]...) // re-route after a split
			case firstErr == nil:
				firstErr = r.perr
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
	}
	return out, nil
}

// handleWriteIntent deals with the intents that blocked ba: each
// blocking txn is pushed on its anchor range (readers push its
// timestamp, writers wait for it or abort it), then its intents are
// resolved according to the outcome.
func (ds *DistSender) handleWriteIntent(ctx context.Context, ba *BatchRequest, werr *Error) *Error {
	readOnly := ba.readOnly()
	req := Request{Method: PushTxn, PushType: PushAbort}
	readTS := werr.Timestamp
	if ba.Txn != nil {
		req.PusherPriority, req.PusherID = ba.Txn.Priority, ba.Txn.ID
		readTS = ba.Txn.ReadTimestamp
	}
	if readOnly {
		req.PushType, req.PushTo = PushTimestamp, readTS
	}
	done := map[mvcc.TxnID]bool{}
	for _, in := range werr.WriteIntent.Intents {
		if done[in.Txn.ID] {
			continue
		}
		done[in.Txn.ID] = true
		req.Key, req.Pushee = in.Txn.Key, in.Txn
		start := time.Now()
		backoff := 2 * time.Millisecond
		var resp Response
		for {
			if ba.aborted != nil && ba.aborted() {
				return newError(ErrTxnAborted, "txn aborted while waiting on a conflicting txn")
			}
			req.Force = time.Since(start) >= ds.cfg.PushWoundDelay
			br, perr := ds.Send(ctx, &BatchRequest{Requests: []Request{req}})
			if perr == nil {
				resp = br.Responses[0]
				break
			}
			if perr.Kind != ErrTxnPushFailed {
				return perr
			}
			if !sleepCtx(ctx, backoff) {
				return newError(ErrUnavailable, "gave up waiting for txn %s: %v", in.Txn.ID.Short(), ctx.Err())
			}
			if backoff *= 2; backoff > 50*time.Millisecond {
				backoff = 50 * time.Millisecond
			}
		}
		for _, o := range werr.WriteIntent.Intents {
			if o.Txn.ID != in.Txn.ID {
				continue
			}
			rr := Request{Method: ResolveIntent, Key: o.Key, IntentTxn: resp.TxnMeta, Status: resp.TxnStatus}
			if _, perr := ds.Send(ctx, &BatchRequest{Requests: []Request{rr}}); perr != nil {
				return perr
			}
		}
		if readOnly && resp.TxnStatus == mvcc.Pending {
			// Still pending now, and pushed above our read timestamp: it
			// cannot have committed before we started, so the retry may
			// skip its intents even inside our uncertainty window.
			ba.IgnoreTxns = append(ba.IgnoreTxns, in.Txn.ID)
		}
	}
	return nil
}
