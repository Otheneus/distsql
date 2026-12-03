package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/mvcc"
)

// DB is the transactional client of a node: it implements kvapi.DB on
// top of the DistSender. Get one from Node.DB().
type DB struct {
	node  *Node
	ds    *DistSender
	clock *hlc.Clock
	cfg   *Config
	wg    sync.WaitGroup

	// TestingSkipResolve makes finished txns leave their intents (and
	// record) behind, as if the coordinator died right after the
	// commit/abort point.
	TestingSkipResolve atomic.Bool
}

var _ kvapi.DB = (*DB)(nil)

// Begin starts a transaction (kvapi.DB).
func (db *DB) Begin(_ context.Context, iso kvapi.Isolation) (kvapi.Txn, error) {
	return db.NewTxn(iso), nil
}

// NewTxn starts a transaction and returns the concrete type.
func (db *DB) NewTxn(iso kvapi.Isolation) *Txn {
	now := db.clock.Now()
	t := &Txn{db: db}
	t.meta = mvcc.TxnMeta{ID: mvcc.NewTxnID(), Isolation: mvcc.IsolationLevel(iso),
		ReadTimestamp: now, WriteTimestamp: now, Priority: rand.Int31n(1 << 30)}
	t.limit = hlc.Timestamp{WallTime: now.WallTime + int64(db.clock.MaxOffset()), Logical: now.Logical}
	return t
}

// opCtx bounds an operation: by RequestTimeout if the caller set no
// deadline, and by the life of the node.
func (db *DB) opCtx(ctx context.Context) (context.Context, func()) {
	var cancel context.CancelFunc
	if _, ok := ctx.Deadline(); ok {
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = context.WithTimeout(ctx, db.cfg.RequestTimeout)
	}
	stop := context.AfterFunc(db.node.ctx, cancel)
	return ctx, func() { stop(); cancel() }
}

func checkUserKey(k []byte) error {
	if bytes.Compare(k, UserKeyMin) < 0 || bytes.Compare(k, KeyMax) >= 0 {
		return fmt.Errorf("kv: key %q outside the user key space", k)
	}
	return nil
}

func toKVAPI(kvs []KeyValue) []kvapi.KeyValue {
	out := make([]kvapi.KeyValue, len(kvs))
	for i, kv := range kvs {
		out[i] = kvapi.KeyValue{Key: kv.Key, Value: kv.Value}
	}
	return out
}

// ---- non-transactional operations (each is linearizable on its own) ----

func (db *DB) sendNonTxn(ctx context.Context, req Request) (Response, error) {
	ctx, done := db.opCtx(ctx)
	defer done()
	br, perr := db.ds.Send(ctx, &BatchRequest{Requests: []Request{req}})
	if perr != nil {
		if perr.Kind == ErrConditionFailed {
			return Response{}, fmt.Errorf("%w: %s", kvapi.ErrConditionFailed, perr.Msg)
		}
		return Response{}, perr
	}
	return br.Responses[0], nil
}

func (db *DB) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	r, err := db.sendNonTxn(ctx, Request{Method: Get, Key: key})
	return r.Value, r.Exists, err
}

func (db *DB) Put(ctx context.Context, key, value []byte) error {
	_, err := db.sendNonTxn(ctx, Request{Method: Put, Key: key, Value: value})
	return err
}

func (db *DB) Delete(ctx context.Context, key []byte) error {
	_, err := db.sendNonTxn(ctx, Request{Method: Delete, Key: key})
	return err
}

func (db *DB) Scan(ctx context.Context, lo, hi []byte, limit int) ([]kvapi.KeyValue, error) {
	r, err := db.sendNonTxn(ctx, Request{Method: Scan, Key: lo, EndKey: hi, MaxKeys: limit})
	return toKVAPI(r.KVs), err
}

// Run executes fn in a transaction, retrying it on retryable errors.
func (db *DB) Run(ctx context.Context, iso kvapi.Isolation, fn func(*Txn) error) error {
	for {
		t := db.NewTxn(iso)
		err := fn(t)
		if err == nil {
			err = t.Commit(ctx)
		}
		if err == nil {
			return nil
		}
		_ = t.Rollback(ctx)
		if !kvapi.IsRetryable(err) || ctx.Err() != nil {
			return err
		}
		if !sleepCtx(ctx, time.Duration(1+rand.Intn(5))*time.Millisecond) {
			return err
		}
	}
}

// ---- Txn ----

const (
	txnOpen = iota
	txnCommitted
	txnAborted
)

// Txn is the transaction coordinator for one transaction (kvapi.Txn).
//
// Writes leave intents at the txn's write timestamp; the txn record
// (created on the range of the first written key before the first
// intent, and kept alive by heartbeats) is the single source of truth
// for the outcome. Commit flips the record to COMMITTED through Raft:
// that is the commit point; intents are resolved afterwards.
type Txn struct {
	db       *DB
	internal bool // may touch system keys

	mu    sync.Mutex // meta is shared with the heartbeat goroutine
	meta  mvcc.TxnMeta
	limit hlc.Timestamp // uncertainty limit: start + max offset

	status    int
	anchored  bool        // record created (or creation attempted)
	wounded   atomic.Bool // heartbeat found the record ABORTED
	readSpans []mvcc.Span
	intents   []mvcc.Span
	intentSet map[string]bool
	hbCancel  context.CancelFunc
	ignore    []mvcc.TxnID // pushed-and-pending txns (see BatchRequest.IgnoreTxns)

	// buf holds Put/Delete writes not yet sent. They are flushed in one
	// parallel round (one Raft proposal per range) at commit, or earlier
	// when an operation needs them on the server (CPut, DeleteRange, a
	// scan overlapping a buffered key). Reads of buffered keys are served
	// from here.
	buf map[string]bufWrite
}

type bufWrite struct {
	val []byte
	del bool
}

func (t *Txn) bufOverlaps(lo, hi []byte) bool {
	for k := range t.buf {
		if k >= string(lo) && k < string(hi) {
			return true
		}
	}
	return false
}

// flush sends all buffered writes as intents.
func (t *Txn) flush(ctx context.Context) error {
	if len(t.buf) == 0 {
		return nil
	}
	keys := make([]string, 0, len(t.buf))
	for k := range t.buf {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if err := t.anchor(ctx, []byte(keys[0])); err != nil {
		return err
	}
	reqs := make([]Request, 0, len(keys))
	t.mu.Lock()
	t.meta.Sequence++
	if t.intentSet == nil {
		t.intentSet = map[string]bool{}
	}
	for _, k := range keys {
		w := t.buf[k]
		key := []byte(k)
		if id := k + "\x00\x01"; !t.intentSet[id] {
			t.intentSet[id] = true
			t.intents = append(t.intents, mvcc.Span{Key: key})
		}
		if w.del {
			reqs = append(reqs, Request{Method: Delete, Key: key})
		} else {
			reqs = append(reqs, Request{Method: Put, Key: key, Value: w.val})
		}
	}
	t.mu.Unlock()
	if _, err := t.sendReqs(ctx, reqs, true); err != nil {
		return err
	}
	t.buf = nil
	return nil
}

func (t *Txn) buffer(key []byte, w bufWrite) error {
	if t.status != txnOpen {
		return kvapi.ErrTxnAborted
	}
	if t.wounded.Load() {
		t.abort()
		return kvapi.ErrTxnAborted
	}
	if t.buf == nil {
		t.buf = map[string]bufWrite{}
	}
	t.buf[string(key)] = w
	return nil
}

var _ kvapi.Txn = (*Txn)(nil)

func (t *Txn) ID() string { return t.meta.ID.String() }

func (t *Txn) snapshotMeta() mvcc.TxnMeta {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.meta.Clone()
}

func (t *Txn) forwardWrite(ts hlc.Timestamp) {
	t.mu.Lock()
	t.meta.WriteTimestamp = t.meta.WriteTimestamp.Forward(ts)
	t.mu.Unlock()
}

// send runs one request, transparently handling the conflicts that can
// be fixed by moving the txn's timestamps forward.
func (t *Txn) send(ctx context.Context, req Request) (Response, error) {
	return t.sendReqs(ctx, []Request{req}, false)
}

// sendReqs sends one request, or (points=true) a set of point writes
// spread over ranges in one parallel round.
func (t *Txn) sendReqs(ctx context.Context, reqs []Request, points bool) (Response, error) {
	if t.status != txnOpen {
		return Response{}, kvapi.ErrTxnAborted
	}
	ctx, done := t.db.opCtx(ctx)
	defer done()
	for {
		if t.wounded.Load() {
			t.abort()
			return Response{}, kvapi.ErrTxnAborted
		}
		meta := t.snapshotMeta()
		ba := &BatchRequest{Txn: &meta, UncertaintyLimit: t.limit, Requests: reqs, aborted: t.wounded.Load, IgnoreTxns: t.ignore}
		var br *BatchResponse
		var perr *Error
		if points {
			br, perr = t.db.ds.SendPoints(ctx, ba)
		} else {
			br, perr = t.db.ds.Send(ctx, ba)
			t.ignore = ba.IgnoreTxns
		}
		if perr == nil {
			if br.Txn != nil {
				t.forwardWrite(br.Txn.WriteTimestamp)
			}
			if points {
				return Response{}, nil
			}
			return br.Responses[0], nil
		}
		var target hlc.Timestamp
		switch perr.Kind {
		case ErrWriteTooOld:
			// A newer committed version of a key we are writing. Fine if
			// nothing we read changed up to it (first committer wins
			// otherwise).
			target = perr.WriteTooOld.ActualTimestamp
		case ErrUncertainty:
			// A value that may have been written before we started:
			// we must read above it.
			target = perr.Uncertainty.ValueTimestamp
		case ErrTxnAborted:
			t.abort()
			return Response{}, kvapi.ErrTxnAborted
		case ErrConditionFailed:
			return Response{}, fmt.Errorf("%w: %s", kvapi.ErrConditionFailed, perr.Msg)
		default:
			return Response{}, perr
		}
		if !t.refreshTo(ctx, target) {
			t.abort()
			return Response{}, fmt.Errorf("%w: %v", kvapi.ErrTxnRetry, perr)
		}
	}
}

// refreshTo moves the read timestamp up to ts if nothing the txn has
// read was changed in between.
func (t *Txn) refreshTo(ctx context.Context, ts hlc.Timestamp) bool {
	meta := t.snapshotMeta()
	from := meta.ReadTimestamp
	if from.Less(ts) {
		for _, sp := range t.readSpans {
			m := meta.Clone()
			req := Request{Method: Refresh, Key: sp.Key, EndKey: sp.EndKey, RefreshFrom: from, RefreshTo: ts}
			if _, perr := t.db.ds.Send(ctx, &BatchRequest{Txn: &m, Requests: []Request{req}}); perr != nil {
				return false
			}
		}
	}
	t.mu.Lock()
	t.meta.ReadTimestamp = t.meta.ReadTimestamp.Forward(ts)
	t.meta.WriteTimestamp = t.meta.WriteTimestamp.Forward(ts)
	t.mu.Unlock()
	return true
}

func (t *Txn) checkKeys(keys ...[]byte) error {
	if t.internal {
		return nil
	}
	for _, k := range keys {
		if err := checkUserKey(k); err != nil {
			return err
		}
	}
	return nil
}

func (t *Txn) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := t.checkKeys(key); err != nil {
		return nil, false, err
	}
	if w, ok := t.buf[string(key)]; ok {
		if t.status != txnOpen {
			return nil, false, kvapi.ErrTxnAborted
		}
		if w.del {
			return nil, false, nil
		}
		return append([]byte{}, w.val...), true, nil
	}
	r, err := t.send(ctx, Request{Method: Get, Key: key})
	if err != nil {
		return nil, false, err
	}
	t.readSpans = append(t.readSpans, mvcc.Span{Key: append([]byte(nil), key...)})
	if r.Exists && r.Value == nil {
		r.Value = []byte{}
	}
	return r.Value, r.Exists, nil
}

func (t *Txn) scan(ctx context.Context, lo, hi []byte, limit int, reverse bool) ([]kvapi.KeyValue, error) {
	if lo == nil {
		lo = UserKeyMin
	}
	if hi == nil {
		hi = KeyMax
	}
	if bytes.Compare(lo, hi) >= 0 {
		return nil, nil
	}
	if !t.internal {
		if err := checkUserKey(lo); err != nil {
			return nil, err
		}
		if bytes.Compare(hi, KeyMax) > 0 {
			hi = KeyMax
		}
	}
	m := Scan
	if reverse {
		m = ReverseScan
	}
	if limit < 0 {
		limit = 0
	}
	if t.bufOverlaps(lo, hi) {
		if err := t.flush(ctx); err != nil {
			return nil, err
		}
	}
	r, err := t.send(ctx, Request{Method: m, Key: lo, EndKey: hi, MaxKeys: limit})
	if err != nil {
		return nil, err
	}
	sp := mvcc.Span{Key: append([]byte(nil), lo...), EndKey: append([]byte(nil), hi...)}
	if limit > 0 && len(r.KVs) >= limit {
		// Only the part actually scanned was read.
		last := r.KVs[len(r.KVs)-1].Key
		if reverse {
			sp.Key = last
		} else {
			sp.EndKey = keyNext(last)
		}
	}
	t.readSpans = append(t.readSpans, sp)
	return toKVAPI(r.KVs), nil
}

func (t *Txn) Scan(ctx context.Context, lo, hi []byte, limit int) ([]kvapi.KeyValue, error) {
	return t.scan(ctx, lo, hi, limit, false)
}

func (t *Txn) ReverseScan(ctx context.Context, lo, hi []byte, limit int) ([]kvapi.KeyValue, error) {
	return t.scan(ctx, lo, hi, limit, true)
}

// anchor creates the txn record on the range holding key and starts
// heartbeating it. It runs before the first intent is written, so an
// intent without a record always belongs to a finished attempt.
func (t *Txn) anchor(ctx context.Context, key []byte) error {
	if t.anchored {
		return nil
	}
	if t.status != txnOpen {
		return kvapi.ErrTxnAborted
	}
	t.mu.Lock()
	t.meta.Key = append([]byte{}, key...)
	t.mu.Unlock()
	t.anchored = true
	if _, err := t.send(ctx, Request{Method: HeartbeatTxn, Key: key, Create: true}); err != nil {
		return err
	}
	hctx, cancel := context.WithCancel(t.db.node.ctx)
	t.hbCancel = cancel
	t.db.wg.Add(1)
	go t.heartbeatLoop(hctx)
	return nil
}

func (t *Txn) heartbeatLoop(ctx context.Context) {
	defer t.db.wg.Done()
	iv := t.db.cfg.TxnHeartbeatInterval
	tk := time.NewTicker(iv)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
		}
		meta := t.snapshotMeta()
		hctx, cancel := context.WithTimeout(ctx, 2*iv)
		br, perr := t.db.ds.Send(hctx, &BatchRequest{Txn: &meta, Requests: []Request{{Method: HeartbeatTxn, Key: meta.Key}}})
		cancel()
		if perr != nil {
			if perr.Kind == ErrTxnAborted {
				t.wounded.Store(true)
				return
			}
			continue
		}
		r := br.Responses[0]
		if r.TxnStatus != mvcc.Pending {
			return
		}
		// Learn about pushes early.
		t.forwardWrite(r.TxnMeta.WriteTimestamp)
	}
}

func (t *Txn) write(ctx context.Context, req Request) (Response, error) {
	if err := t.anchor(ctx, req.Key); err != nil {
		return Response{}, err
	}
	sp := mvcc.Span{Key: append([]byte(nil), req.Key...), EndKey: append([]byte(nil), req.EndKey...)}
	id := string(sp.Key) + "\x00\x01" + string(sp.EndKey)
	t.mu.Lock()
	t.meta.Sequence++
	if !t.intentSet[id] {
		if t.intentSet == nil {
			t.intentSet = map[string]bool{}
		}
		t.intentSet[id] = true
		t.intents = append(t.intents, sp)
	}
	t.mu.Unlock()
	return t.send(ctx, req)
}

func (t *Txn) Put(ctx context.Context, key, value []byte) error {
	if err := t.checkKeys(key); err != nil {
		return err
	}
	if !t.internal {
		return t.buffer(key, bufWrite{val: append([]byte{}, value...)})
	}
	_, err := t.write(ctx, Request{Method: Put, Key: key, Value: value})
	return err
}

func (t *Txn) CPut(ctx context.Context, key, value, expValue []byte) error {
	if err := t.checkKeys(key); err != nil {
		return err
	}
	if !t.internal {
		// Read (recorded in the read spans) + buffered write. A concurrent
		// writer that commits in between makes this txn's commit hit
		// WriteTooOld, and the refresh over the read span then fails, so
		// the check stays valid at the commit timestamp.
		cur, found, err := t.Get(ctx, key)
		if err != nil {
			return err
		}
		if expValue == nil && found || expValue != nil && (!found || !bytes.Equal(cur, expValue)) {
			return fmt.Errorf("%w: %q", kvapi.ErrConditionFailed, key)
		}
		return t.buffer(key, bufWrite{val: append([]byte{}, value...)})
	}
	if err := t.flush(ctx); err != nil {
		return err
	}
	_, err := t.write(ctx, Request{Method: CPut, Key: key, Value: value, ExpValue: expValue, ExpExists: expValue != nil})
	return err
}

func (t *Txn) Delete(ctx context.Context, key []byte) error {
	if err := t.checkKeys(key); err != nil {
		return err
	}
	if !t.internal {
		return t.buffer(key, bufWrite{del: true})
	}
	_, err := t.write(ctx, Request{Method: Delete, Key: key})
	return err
}

func (t *Txn) DeleteRange(ctx context.Context, lo, hi []byte) error {
	if lo == nil {
		lo = UserKeyMin
	}
	if hi == nil {
		hi = KeyMax
	}
	if bytes.Compare(lo, hi) >= 0 {
		return nil
	}
	if err := t.checkKeys(lo); err != nil {
		return err
	}
	if err := t.flush(ctx); err != nil {
		return err
	}
	if _, err := t.write(ctx, Request{Method: DeleteRange, Key: lo, EndKey: hi}); err != nil {
		return err
	}
	t.readSpans = append(t.readSpans, mvcc.Span{Key: append([]byte(nil), lo...), EndKey: append([]byte(nil), hi...)})
	return nil
}

func (t *Txn) stopHeartbeat() {
	if t.hbCancel != nil {
		t.hbCancel()
		t.hbCancel = nil
	}
}

// Commit commits the transaction (two-phase: all intents are already
// replicated; flipping the record to COMMITTED is the commit point).
func (t *Txn) Commit(ctx context.Context) error {
	return t.commit(ctx, nil, nil)
}

func (t *Txn) commit(ctx context.Context, split *SplitTrigger, change *ChangeReplicasTrigger) error {
	if t.status != txnOpen {
		return kvapi.ErrTxnAborted
	}
	if err := t.flush(ctx); err != nil {
		if t.status == txnOpen && !kvapi.IsRetryable(err) {
			t.abort()
		}
		return err
	}
	if !t.anchored {
		t.status = txnCommitted // read-only: one consistent snapshot, nothing to do
		return nil
	}
	ctx, done := t.db.opCtx(ctx)
	defer done()
	for {
		if t.wounded.Load() {
			t.abort()
			return kvapi.ErrTxnAborted
		}
		meta := t.snapshotMeta()
		if meta.Isolation == mvcc.Serializable && meta.ReadTimestamp.Less(meta.WriteTimestamp) {
			// Serializable: the txn must be able to pretend it ran
			// entirely at its commit timestamp.
			if !t.refreshTo(ctx, meta.WriteTimestamp) {
				t.abort()
				return fmt.Errorf("%w: read refresh failed at commit", kvapi.ErrTxnRetry)
			}
			continue
		}
		req := Request{Method: EndTxn, Key: meta.Key, Commit: true, IntentSpans: t.intents, Split: split, Change: change}
		br, perr := t.db.ds.Send(ctx, &BatchRequest{Txn: &meta, Requests: []Request{req}})
		if perr == nil {
			t.mu.Lock()
			t.meta.WriteTimestamp = br.Responses[0].TxnMeta.WriteTimestamp
			t.mu.Unlock()
			break
		}
		switch perr.Kind {
		case ErrCommitRetry:
			t.forwardWrite(perr.Timestamp)
		case ErrTxnAborted:
			t.abort()
			return kvapi.ErrTxnAborted
		case ErrTriggerFailed, ErrGeneric:
			t.abort()
			return perr
		default:
			// Outcome unknown (timeout, lost quorum). Stop heartbeating;
			// whoever meets our intents will find out from the record.
			t.stopHeartbeat()
			t.status = txnAborted
			return fmt.Errorf("kv: commit outcome unknown: %w", perr)
		}
	}
	t.stopHeartbeat()
	t.status = txnCommitted
	t.cleanup(mvcc.Committed)
	return nil
}

// Rollback aborts the transaction. It is a no-op on a finished txn.
func (t *Txn) Rollback(context.Context) error {
	if t.status == txnOpen {
		t.abort()
	}
	return nil
}

func (t *Txn) abort() {
	t.buf = nil
	t.stopHeartbeat()
	if t.status != txnOpen {
		return
	}
	t.status = txnAborted
	if t.anchored {
		t.cleanup(mvcc.Aborted)
	}
}

// cleanup finalizes the record if aborting, resolves the txn's intents
// and finally removes the record.
func (t *Txn) cleanup(status mvcc.TxnStatus) {
	db := t.db
	if db.TestingSkipResolve.Load() || db.node.stopping() {
		return
	}
	meta := t.snapshotMeta()
	spans := append([]mvcc.Span(nil), t.intents...)
	run := func() {
		ctx, cancel := context.WithTimeout(db.node.ctx, db.cfg.ProposeTimeout)
		defer cancel()
		if status == mvcc.Aborted {
			m := meta.Clone()
			if _, perr := db.ds.Send(ctx, &BatchRequest{Txn: &m, Requests: []Request{{Method: EndTxn, Key: meta.Key}}}); perr != nil {
				return
			}
		}
		// Point intents: one parallel round, one proposal per range.
		var points []Request
		for _, sp := range spans {
			req := Request{Method: ResolveIntent, Key: sp.Key, EndKey: sp.EndKey, IntentTxn: meta, Status: status}
			if len(sp.EndKey) == 0 {
				points = append(points, req)
				continue
			}
			if _, perr := db.ds.Send(ctx, &BatchRequest{Requests: []Request{req}}); perr != nil {
				return // the record stays; readers resolve what they meet
			}
		}
		if len(points) > 0 {
			if _, perr := db.ds.SendPoints(ctx, &BatchRequest{Requests: points}); perr != nil {
				return
			}
		}
		m := meta.Clone()
		_, _ = db.ds.Send(ctx, &BatchRequest{Txn: &m, Requests: []Request{{Method: TxnGC, Key: meta.Key}}})
	}
	if db.cfg.SyncIntentResolution {
		run()
		return
	}
	db.wg.Add(1)
	go func() {
		defer db.wg.Done()
		run()
	}()
}

// TestingAbandon simulates a coordinator crash: heartbeats stop and
// nothing is cleaned up. The txn must not be used afterwards.
func (t *Txn) TestingAbandon() {
	t.stopHeartbeat()
	t.status = txnAborted
}

// IsAmbiguous reports whether err means a write may or may not have
// taken effect.
func IsAmbiguous(err error) bool {
	var ke *Error
	return errors.As(err, &ke) && ke.Kind == ErrAmbiguous
}
