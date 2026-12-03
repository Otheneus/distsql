package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/mvcc"
	"github.com/Otheneus/distsql/pkg/raft"
)

// adminTxn runs a descriptor-changing transaction: its record is
// anchored on the affected range (at its start key), fn writes the meta
// index entries, and the trigger travels with the commit so the range's
// own descriptor changes atomically with the commit point.
func (db *DB) adminTxn(ctx context.Context, anchor []byte, fn func(*Txn) error, split *SplitTrigger, change *ChangeReplicasTrigger) error {
	t := db.NewTxn(kvapi.Snapshot)
	t.internal = true
	t.meta.Priority = math.MaxInt32
	err := t.anchor(ctx, anchor)
	if err == nil {
		err = fn(t)
	}
	if err == nil {
		err = t.commit(ctx, split, change)
	}
	if err != nil {
		_ = t.Rollback(ctx)
	}
	return err
}

func (db *DB) allocRangeID(ctx context.Context) (RangeID, error) {
	for {
		t := db.NewTxn(kvapi.Snapshot)
		t.internal = true
		next := uint64(2)
		v, ok, err := t.Get(ctx, sysRangeIDKey)
		if err == nil {
			if ok && len(v) == 8 {
				next = binary.BigEndian.Uint64(v)
			}
			if err = t.Put(ctx, sysRangeIDKey, binary.BigEndian.AppendUint64(nil, next+1)); err == nil {
				err = t.Commit(ctx)
			}
		}
		if err == nil {
			return RangeID(next), nil
		}
		_ = t.Rollback(ctx)
		if !kvapi.IsRetryable(err) || !sleepCtx(ctx, 2*time.Millisecond) {
			return 0, err
		}
	}
}

func isTriggerFailed(err error) bool {
	var ke *Error
	return errors.As(err, &ke) && ke.Kind == ErrTriggerFailed
}

// AdminSplit splits the range containing key at key (a no-op if a range
// already starts there). The new right-hand range gets replicas on the
// same nodes.
func (db *DB) AdminSplit(ctx context.Context, key []byte) error {
	if err := checkUserKey(key); err != nil {
		return err
	}
	ctx, done := db.opCtx(ctx)
	defer done()
	var err error
	for attempt := 0; attempt < 10; attempt++ {
		desc, perr := db.ds.lookupMeta(ctx, key, false)
		if perr != nil {
			return perr
		}
		if bytes.Equal(desc.StartKey, key) {
			return nil
		}
		var id RangeID
		if id, err = db.allocRangeID(ctx); err != nil {
			return err
		}
		lhs, rhs := desc.Clone(), desc.Clone()
		lhs.EndKey = append([]byte{}, key...)
		lhs.Generation++
		rhs.RangeID, rhs.StartKey = id, append([]byte{}, key...)
		rhs.Generation++
		err = db.adminTxn(ctx, desc.StartKey, func(t *Txn) error {
			if err := t.Put(ctx, MetaKey(lhs.EndKey), lhs.encode()); err != nil {
				return err
			}
			return t.Put(ctx, MetaKey(rhs.EndKey), rhs.encode())
		}, &SplitTrigger{ExpGeneration: desc.Generation, LHS: *lhs, RHS: *rhs}, nil)
		if err == nil {
			db.ds.insert(lhs)
			db.ds.insert(rhs)
			return nil
		}
		if !isTriggerFailed(err) && !kvapi.IsRetryable(err) {
			return err
		}
		if !sleepCtx(ctx, 5*time.Millisecond) {
			break
		}
	}
	return fmt.Errorf("kv: split at %q failed: %w", key, err)
}

// changeReplicas replaces desc by next (meta index + range descriptor).
// Raft membership follows the descriptor (see Store.processReplica).
func (db *DB) changeReplicas(ctx context.Context, desc, next *RangeDescriptor) error {
	next.Generation = desc.Generation + 1
	err := db.adminTxn(ctx, desc.StartKey, func(t *Txn) error {
		return t.Put(ctx, MetaKey(desc.EndKey), next.encode())
	}, nil, &ChangeReplicasTrigger{ExpGeneration: desc.Generation, Desc: *next})
	if err == nil {
		db.ds.insert(next)
	}
	return err
}

// ---- split queue ----

// rangeSize returns the MVCC size of the range and the user key that
// splits it roughly in half (nil if there is no valid split point).
func (s *Store) rangeSize(desc *RangeDescriptor) (int64, []byte) {
	lo, hi := mvcc.EncodeSpan(desc.StartKey, desc.EndKey)
	it := s.eng.NewIter(lo, hi)
	defer it.Close()
	type mark struct {
		key []byte
		at  int64
	}
	var marks []mark
	var total int64
	var last []byte
	for it.First(); it.Valid(); it.Next() {
		k, _, _, err := mvcc.DecodeKey(it.Key())
		if err != nil {
			continue
		}
		if last == nil || !bytes.Equal(k, last) {
			marks = append(marks, mark{k, total})
			last = k
		}
		total += int64(len(it.Key()) + len(it.Value()))
	}
	for _, m := range marks[min(1, len(marks)):] {
		if m.at >= total/2 && bytes.Compare(m.key, UserKeyMin) >= 0 && bytes.Compare(m.key, desc.StartKey) > 0 {
			return total, m.key
		}
	}
	return total, nil
}

func (s *Store) maybeSplit(ctx context.Context, r *Replica) {
	if r.dirty.Swap(0) == 0 {
		return
	}
	desc := r.Desc()
	size, mid := s.rangeSize(desc)
	if size <= s.cfg.RangeMaxBytes || mid == nil {
		return
	}
	if err := s.node.db.AdminSplit(ctx, mid); err != nil {
		r.dirty.Add(1) // try again next round
	}
}

// ---- replicate queue / allocator ----

func (s *Store) adminLoop() {
	defer s.wg.Done()
	tk := time.NewTicker(s.cfg.AdminInterval)
	defer tk.Stop()
	for {
		select {
		case <-s.stopc:
			return
		case <-tk.C:
		}
		budget := 1 // rebalancing moves per pass (repairs are not limited)
		for _, r := range s.Replicas() {
			if s.stopped.Load() {
				return
			}
			if r.Desc() == nil || !r.holdsLease() {
				continue
			}
			ctx, cancel := context.WithTimeout(s.node.ctx, s.cfg.ProposeTimeout)
			if !s.cfg.DisableSplits {
				s.maybeSplit(ctx, r)
			}
			s.processReplica(ctx, r, &budget)
			cancel()
		}
	}
}

// processReplica performs at most one replication step for a range this
// node holds the lease of. The range descriptor is the source of truth
// (changed transactionally); Raft membership is reconciled to it:
//
//	add:    descriptor += LEARNER -> Raft AddLearner (snapshot catch-up)
//	        -> descriptor LEARNER=>VOTER -> Raft AddVoter
//	remove: descriptor -= replica -> Raft RemoveNode -> replica GC there
func (s *Store) processReplica(ctx context.Context, r *Replica, budget *int) {
	n := r.node.Load()
	st := n.Status()
	desc := r.Desc()
	if st.Role != raft.Leader || desc == nil {
		return
	}
	self := s.nodeID
	// 1. Reconcile Raft membership with the descriptor.
	for _, rep := range desc.Replicas {
		isV, isL := contains(st.Voters, rep.NodeID), contains(st.Learners, rep.NodeID)
		switch {
		case rep.Type == Learner && !isV && !isL:
			_ = n.Compact() // fresh snapshot for the newcomer
			_ = n.AddLearner(ctx, rep.NodeID)
			return
		case rep.Type == Voter && !isV:
			if !isL {
				_ = n.Compact()
			}
			_ = n.AddVoter(ctx, rep.NodeID)
			return
		}
	}
	for _, id := range append(append([]uint64(nil), st.Voters...), st.Learners...) {
		if _, ok := desc.Replica(id); ok {
			continue
		}
		if id != self {
			_ = n.RemoveNode(ctx, id)
		} else if vs := desc.Voters(); len(vs) > 0 {
			_ = n.TransferLeadership(ctx, vs[0])
		}
		return
	}

	sts := s.node.storeStatuses()
	db := s.node.db
	without := func(id NodeID) *RangeDescriptor {
		nd := desc.Clone()
		nd.Replicas = nd.Replicas[:0]
		for _, rep := range desc.Replicas {
			if rep.NodeID != id {
				nd.Replicas = append(nd.Replicas, rep)
			}
		}
		return nd
	}
	// 2. Learners: promote when caught up, drop when their node died.
	for i, rep := range desc.Replicas {
		if rep.Type != Learner {
			continue
		}
		if sts[rep.NodeID].dead {
			_ = db.changeReplicas(ctx, desc, without(rep.NodeID))
		} else if m := st.Match[rep.NodeID]; m > 0 && m+64 >= st.Commit {
			nd := desc.Clone()
			nd.Replicas[i].Type = Voter
			_ = db.changeReplicas(ctx, desc, nd)
		}
		return
	}
	// 3. Repair: replace dead replicas, fix the replica count.
	var dead []NodeID
	liveVoters := 0
	for _, rep := range desc.Replicas {
		if sts[rep.NodeID].dead {
			dead = append(dead, rep.NodeID)
		} else {
			liveVoters++
		}
	}
	var cands []storeStatus // live stores without a replica, emptiest first
	for id, ss := range sts {
		if _, ok := desc.Replica(id); !ok && ss.live {
			cands = append(cands, ss)
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].ranges != cands[j].ranges {
			return cands[i].ranges < cands[j].ranges
		}
		return cands[i].id < cands[j].id
	})
	addLearner := func(id NodeID) {
		nd := desc.Clone()
		if nd.NextReplicaID == 0 {
			nd.NextReplicaID = ReplicaID(len(nd.Replicas) + 1)
		}
		nd.Replicas = append(nd.Replicas, ReplicaDescriptor{NodeID: id, ReplicaID: nd.NextReplicaID, Type: Learner})
		nd.NextReplicaID++
		_ = db.changeReplicas(ctx, desc, nd)
	}
	rf := s.cfg.ReplicationFactor
	count := len(desc.Replicas)
	if (count < rf || (len(dead) > 0 && count <= rf)) && len(cands) > 0 {
		addLearner(cands[0].id)
		return
	}
	if count > rf {
		victim := NodeID(0)
		if len(dead) > 0 {
			victim = dead[0]
		} else {
			for _, rep := range desc.Replicas {
				if victim == 0 || sts[rep.NodeID].ranges > sts[victim].ranges ||
					(sts[rep.NodeID].ranges == sts[victim].ranges && victim == self) {
					victim = rep.NodeID
				}
			}
			liveVoters--
		}
		if victim == self {
			// Hand the lease to the least loaded member; it removes us.
			s.transferLease(ctx, n, desc, sts, true)
			return
		}
		if liveVoters >= (count-1)/2+1 {
			_ = db.changeReplicas(ctx, desc, without(victim))
		}
		return
	}
	// 4. Rebalance: move a replica to a much emptier store, spread leases.
	if s.cfg.DisableRebalance || *budget <= 0 || len(dead) > 0 {
		return
	}
	most := 0
	for _, rep := range desc.Replicas {
		most = max(most, sts[rep.NodeID].ranges)
	}
	if len(cands) > 0 && most-cands[0].ranges >= 2 {
		*budget--
		addLearner(cands[0].id)
		return
	}
	if s.transferLease(ctx, n, desc, sts, false) {
		*budget--
	}
}

// transferLease moves Raft leadership (and with it the lease, which the
// new leader acquires) to the voter holding the fewest leases. Unless
// forced, only if that evens out lease counts.
func (s *Store) transferLease(ctx context.Context, n *raft.Node, desc *RangeDescriptor, sts map[NodeID]storeStatus, force bool) bool {
	target, best := NodeID(0), math.MaxInt
	for _, id := range desc.Voters() {
		if ss := sts[id]; id != s.nodeID && ss.live && ss.leases < best {
			target, best = id, ss.leases
		}
	}
	if target == 0 || (!force && sts[s.nodeID].leases-best < 2) {
		return false
	}
	return n.TransferLeadership(ctx, target) == nil
}

// Ranges returns all range descriptors from the meta index, in key order.
func (db *DB) Ranges(ctx context.Context) ([]RangeDescriptor, error) {
	r, err := db.sendNonTxn(ctx, Request{Method: Scan, Key: metaPrefix, EndKey: metaMax})
	if err != nil {
		return nil, err
	}
	out := make([]RangeDescriptor, 0, len(r.KVs))
	for _, kv := range r.KVs {
		d, err := decodeDescriptor(kv.Value)
		if err != nil {
			return nil, err
		}
		out = append(out, *d)
	}
	return out, nil
}
