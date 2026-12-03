package kv

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/mvcc"
	"github.com/Otheneus/distsql/pkg/raft"
	"github.com/Otheneus/distsql/pkg/storage"
)

// Store holds all replicas of one node on one engine.
type Store struct {
	cfg    *Config
	nodeID NodeID
	eng    storage.Engine
	clock  *hlc.Clock
	host   *raft.Host
	node   *Node

	mu          sync.Mutex
	replicas    map[RangeID]*Replica
	destroyedAt map[RangeID]time.Time
	creating    map[RangeID]bool

	// createMu serializes replica destruction with on-demand creation.
	createMu sync.Mutex
	stopc    chan struct{}
	stopped  atomic.Bool
	wg       sync.WaitGroup
	gcBusy   atomic.Bool
}

func newStore(n *Node) *Store {
	return &Store{cfg: &n.cfg, nodeID: n.cfg.NodeID, eng: n.cfg.Engine, clock: n.clock, node: n,
		replicas: map[RangeID]*Replica{}, destroyedAt: map[RangeID]time.Time{}, creating: map[RangeID]bool{}, stopc: n.stopc}
}

// Bootstrap writes the first range (covering the whole key space, with
// the given voters) to an empty engine. Every initial member must be
// bootstrapped with the same voter list before its node starts.
func Bootstrap(eng storage.Engine, voters []NodeID) error {
	if _, err := eng.Get(rangeDescKey(1)); err == nil {
		return errors.New("kv: engine already bootstrapped")
	}
	desc := &RangeDescriptor{RangeID: 1, StartKey: KeyMin, EndKey: KeyMax, Generation: 1}
	for i, id := range voters {
		desc.Replicas = append(desc.Replicas, ReplicaDescriptor{NodeID: id, ReplicaID: ReplicaID(i + 1)})
	}
	desc.NextReplicaID = ReplicaID(len(voters) + 1)
	b := mvcc.NewBatch(eng)
	b.Put(rangeDescKey(1), desc.encode())
	b.Put(rangeStateKey(1), encodeState(0, Lease{}))
	b.Put(rangePeersKey(1), encodePeers(voters))
	if err := mvcc.Put(b, MetaKey(KeyMax), desc.encode(), hlc.Timestamp{WallTime: 1}, nil); err != nil {
		return err
	}
	return b.Commit(eng, true)
}

func (s *Store) hasReplica(id RangeID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replicas[id] != nil
}

func (s *Store) getReplica(id RangeID) *Replica {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replicas[id]
}

// Replicas returns a snapshot of the store's replicas.
func (s *Store) Replicas() []*Replica {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Replica, 0, len(s.replicas))
	for _, r := range s.replicas {
		out = append(out, r)
	}
	return out
}

// startRaft starts the replica's Raft group. Every initialized replica
// keeps its log truncated past the bootstrap entries, so a replica
// added later can only catch up through a snapshot (a split range's
// initial data is not in its log).
func (s *Store) startRaft(r *Replica, peers []NodeID) error {
	n, err := s.host.StartGroup(raft.GroupConfig{GroupID: uint64(r.rangeID), Peers: peers, StateMachine: r})
	if err != nil {
		return err
	}
	r.node.Store(n)
	if r.Desc() != nil {
		_ = n.Compact()
	}
	return nil
}

// start loads every replica found on the engine.
func (s *Store) start() error {
	it := s.eng.NewIter([]byte{rangeLocalPrefix}, []byte{rangeLocalPrefix + 1})
	var descs []*RangeDescriptor
	for it.First(); it.Valid(); it.Next() {
		if k := it.Key(); len(k) == 10 && k[9] == 'd' {
			d, err := decodeDescriptor(it.Value())
			if err != nil {
				it.Close()
				return err
			}
			descs = append(descs, d)
		}
	}
	it.Close()
	for _, d := range descs {
		r := newReplica(s, d.RangeID)
		r.desc = d
		if v, err := s.eng.Get(rangeStateKey(d.RangeID)); err == nil {
			r.applied, r.lease = decodeState(v)
		}
		var peers []NodeID
		if v, err := s.eng.Get(rangePeersKey(d.RangeID)); err == nil {
			peers = decodePeers(v)
		}
		s.mu.Lock()
		s.replicas[d.RangeID] = r
		s.mu.Unlock()
		if err := s.startRaft(r, peers); err != nil {
			return err
		}
	}
	s.wg.Add(2)
	go s.maintLoop()
	go s.adminLoop()
	return nil
}

// createSplitReplica runs inside the left-hand replica's Apply, right
// after the split batch (with the new range's descriptor) hit the engine.
func (s *Store) createSplitReplica(lhs *Replica, d *RangeDescriptor, lease Lease) {
	rhs := newReplica(s, d.RangeID)
	rhs.desc, rhs.lease = d, lease
	rhs.dirty.Store(1)
	holder := lease.Holder == s.nodeID
	lhs.mu.RLock()
	if holder && lhs.cacheSeq == lhs.lease.Seq {
		// Same leaseholder: the reads served on the right half so far
		// are in our timestamp cache; carry them over.
		rhs.tsCache = lhs.tsCache.clone()
		rhs.cacheSeq = lease.Seq
	}
	lhs.mu.RUnlock()
	s.mu.Lock()
	if s.replicas[d.RangeID] != nil || s.stopped.Load() {
		s.mu.Unlock()
		return
	}
	s.replicas[d.RangeID] = rhs
	s.mu.Unlock()
	if err := s.startRaft(rhs, d.Voters()); err != nil {
		return
	}
	if holder {
		rhs.node.Load().Campaign()
	}
}

func (s *Store) compactSoon(r *Replica) {
	go func() {
		if n := r.node.Load(); n != nil && !s.stopped.Load() {
			_ = n.Compact()
		}
	}()
}

// onUnknownGroup handles a Raft message for a range this store has no
// replica of: if the meta index says both this node and the sender are
// members of that range, the leader added us, so an uninitialized
// replica is created to receive its snapshot. The membership check
// keeps a stale replica (e.g. on a node that was down while the range
// moved away) from collecting votes from nodes that no longer hold the
// range.
func (s *Store) onUnknownGroup(group, from uint64) {
	id := RangeID(group)
	s.mu.Lock()
	skip := s.stopped.Load() || s.replicas[id] != nil || s.creating[id] || time.Since(s.destroyedAt[id]) < s.cfg.ScanInterval
	if !skip {
		s.creating[id] = true
	}
	s.mu.Unlock()
	if skip {
		return
	}
	go func() {
		ok := false
		ctx, cancel := context.WithTimeout(s.node.ctx, s.cfg.ProposeTimeout)
		if descs, err := s.node.db.Ranges(ctx); err == nil {
			for i := range descs {
				if descs[i].RangeID == id {
					_, me := descs[i].Replica(s.nodeID)
					_, sender := descs[i].Replica(from)
					ok = me && sender
				}
			}
		}
		cancel()
		s.createMu.Lock()
		defer s.createMu.Unlock()
		s.mu.Lock()
		delete(s.creating, id)
		if !ok || s.stopped.Load() || s.replicas[id] != nil {
			s.destroyedAt[id] = time.Now() // rate-limits the next attempt
			s.mu.Unlock()
			return
		}
		r := newReplica(s, id)
		s.replicas[id] = r
		s.mu.Unlock()
		if err := s.startRaft(r, nil); err != nil {
			s.mu.Lock()
			delete(s.replicas, id)
			s.mu.Unlock()
		}
	}()
}

// destroyReplica stops a replica and wipes its Raft state, range-local
// keys and data.
func (s *Store) destroyReplica(r *Replica) {
	s.createMu.Lock()
	defer s.createMu.Unlock()
	s.mu.Lock()
	if s.replicas[r.rangeID] != r {
		s.mu.Unlock()
		return
	}
	delete(s.replicas, r.rangeID)
	s.destroyedAt[r.rangeID] = time.Now()
	s.mu.Unlock()
	if n := r.node.Load(); n != nil {
		n.Stop() // waits for an in-flight Apply
	}
	r.mu.Lock()
	r.destroyed = true
	desc := r.desc
	r.mu.Unlock()
	var b storage.Batch
	rp := raft.KeyPrefix(uint64(r.rangeID))
	clearSpan(s.eng, &b, rp, prefixEnd(rp))
	lp := rangeLocalKey(r.rangeID, 0)[:9]
	clearSpan(s.eng, &b, lp, prefixEnd(lp))
	if desc != nil {
		overlap := false
		s.mu.Lock()
		for _, o := range s.replicas {
			if od := o.Desc(); od != nil && spansOverlap(od.StartKey, od.EndKey, desc.StartKey, desc.EndKey) {
				overlap = true
			}
		}
		if !overlap {
			for _, sp := range dataSpans(desc.StartKey, desc.EndKey) {
				clearSpan(s.eng, &b, sp[0], sp[1])
			}
		}
		// Applying under mu keeps a concurrent Restore (which also holds
		// mu) from interleaving with the wipe.
		_ = s.eng.Apply(&b, true)
		s.mu.Unlock()
		return
	}
	_ = s.eng.Apply(&b, true)
}

// Send routes a batch to the addressed replica.
func (s *Store) Send(ctx context.Context, ba *BatchRequest) *BatchResponse {
	r := s.getReplica(ba.RangeID)
	if r == nil || r.Desc() == nil {
		return errResp(newError(ErrRangeNotFound, "r%d not found on n%d", ba.RangeID, s.nodeID))
	}
	return r.Send(ctx, ba)
}

// counts returns the number of initialized replicas and held leases.
func (s *Store) counts() (ranges, leases int) {
	for _, r := range s.Replicas() {
		if r.Desc() == nil {
			continue
		}
		ranges++
		if r.holdsLease() {
			leases++
		}
	}
	return
}

func contains(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// maintLoop keeps leases acquired on ranges this node leads, bounds
// Raft logs and garbage-collects replicas that are no longer members.
func (s *Store) maintLoop() {
	defer s.wg.Done()
	tk := time.NewTicker(s.cfg.ScanInterval)
	defer tk.Stop()
	for {
		select {
		case <-s.stopc:
			return
		case <-tk.C:
		}
		for _, r := range s.Replicas() {
			n := r.node.Load()
			if n == nil {
				continue
			}
			st := n.Status()
			init := r.Desc() != nil
			if !init {
				// Failed restore (stale snapshot) or never initialized.
				if st.Err != nil || (st.Leader == raft.None && time.Since(r.created) > s.cfg.ReplicaGCGrace) {
					s.destroyReplica(r)
				}
				continue
			}
			if st.Err != nil {
				continue
			}
			if st.LastIndex-st.FirstIndex+1 > s.cfg.RaftLogMaxEntries {
				_ = n.Compact()
			}
			if st.Role == raft.Leader {
				r.leaderlessSince = time.Time{}
				if _, ok := r.leaseValidAt(&st); !ok {
					go func(r *Replica) {
						ctx, cancel := context.WithTimeout(s.node.ctx, s.cfg.ProposeTimeout)
						defer cancel()
						_, _ = r.ensureLease(ctx)
					}(r)
				}
				continue
			}
			if st.Leader != raft.None {
				r.leaderlessSince = time.Time{}
			} else if r.leaderlessSince.IsZero() {
				r.leaderlessSince = time.Now()
			}
			inConf := contains(st.Voters, s.nodeID) || contains(st.Learners, s.nodeID)
			orphan := !r.leaderlessSince.IsZero() && time.Since(r.leaderlessSince) > s.cfg.ReplicaGCGrace
			hinted := r.gcHint.Load()
			if !hinted {
				r.hintSince = time.Time{}
			} else if r.hintSince.IsZero() {
				r.hintSince = time.Now()
			}
			sure := !inConf || orphan || (hinted && time.Since(r.hintSince) > s.cfg.ReplicaGCGrace)
			if (sure || hinted) && s.gcBusy.CompareAndSwap(false, true) {
				go func(r *Replica, sure bool) {
					defer s.gcBusy.Store(false)
					s.maybeGC(r, sure)
				}(r, sure)
			}
		}
	}
}

// maybeGC destroys the replica if the authoritative (meta) descriptor
// of its range no longer lists this node.
func (s *Store) maybeGC(r *Replica, sure bool) {
	desc := r.Desc()
	if desc == nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.node.ctx, s.cfg.ProposeTimeout)
	defer cancel()
	cur, perr := s.node.ds.lookupMeta(ctx, desc.StartKey, false)
	if perr != nil || cur.RangeID != r.rangeID || cur.Generation < desc.Generation {
		return
	}
	if _, member := cur.Replica(s.nodeID); member {
		r.gcHint.Store(false)
		return
	}
	if sure {
		s.destroyReplica(r)
	}
}

// HoldsLease reports whether this node currently holds the lease of the
// range containing key (tests, debugging).
func (s *Store) HoldsLease(key []byte) bool {
	for _, r := range s.Replicas() {
		if d := r.Desc(); d != nil && d.ContainsKey(key) {
			return r.holdsLease()
		}
	}
	return false
}

// Counts returns the number of initialized replicas and held leases.
func (s *Store) Counts() (ranges, leases int) { return s.counts() }
