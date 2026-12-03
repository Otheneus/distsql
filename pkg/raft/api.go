package raft

import (
	"context"
	"fmt"
	"time"
)

// GroupConfig configures one replica of a group.
type GroupConfig struct {
	GroupID uint64
	// Peers is the initial voter set (including this node). It is only
	// used when the engine holds no state for the group; all initial
	// members must pass the same set. Leave nil for a node that will be
	// added to an existing group via AddLearner/AddVoter.
	Peers        []uint64
	StateMachine StateMachine
	// SnapshotThreshold: take a snapshot and compact the log every this
	// many applied entries. 0 disables automatic compaction.
	SnapshotThreshold uint64
	// SnapshotTrailing: entries kept behind a snapshot so slightly slow
	// followers can catch up from the log. Default SnapshotThreshold/2.
	SnapshotTrailing uint64
	// MaxBatchEntries / MaxBatchBytes bound one append message
	// (defaults 256 entries, 1 MiB). Up to 4*MaxBatchEntries entries
	// are pipelined to a follower before the leader waits for acks.
	MaxBatchEntries int
	MaxBatchBytes   int
}

// ID returns the local node ID.
func (n *Node) ID() uint64 { return n.id }

// GroupID returns the group this node is a replica of.
func (n *Node) GroupID() uint64 { return n.group }

func (n *Node) propose(ctx context.Context, e Entry) (any, error) {
	p := &proposal{entry: e, ch: make(chan propResult, 1)}
	n.propMu.Lock()
	n.propQ = append(n.propQ, p)
	n.propMu.Unlock()

	// Whoever gets the lock first flushes everything queued so far, so
	// concurrent proposers share one fsync.
	n.mu.Lock()
	n.flushProposals()
	n.applyCommitted()
	n.publish()
	n.mu.Unlock()

	select {
	case r := <-p.ch:
		return r.val, r.err
	default:
	}
	select {
	case r := <-p.ch:
		return r.val, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stopc:
		return nil, n.stopErr()
	}
}

func (n *Node) stopErr() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.err != nil {
		return fmt.Errorf("%w: %v", ErrStopped, n.err)
	}
	return ErrStopped
}

// Propose replicates cmd and blocks until it is applied to the local
// state machine, returning StateMachine.Apply's result. It must be
// called on the leader: otherwise it fails with *ErrNotLeader carrying a
// hint. See the package doc for which errors are ambiguous.
func (n *Node) Propose(ctx context.Context, cmd []byte) (any, error) {
	return n.propose(ctx, Entry{Type: EntryNormal, Data: append([]byte(nil), cmd...)})
}

// ReadIndex is a linearizable read barrier: when it returns nil, the
// local state machine reflects every write that completed before
// ReadIndex was called, so it can be read directly. Leader only. It
// costs one heartbeat round to a quorum and no log write.
func (n *Node) ReadIndex(ctx context.Context) error {
	if n.leaseRead() {
		return nil
	}
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return n.stopErr()
	}
	if n.role != Leader {
		hint := n.lead
		n.mu.Unlock()
		return &ErrNotLeader{LeaderHint: hint}
	}
	// A new leader does not know the true commit index until its no-op
	// commits, so the read must wait at least for that.
	r := &readReq{seq: n.readSeq + 1, index: max(n.commit, n.termStartIndex), ch: make(chan error, 1)}
	n.pendingReads = append(n.pendingReads, r)
	if n.quorum() == 1 {
		n.readSeq++
		n.advanceReads()
	} else {
		n.bcastHeartbeat()
	}
	n.mu.Unlock()
	select {
	case err := <-r.ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopc:
		return n.stopErr()
	}
}

func (n *Node) sleepTick(ctx context.Context) error {
	t := time.NewTimer(n.host.cfg.TickInterval)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopc:
		return n.stopErr()
	}
}

func (n *Node) proposeConf(ctx context.Context, cc ConfChange) error {
	for {
		_, err := n.propose(ctx, Entry{Type: EntryConfChange, Data: cc.encode()})
		if err != ErrConfChangeInProgress {
			return err
		}
		// Another change (or the new leader's no-op) is still in
		// flight; retry shortly.
		if err := n.sleepTick(ctx); err != nil {
			return err
		}
	}
}

// AddLearner adds id as a non-voting member: it receives the log (or a
// snapshot) but does not count toward quorum. Leader only. Start the
// group on node id with nil Peers.
func (n *Node) AddLearner(ctx context.Context, id uint64) error {
	return n.proposeConf(ctx, ConfChange{Op: ConfAddLearner, NodeID: id})
}

// AddVoter makes id a voting member. If id is not yet a member it is
// first added as a learner; AddVoter then waits until the learner has
// caught up with the leader's log before promoting it, so the group
// never depends on an empty replica for quorum. Leader only.
func (n *Node) AddVoter(ctx context.Context, id uint64) error {
	n.mu.Lock()
	isVoter, isLearner := n.conf.IsVoter(id), n.conf.IsLearner(id)
	n.mu.Unlock()
	if !isVoter && !isLearner {
		if err := n.AddLearner(ctx, id); err != nil {
			return err
		}
	}
	for !isVoter {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return n.stopErr()
		}
		if n.role != Leader {
			hint := n.lead
			n.mu.Unlock()
			return &ErrNotLeader{LeaderHint: hint}
		}
		pr := n.prs[id]
		caught := pr != nil && pr.state == stateReplicate &&
			pr.match >= n.truncIndex && pr.match+uint64(n.cfg.MaxBatchEntries) >= n.lastIndex()
		n.mu.Unlock()
		if caught {
			break
		}
		if err := n.sleepTick(ctx); err != nil {
			return err
		}
	}
	// For an existing voter this is a no-op entry, but it still gives
	// the caller leader/commit semantics.
	return n.proposeConf(ctx, ConfChange{Op: ConfAddVoter, NodeID: id})
}

// RemoveNode removes a voter or learner. Leader only. The leader may
// remove itself: it steps down once the change is applied.
func (n *Node) RemoveNode(ctx context.Context, id uint64) error {
	return n.proposeConf(ctx, ConfChange{Op: ConfRemoveNode, NodeID: id})
}

// TransferLeadership asks the leader to hand leadership to voter
// `target` and blocks until target is leader, the transfer is aborted
// (ErrTransferFailed, after about one election timeout) or ctx ends.
// New proposals are rejected with *ErrNotLeader while it is in progress.
func (n *Node) TransferLeadership(ctx context.Context, target uint64) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return n.stopErr()
	}
	if n.role != Leader {
		hint := n.lead
		n.mu.Unlock()
		return &ErrNotLeader{LeaderHint: hint}
	}
	if target == n.id {
		n.mu.Unlock()
		return nil
	}
	pr := n.prs[target]
	if !n.conf.IsVoter(target) || pr == nil {
		n.mu.Unlock()
		return fmt.Errorf("%w: node %d is not a voter", ErrTransferFailed, target)
	}
	n.transferee = target
	n.leaseUntil.Store(0) // the target may campaign at once: no lease reads
	n.transferElapsed = 0
	if pr.match == n.lastIndex() {
		n.send(Message{Type: MsgTimeoutNow, To: target})
	} else {
		n.sendAppend(target, true)
	}
	n.mu.Unlock()

	for {
		n.mu.Lock()
		role, lead, transferee := n.role, n.lead, n.transferee
		n.mu.Unlock()
		switch {
		case lead == target:
			return nil
		case role == Leader && transferee != target:
			return ErrTransferFailed
		case role != Leader && lead != None:
			return fmt.Errorf("%w: node %d became leader instead", ErrTransferFailed, lead)
		}
		if err := n.sleepTick(ctx); err != nil {
			return err
		}
	}
}

// Compact forces a snapshot at the current applied index and truncates
// the log behind it (keeping SnapshotTrailing entries).
func (n *Node) Compact() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	return n.compact()
}

// Status returns the node's current state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	st := Status{
		NodeID:     n.id,
		GroupID:    n.group,
		Role:       n.role,
		Term:       n.term,
		Leader:     n.lead,
		Commit:     n.commit,
		Applied:    n.applied,
		FirstIndex: n.truncIndex + 1,
		LastIndex:  n.lastIndex(),
		Voters:     append([]uint64(nil), n.conf.Voters...),
		Learners:   append([]uint64(nil), n.conf.Learners...),
		Err:        n.err,
	}
	if n.snap != nil {
		st.SnapIndex = n.snap.Index
	}
	if n.role == Leader {
		st.Match = map[uint64]uint64{n.id: n.lastIndex()}
		for id, pr := range n.prs {
			st.Match[id] = pr.match
		}
	}
	return st
}

// IsLeader reports whether this node currently believes it is leader.
// (Belief only: use ReadIndex for a linearizable check.)
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader && !n.stopped
}

// Campaign makes the node start an election now instead of waiting for
// its election timeout (useful right after creating a group).
func (n *Node) Campaign() {
	n.mu.Lock()
	defer n.mu.Unlock()
	defer n.publish()
	if !n.stopped && n.role != Leader {
		n.campaign(false)
		n.applyCommitted()
	}
}

// Stop halts the node. Blocked calls return ErrStopped. Persistent state
// stays on the engine; StartGroup on the same engine resumes it.
func (n *Node) Stop() {
	n.host.removeGroup(n)
	n.mu.Lock()
	n.stopLocked()
	n.publish()
	n.mu.Unlock()
}
