package raft

import (
	"fmt"

	"github.com/Otheneus/distsql/pkg/storage"
)

// applyCommitted applies entries up to the commit index, resolves
// waiting proposals and reads, and compacts the log if due.
func (n *Node) applyCommitted() {
	for n.applied < n.commit && !n.stopped {
		idx := n.applied + 1
		e := n.ents[idx-n.truncIndex-1]
		var res any
		switch e.Type {
		case EntryNormal:
			if idx > n.smApplied {
				res = n.sm.Apply(idx, e.Data)
			}
		case EntryConfChange:
			cc, err := decodeConfChange(e.Data)
			if err != nil {
				n.fatal(err)
				return
			}
			n.applied = idx
			n.applyConf(cc)
			res = n.conf.clone()
			// The commit index is normally persisted lazily, but a node
			// must never come back with a membership older than one it
			// already acted on (it could then count the wrong quorum),
			// so make the commit covering a conf change durable.
			if !n.recovering && !n.persistHardState(true) {
				return
			}
		}
		n.applied = idx
		if p := n.waiters[idx]; p != nil {
			delete(n.waiters, idx)
			if p.term == e.Term {
				p.ch <- propResult{val: res}
			} else {
				p.ch <- propResult{err: ErrProposalDropped}
			}
		}
	}
	if len(n.applyWaiters) > 0 {
		keep := n.applyWaiters[:0]
		for _, r := range n.applyWaiters {
			if n.applied >= r.index {
				r.ch <- nil
			} else {
				keep = append(keep, r)
			}
		}
		n.applyWaiters = keep
	}
	if !n.stopped && n.cfg.SnapshotThreshold > 0 {
		var snapIndex uint64
		if n.snap != nil {
			snapIndex = n.snap.Index
		}
		if n.applied-snapIndex >= n.cfg.SnapshotThreshold {
			// A failed state machine snapshot is not fatal; retry later.
			_ = n.compact()
		}
	}
}

// applyConf applies a committed membership change.
func (n *Node) applyConf(cc ConfChange) {
	id := cc.NodeID
	switch cc.Op {
	case ConfAddVoter:
		n.conf.Learners = remove(n.conf.Learners, id)
		n.conf.Voters = insertSorted(n.conf.Voters, id)
	case ConfAddLearner:
		if !n.conf.IsVoter(id) {
			n.conf.Learners = insertSorted(n.conf.Learners, id)
		}
	case ConfRemoveNode:
		n.conf.Voters = remove(n.conf.Voters, id)
		n.conf.Learners = remove(n.conf.Learners, id)
	}
	if n.role != Leader {
		return
	}
	member := n.conf.IsVoter(id) || n.conf.IsLearner(id)
	switch {
	case member && id != n.id && n.prs[id] == nil:
		n.prs[id] = &progress{next: n.lastIndex() + 1, recentActive: true}
		n.sendAppend(id, true)
	case !member && id != n.id:
		if pr := n.prs[id]; pr != nil {
			// Best effort: let the removed node learn the commit index
			// so it sees its own removal and goes quiet.
			if pr.state != stateSnapshot {
				n.sendAppend(id, true)
			}
			delete(n.prs, id)
		}
		if n.transferee == id {
			n.transferee = None
		}
	case !member && id == n.id:
		// We removed ourselves: tell everyone the commit index, hand
		// over to the most up-to-date voter and step down.
		var best, bestMatch uint64
		for _, v := range n.conf.Voters {
			if pr := n.prs[v]; pr != nil && (best == None || pr.match > bestMatch) {
				best, bestMatch = v, pr.match
			}
		}
		n.bcastAppend()
		if best != None {
			n.send(Message{Type: MsgTimeoutNow, To: best})
		}
		n.becomeFollower(n.term, None)
		return
	}
	// The quorum size may have shrunk.
	if n.maybeCommit() {
		n.bcastAppend()
	}
	n.advanceReads()
}

// compact snapshots the state machine at the applied index and drops
// the log prefix, keeping SnapshotTrailing entries for slow followers.
func (n *Node) compact() error {
	if n.applied == 0 || (n.snap != nil && n.snap.Index == n.applied) {
		return nil
	}
	data, err := n.sm.Snapshot()
	if err != nil {
		return fmt.Errorf("raft: group %d: state machine snapshot: %w", n.group, err)
	}
	term, _ := n.termAt(n.applied)
	s := &Snapshot{Index: n.applied, Term: term, Conf: n.conf.clone(), Data: data}
	newTrunc := n.truncIndex
	if n.applied > n.cfg.SnapshotTrailing && n.applied-n.cfg.SnapshotTrailing > newTrunc {
		newTrunc = n.applied - n.cfg.SnapshotTrailing
	}
	newTruncTerm, _ := n.termAt(newTrunc)
	var b storage.Batch
	if err := n.store.putSnapshot(&b, s); err != nil {
		return err
	}
	for idx := n.truncIndex + 1; idx <= newTrunc; idx++ {
		n.store.deleteEntry(&b, idx)
	}
	n.store.putTrunc(&b, newTrunc, newTruncTerm)
	if !n.write(&b, true) {
		return n.err
	}
	n.snap = s
	n.ents = append([]Entry(nil), n.ents[newTrunc-n.truncIndex:]...)
	n.truncIndex, n.truncTerm = newTrunc, newTruncTerm
	return nil
}

// ---- proposals ----

func (n *Node) validateConf(cc ConfChange) error {
	if cc.NodeID == None {
		return ErrInvalidConfChange
	}
	switch cc.Op {
	case ConfAddVoter:
	case ConfAddLearner:
		if n.conf.IsVoter(cc.NodeID) {
			return fmt.Errorf("%w: node %d is already a voter", ErrInvalidConfChange, cc.NodeID)
		}
	case ConfRemoveNode:
		if n.conf.IsVoter(cc.NodeID) && len(n.conf.Voters) == 1 {
			return fmt.Errorf("%w: cannot remove the last voter", ErrInvalidConfChange)
		}
	default:
		return ErrInvalidConfChange
	}
	return nil
}

// flushProposals appends all queued proposals with a single fsync
// (group commit) and replicates them.
func (n *Node) flushProposals() {
	n.propMu.Lock()
	q := n.propQ
	n.propQ = nil
	n.propMu.Unlock()
	if len(q) == 0 {
		return
	}
	var ents []Entry
	for _, p := range q {
		var err error
		switch {
		case n.stopped:
			err = ErrStopped
		case n.role != Leader:
			err = &ErrNotLeader{LeaderHint: n.lead}
		case n.transferee != None:
			err = &ErrNotLeader{LeaderHint: n.transferee}
		case p.entry.Type == EntryConfChange:
			if n.pendingConfIndex > n.applied {
				err = ErrConfChangeInProgress
			} else if cc, derr := decodeConfChange(p.entry.Data); derr != nil {
				err = derr
			} else {
				err = n.validateConf(cc)
			}
		}
		if err != nil {
			p.ch <- propResult{err: err}
			continue
		}
		e := p.entry
		e.Index = n.lastIndex() + 1 + uint64(len(ents))
		e.Term = n.term
		p.term = n.term
		if e.Type == EntryConfChange {
			n.pendingConfIndex = e.Index
		}
		n.waiters[e.Index] = p
		ents = append(ents, e)
	}
	if len(ents) == 0 {
		return
	}
	// Send to followers before the leader's own fsync so the disk writes
	// overlap (Raft thesis §10.2.1). The leader only counts itself toward
	// a quorum after its write is durable: maybeCommit runs after it, and
	// we hold n.mu throughout, so no ack is processed in between.
	var b storage.Batch
	for _, e := range ents {
		n.store.putEntry(&b, e)
	}
	n.ents = append(n.ents, ents...)
	n.bcastAppend()
	if !n.write(&b, true) {
		return
	}
	n.maybeCommit()
	n.bcastAppend()
}
