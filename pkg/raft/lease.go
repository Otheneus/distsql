package raft

import "time"

// Leader leases for reads.
//
// ReadIndex normally costs a heartbeat round to a quorum, and it needs
// n.mu, which is held across fsyncs. A leader that a quorum acknowledged
// recently can skip the round: a follower that answered a heartbeat sent
// at time t refuses to vote for anyone else ("leader stickiness", see
// step) until its election timeout has passed since then, and our
// leadership can only end through such a vote (or a transfer, which
// drops the lease before it starts). So no other leader can exist before
//
//	t + (electionTimeout-2) ticks * 0.9
//
// (two ticks of slack for tick-loop jitter, 10% for clock-rate error).
// While now is before that, the local state machine, once it has applied
// everything committed, is up to date.

func (n *Node) leaseDuration() time.Duration {
	ticks := n.electionTimeout - 2
	if ticks <= 0 {
		return 0
	}
	return time.Duration(ticks) * n.host.cfg.TickInterval * 9 / 10
}

// renewLease extends the lease to the send time of the newest heartbeat
// round a quorum has acknowledged. Called under n.mu.
func (n *Node) renewLease() {
	if n.role != Leader || n.transferee != None || len(n.conf.Voters) == 0 {
		return
	}
	acks := make([]uint64, 0, len(n.conf.Voters))
	for _, id := range n.conf.Voters {
		switch pr := n.prs[id]; {
		case id == n.id:
			acks = append(acks, n.readSeq)
		case pr != nil:
			acks = append(acks, pr.ackSeq)
		default:
			acks = append(acks, 0)
		}
	}
	// q = highest seq acknowledged by a quorum
	for i := 0; i < len(acks); i++ {
		for j := i + 1; j < len(acks); j++ {
			if acks[j] > acks[i] {
				acks[i], acks[j] = acks[j], acks[i]
			}
		}
	}
	q := acks[n.quorum()-1]
	if sent, ok := n.seqSent[q]; ok {
		if until := sent + int64(n.leaseDuration()); until > n.leaseUntil.Load() {
			n.leaseUntil.Store(until)
		}
	}
	for s := range n.seqSent {
		if s < q {
			delete(n.seqSent, s)
		}
	}
}

// leaseRead reports whether a linearizable read can be served now
// without a heartbeat round. Lock-free.
func (n *Node) leaseRead() bool {
	if n.aStopped.Load() || Role(n.aRole.Load()) != Leader {
		return false
	}
	if time.Now().UnixNano() >= n.leaseUntil.Load() {
		return false
	}
	idx := max(n.aCommit.Load(), n.aTermStart.Load())
	return n.aApplied.Load() >= idx
}

// publish copies hot fields into the lock-free mirror. Called under n.mu
// at the end of every operation that can change them.
func (n *Node) publish() {
	n.aRole.Store(int32(n.role))
	n.aTerm.Store(n.term)
	n.aLead.Store(n.lead)
	n.aCommit.Store(n.commit)
	n.aApplied.Store(n.applied)
	n.aTermStart.Store(n.termStartIndex)
	n.aStopped.Store(n.stopped)
}

// StatusLite returns Role, Term, Leader, Commit and Applied without
// taking the node lock (values may lag by one in-progress operation).
func (n *Node) StatusLite() Status {
	return Status{
		NodeID:  n.id,
		GroupID: n.group,
		Role:    Role(n.aRole.Load()),
		Term:    n.aTerm.Load(),
		Leader:  n.aLead.Load(),
		Commit:  n.aCommit.Load(),
		Applied: n.aApplied.Load(),
	}
}
