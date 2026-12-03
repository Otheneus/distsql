package raft

import (
	"fmt"
	"sort"
	"time"

	"github.com/Otheneus/distsql/pkg/storage"
)

// step handles one inbound message.
func (n *Node) step(m Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	defer n.publish()
	if n.stopped || m.To != n.id {
		return
	}
	switch {
	case m.Term > n.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			// Leader stickiness: while we believe in a live leader we do
			// not help anyone depose it (protects against partitioned or
			// removed nodes), unless the leader itself asked for it.
			inLease := n.lead != None && n.electionElapsed < n.electionTimeout
			if inLease && !m.Force {
				return
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// A pre-vote never changes our term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// Granted pre-votes carry the term we asked for.
		default:
			lead := None
			if m.Type == MsgAppend || m.Type == MsgHeartbeat || m.Type == MsgSnapshot {
				lead = m.From
			}
			n.becomeFollower(m.Term, lead)
			if n.stopped {
				return
			}
		}
	case m.Term < n.term:
		switch m.Type {
		case MsgAppend, MsgHeartbeat, MsgSnapshot:
			// Tell the stale leader about the new term.
			n.send(Message{Type: MsgAppendResp, To: m.From, Reject: true})
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		n.handleVote(m)
	case MsgPreVoteResp:
		if n.role == PreCandidate {
			n.handleVoteResp(m)
		}
	case MsgVoteResp:
		if n.role == Candidate {
			n.handleVoteResp(m)
		}
	case MsgAppend, MsgHeartbeat, MsgSnapshot:
		if n.role == Leader {
			return // two leaders in one term cannot happen
		}
		if n.role != Follower {
			n.becomeFollower(n.term, m.From)
		}
		n.lead = m.From
		n.electionElapsed = 0
		switch m.Type {
		case MsgAppend:
			n.handleAppend(m)
		case MsgHeartbeat:
			n.handleHeartbeat(m)
		case MsgSnapshot:
			n.handleSnapshot(m)
		}
	case MsgAppendResp:
		if n.role == Leader {
			n.handleAppendResp(m)
		}
	case MsgHeartbeatResp:
		if n.role == Leader {
			n.handleHeartbeatResp(m)
		}
	case MsgTimeoutNow:
		if n.role != Leader {
			n.campaign(true)
		}
	}
	n.applyCommitted()
}

func (n *Node) handleVote(m Message) {
	resp := MsgVoteResp
	if m.Type == MsgPreVote {
		resp = MsgPreVoteResp
	}
	canVote := n.vote == m.From ||
		(n.vote == None && n.lead == None) ||
		(m.Type == MsgPreVote && m.Term > n.term)
	lastTerm := n.lastTerm()
	upToDate := m.LogTerm > lastTerm || (m.LogTerm == lastTerm && m.Index >= n.lastIndex())
	if !canVote || !upToDate {
		n.send(Message{Type: resp, To: m.From, Reject: true})
		return
	}
	if m.Type == MsgVote {
		n.vote = m.From
		n.electionElapsed = 0
		if !n.persistHardState(true) {
			return
		}
	}
	n.send(Message{Type: resp, To: m.From, Term: m.Term})
}

func (n *Node) handleVoteResp(m Message) {
	if !n.conf.IsVoter(m.From) {
		return
	}
	if _, dup := n.votes[m.From]; dup {
		return
	}
	n.votes[m.From] = !m.Reject
	granted, rejected := 0, 0
	for _, ok := range n.votes {
		if ok {
			granted++
		} else {
			rejected++
		}
	}
	switch {
	case granted >= n.quorum():
		if n.role == PreCandidate {
			n.startElection(false)
		} else {
			n.becomeLeader()
		}
	case rejected > len(n.conf.Voters)-n.quorum():
		n.becomeFollower(n.term, None)
	}
}

func (n *Node) commitTo(c uint64) {
	if c > n.commit {
		n.commit = c
		n.persistHardState(false)
	}
}

func (n *Node) handleAppend(m Message) {
	if m.Index < n.commit {
		// Everything up to commit is known to match the leader.
		n.send(Message{Type: MsgAppendResp, To: m.From, Index: n.commit})
		return
	}
	t, ok := n.termAt(m.Index)
	if !ok || t != m.LogTerm {
		hint := n.lastIndex()
		if ok {
			// Skip the whole conflicting term in one round trip.
			hint = m.Index - 1
			for hint > n.commit {
				if ht, _ := n.termAt(hint); ht != t {
					break
				}
				hint--
			}
		}
		n.send(Message{Type: MsgAppendResp, To: m.From, Reject: true, Index: m.Index, Hint: hint})
		return
	}
	lastNew := m.Index + uint64(len(m.Entries))
	var b storage.Batch
	for i, e := range m.Entries {
		if e.Index <= n.lastIndex() {
			if et, _ := n.termAt(e.Index); et == e.Term {
				continue
			}
			if e.Index <= n.commit {
				n.fatal(fmt.Errorf("raft: group %d: conflict at committed index %d", n.group, e.Index))
				return
			}
			// Divergent suffix: drop it.
			for idx := e.Index; idx <= n.lastIndex(); idx++ {
				n.store.deleteEntry(&b, idx)
			}
			keep := e.Index - n.truncIndex - 1
			n.ents = n.ents[:keep:keep]
			n.failWaitersFrom(e.Index, ErrProposalDropped)
		}
		for _, ne := range m.Entries[i:] {
			n.store.putEntry(&b, ne)
		}
		n.ents = append(n.ents, m.Entries[i:]...)
		break
	}
	sync := b.Len() > 0
	if c := min(m.Commit, lastNew); c > n.commit {
		n.commit = c
		n.store.putHardState(&b, n.hardState())
	}
	if b.Len() > 0 && !n.write(&b, sync) {
		return
	}
	n.send(Message{Type: MsgAppendResp, To: m.From, Index: lastNew})
}

func (n *Node) handleHeartbeat(m Message) {
	n.commitTo(min(m.Commit, n.lastIndex()))
	n.send(Message{Type: MsgHeartbeatResp, To: m.From, Seq: m.Seq})
}

func (n *Node) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil {
		return
	}
	if s.Index <= n.commit {
		n.send(Message{Type: MsgAppendResp, To: m.From, Index: n.commit})
		return
	}
	if t, ok := n.termAt(s.Index); ok && t == s.Term {
		// We already hold the log up to the snapshot; just commit it.
		n.commitTo(s.Index)
		n.send(Message{Type: MsgAppendResp, To: m.From, Index: s.Index})
		return
	}
	var b storage.Batch
	for idx := n.truncIndex + 1; idx <= n.lastIndex(); idx++ {
		n.store.deleteEntry(&b, idx)
	}
	if err := n.store.putSnapshot(&b, s); err != nil {
		n.fatal(err)
		return
	}
	n.store.putTrunc(&b, s.Index, s.Term)
	n.ents = nil
	n.truncIndex, n.truncTerm = s.Index, s.Term
	n.commit, n.applied, n.smApplied = s.Index, s.Index, s.Index
	n.snap = s
	n.conf = s.Conf.clone()
	n.store.putHardState(&b, n.hardState())
	n.failWaitersFrom(0, ErrProposalDropped)
	// Persist first: if we crash before Restore finishes, recovery
	// restores from the stored snapshot.
	if !n.write(&b, true) {
		return
	}
	if err := n.sm.Restore(s.Data); err != nil {
		n.fatal(fmt.Errorf("raft: group %d: restore snapshot: %w", n.group, err))
		return
	}
	n.send(Message{Type: MsgAppendResp, To: m.From, Index: s.Index})
}

// ---- leader: replication ----

func (n *Node) bcastAppend() {
	for id := range n.prs {
		n.sendAppend(id, false)
	}
}

func (n *Node) bcastHeartbeat() {
	n.readSeq++
	if n.seqSent == nil {
		n.seqSent = map[uint64]int64{}
	}
	n.seqSent[n.readSeq] = time.Now().UnixNano()
	for id, pr := range n.prs {
		n.send(Message{Type: MsgHeartbeat, To: id, Commit: min(pr.match, n.commit), Seq: n.readSeq})
	}
}

// sendAppend sends the next entries (or a snapshot) to a follower.
// Without force it does nothing when there is nothing new to say, a
// probe is outstanding, or the follower's in-flight window is full.
func (n *Node) sendAppend(to uint64, force bool) {
	pr := n.prs[to]
	if pr == nil || pr.state == stateSnapshot {
		return
	}
	if pr.state == stateProbe && pr.paused && !force {
		return
	}
	prev := pr.next - 1
	if prev < n.truncIndex {
		n.sendSnapshot(to, pr)
		return
	}
	prevTerm, _ := n.termAt(prev)
	last := n.lastIndex()
	var ents []Entry
	if pr.next <= last {
		if pr.state == stateReplicate && !force && pr.next-pr.match > n.maxInflight {
			return
		}
		hi := min(last, pr.next+uint64(n.cfg.MaxBatchEntries)-1)
		src := n.ents[pr.next-n.truncIndex-1 : hi-n.truncIndex]
		size := 0
		for i, e := range src {
			size += len(e.Data) + 24
			if i > 0 && size > n.cfg.MaxBatchBytes {
				src = src[:i]
				break
			}
		}
		// Copy: the log slice may change while the message is in flight.
		ents = append([]Entry(nil), src...)
	}
	if len(ents) == 0 && !force && pr.state == stateReplicate && pr.sentCommit >= n.commit {
		return
	}
	n.send(Message{Type: MsgAppend, To: to, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: n.commit})
	pr.sentCommit = n.commit
	if pr.state == stateReplicate {
		pr.next += uint64(len(ents))
	} else {
		pr.paused = true
	}
}

func (n *Node) sendSnapshot(to uint64, pr *progress) {
	if n.snap == nil || n.snap.Index < n.truncIndex {
		n.fatal(fmt.Errorf("raft: group %d: need snapshot for node %d but none covers index %d", n.group, to, n.truncIndex))
		return
	}
	n.send(Message{Type: MsgSnapshot, To: to, Snapshot: n.snap})
	pr.state = stateSnapshot
	pr.snapIndex = n.snap.Index
	pr.snapTicks = 0
}

func (n *Node) handleAppendResp(m Message) {
	pr := n.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true
	if m.Reject {
		switch pr.state {
		case stateSnapshot:
			return
		case stateReplicate:
			if m.Index <= pr.match {
				return // stale
			}
		case stateProbe:
			if m.Index != pr.next-1 {
				return // stale
			}
		}
		pr.next = max(pr.match+1, min(m.Index, m.Hint+1))
		pr.state = stateProbe
		pr.paused = false
		n.sendAppend(m.From, true)
		return
	}
	updated := false
	if m.Index > pr.match {
		pr.match = m.Index
		updated = true
	}
	if pr.next < pr.match+1 {
		pr.next = pr.match + 1
	}
	switch pr.state {
	case stateProbe:
		pr.state = stateReplicate
		pr.paused = false
	case stateSnapshot:
		if pr.match >= pr.snapIndex || pr.match >= n.truncIndex {
			pr.state = stateReplicate
			pr.next = pr.match + 1
		}
	}
	if updated && n.maybeCommit() {
		n.bcastAppend()
	}
	if n.transferee == m.From && pr.match == n.lastIndex() {
		n.send(Message{Type: MsgTimeoutNow, To: m.From})
	}
	if pr.next <= n.lastIndex() {
		n.sendAppend(m.From, false)
	}
}

func (n *Node) handleHeartbeatResp(m Message) {
	pr := n.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true
	if m.Seq > pr.ackSeq {
		pr.ackSeq = m.Seq
		n.advanceReads()
		n.renewLease()
	}
	if pr.state == stateProbe {
		pr.paused = false
	}
	if pr.match < n.lastIndex() {
		// Something was lost or the follower is behind: (re)send. In
		// replicate state with nothing left to send this is an empty
		// append that makes the follower report its real position.
		n.sendAppend(m.From, true)
	} else if n.transferee == m.From {
		n.send(Message{Type: MsgTimeoutNow, To: m.From})
	}
}

// maybeCommit advances the commit index to the highest index replicated
// on a quorum of voters, if that entry is from the current term.
func (n *Node) maybeCommit() bool {
	if n.role != Leader || len(n.conf.Voters) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(n.conf.Voters))
	for _, id := range n.conf.Voters {
		switch pr := n.prs[id]; {
		case id == n.id:
			matches = append(matches, n.lastIndex())
		case pr != nil:
			matches = append(matches, pr.match)
		default:
			matches = append(matches, 0)
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	idx := matches[n.quorum()-1]
	if idx <= n.commit {
		return false
	}
	if t, _ := n.termAt(idx); t != n.term {
		return false
	}
	n.commit = idx
	n.persistHardState(false)
	return true
}

// advanceReads confirms pending ReadIndex requests acknowledged by a
// heartbeat quorum.
func (n *Node) advanceReads() {
	if len(n.pendingReads) == 0 || n.role != Leader || len(n.conf.Voters) == 0 {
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
	sort.Slice(acks, func(i, j int) bool { return acks[i] > acks[j] })
	q := acks[n.quorum()-1]
	keep := n.pendingReads[:0]
	for _, r := range n.pendingReads {
		switch {
		case r.seq > q:
			keep = append(keep, r)
		case n.applied >= r.index:
			r.ch <- nil
		default:
			n.applyWaiters = append(n.applyWaiters, r)
		}
	}
	n.pendingReads = keep
}
