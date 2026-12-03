package raft

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/Otheneus/distsql/pkg/storage"
)

type progState uint8

const (
	// stateProbe: the follower's log position is unknown; send one
	// append at a time and wait for the answer.
	stateProbe progState = iota
	// stateReplicate: appends are pipelined optimistically.
	stateReplicate
	// stateSnapshot: a snapshot was sent; wait for it to be applied.
	stateSnapshot
)

// progress is the leader's view of one follower.
type progress struct {
	match, next  uint64
	state        progState
	paused       bool // probe sent, waiting for a response or heartbeat
	recentActive bool // heard from since the last check-quorum
	ackSeq       uint64
	sentCommit   uint64
	snapIndex    uint64
	snapTicks    int
}

type propResult struct {
	val any
	err error
}

type proposal struct {
	entry Entry
	term  uint64
	ch    chan propResult
}

type readReq struct {
	seq, index uint64
	ch         chan error
}

// Node is one replica of one Raft group. Create it with Host.StartGroup.
type Node struct {
	host  *Host
	id    uint64
	group uint64
	cfg   GroupConfig
	sm    StateMachine
	store *logStore

	electionTimeout  int
	heartbeatTimeout int
	maxInflight      uint64

	propMu sync.Mutex
	propQ  []*proposal

	mu      sync.Mutex
	stopped bool
	// recovering: replaying the log at startup (nothing is persisted).
	recovering bool
	stopc      chan struct{}
	err        error
	rng        *rand.Rand

	role Role
	term uint64
	vote uint64
	lead uint64

	commit  uint64
	applied uint64
	// smApplied: entries at or below it are already reflected in a
	// durable state machine and are not re-applied during recovery.
	smApplied uint64

	// Log: ents[i] has index truncIndex+1+i.
	truncIndex uint64
	truncTerm  uint64
	ents       []Entry
	snap       *Snapshot

	conf Membership
	prs  map[uint64]*progress
	// votes: responses received in the current (pre-)election.
	votes map[uint64]bool

	electionElapsed  int
	heartbeatElapsed int
	randTimeout      int

	pendingConfIndex uint64
	termStartIndex   uint64
	transferee       uint64
	transferElapsed  int

	// seqSent: send time (unix ns) of each heartbeat round, for leases.
	seqSent      map[uint64]int64
	readSeq      uint64
	pendingReads []*readReq // waiting for a heartbeat quorum
	applyWaiters []*readReq // confirmed, waiting for applied >= index
	waiters      map[uint64]*proposal

	lockFree
}

// lockFree mirrors hot fields for readers that must not wait for n.mu
// (which is held across fsyncs). Updated by publish under n.mu.
type lockFree struct {
	aRole      atomic.Int32
	aTerm      atomic.Uint64
	aLead      atomic.Uint64
	aCommit    atomic.Uint64
	aApplied   atomic.Uint64
	aTermStart atomic.Uint64
	aStopped   atomic.Bool
	// leaseUntil (unix ns): while now < leaseUntil this leader may serve
	// reads without a heartbeat round. 0 = no lease.
	leaseUntil atomic.Int64
}

func newNode(h *Host, cfg GroupConfig) (*Node, error) {
	if cfg.StateMachine == nil {
		return nil, fmt.Errorf("raft: GroupConfig.StateMachine is required")
	}
	if cfg.MaxBatchEntries <= 0 {
		cfg.MaxBatchEntries = 256
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 1 << 20
	}
	if cfg.SnapshotThreshold > 0 && cfg.SnapshotTrailing == 0 {
		cfg.SnapshotTrailing = cfg.SnapshotThreshold / 2
	}
	n := &Node{
		host:             h,
		id:               h.cfg.NodeID,
		group:            cfg.GroupID,
		cfg:              cfg,
		sm:               cfg.StateMachine,
		store:            newLogStore(h.cfg.Engine, cfg.GroupID),
		electionTimeout:  h.cfg.ElectionTicks,
		heartbeatTimeout: h.cfg.HeartbeatTicks,
		maxInflight:      4 * uint64(cfg.MaxBatchEntries),
		stopc:            make(chan struct{}),
		rng:              rand.New(rand.NewSource(rand.Int63())),
		waiters:          map[uint64]*proposal{},
	}
	if err := n.recover(); err != nil {
		return nil, err
	}
	n.resetRandTimeout()
	return n, nil
}

// recover loads persisted state (bootstrapping an empty store from
// cfg.Peers), restores the state machine and replays the committed log.
func (n *Node) recover() error {
	st, err := n.store.load()
	if err != nil {
		return err
	}
	if st.empty && len(n.cfg.Peers) > 0 {
		peers := append([]uint64(nil), n.cfg.Peers...)
		sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })
		var b storage.Batch
		for i, id := range peers {
			if id == None {
				return fmt.Errorf("raft: node ID 0 is reserved")
			}
			e := Entry{Index: uint64(i + 1), Term: 1, Type: EntryConfChange, Data: ConfChange{Op: ConfAddVoter, NodeID: id}.encode()}
			st.ents = append(st.ents, e)
			n.store.putEntry(&b, e)
		}
		st.hs = hardState{term: 1, commit: uint64(len(peers))}
		n.store.putHardState(&b, st.hs)
		if err := n.store.eng.Apply(&b, true); err != nil {
			return err
		}
	}
	n.term, n.vote, n.commit = st.hs.term, st.hs.vote, st.hs.commit
	n.truncIndex, n.truncTerm = st.truncIndex, st.truncTerm
	n.ents = st.ents
	n.snap = st.snap
	if ai, ok := n.sm.(AppliedIndexer); ok {
		n.smApplied = ai.AppliedIndex()
	}
	if n.snap != nil {
		if n.snap.Index < n.truncIndex {
			return fmt.Errorf("raft: snapshot index %d below log truncation point %d", n.snap.Index, n.truncIndex)
		}
		n.conf = n.snap.Conf.clone()
		if n.smApplied < n.snap.Index {
			if err := n.sm.Restore(n.snap.Data); err != nil {
				return fmt.Errorf("raft: restore snapshot: %w", err)
			}
			n.smApplied = n.snap.Index
		}
		n.applied = n.snap.Index
	} else if n.truncIndex != 0 {
		return fmt.Errorf("raft: log truncated at %d but no snapshot", n.truncIndex)
	}
	// The commit index is written without fsync, so it may be behind.
	if n.commit < n.applied {
		n.commit = n.applied
	}
	if n.commit < n.smApplied {
		n.commit = n.smApplied
	}
	if n.commit > n.lastIndex() {
		return fmt.Errorf("raft: commit %d beyond last log index %d", n.commit, n.lastIndex())
	}
	n.mu.Lock()
	n.recovering = true
	n.applyCommitted()
	n.recovering = false
	err = n.err
	n.publish()
	n.mu.Unlock()
	return err
}

// ---- small helpers (n.mu held) ----

func (n *Node) lastIndex() uint64 { return n.truncIndex + uint64(len(n.ents)) }

func (n *Node) termAt(i uint64) (uint64, bool) {
	if i == n.truncIndex {
		return n.truncTerm, true
	}
	if i < n.truncIndex || i > n.lastIndex() {
		return 0, false
	}
	return n.ents[i-n.truncIndex-1].Term, true
}

func (n *Node) lastTerm() uint64 {
	t, _ := n.termAt(n.lastIndex())
	return t
}

func (n *Node) quorum() int { return len(n.conf.Voters)/2 + 1 }

func (n *Node) promotable() bool { return n.conf.IsVoter(n.id) }

func (n *Node) resetRandTimeout() {
	n.randTimeout = n.electionTimeout + n.rng.Intn(n.electionTimeout)
}

func (n *Node) send(m Message) {
	m.Group = n.group
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.term
	}
	n.host.cfg.Transport.Send(m)
}

// fatal halts the node after an unrecoverable storage or state machine
// error. In-memory state may be ahead of disk, so it must not continue.
func (n *Node) fatal(err error) {
	if n.err == nil {
		n.err = err
	}
	n.stopLocked()
}

func (n *Node) stopLocked() {
	if !n.stopped {
		n.stopped = true
		close(n.stopc)
	}
}

func (n *Node) write(b *storage.Batch, sync bool) bool {
	if err := n.store.eng.Apply(b, sync); err != nil {
		n.fatal(fmt.Errorf("raft: group %d: storage write: %w", n.group, err))
		return false
	}
	return true
}

func (n *Node) hardState() hardState { return hardState{n.term, n.vote, n.commit} }

func (n *Node) persistHardState(sync bool) bool {
	var b storage.Batch
	n.store.putHardState(&b, n.hardState())
	return n.write(&b, sync)
}

// appendLocal appends entries to the in-memory and durable log.
func (n *Node) appendLocal(ents []Entry) bool {
	var b storage.Batch
	for _, e := range ents {
		n.store.putEntry(&b, e)
	}
	n.ents = append(n.ents, ents...)
	return n.write(&b, true)
}

func (n *Node) failWaitersFrom(index uint64, err error) {
	for idx, p := range n.waiters {
		if idx >= index {
			p.ch <- propResult{err: err}
			delete(n.waiters, idx)
		}
	}
}

// ---- role transitions ----

func (n *Node) becomeFollower(term, lead uint64) {
	n.leaseUntil.Store(0)
	wasLeader := n.role == Leader
	if term > n.term {
		n.term = term
		n.vote = None
		if !n.persistHardState(true) {
			return
		}
	}
	n.role = Follower
	n.lead = lead
	n.electionElapsed = 0
	n.resetRandTimeout()
	n.votes = nil
	n.transferee = None
	if wasLeader {
		n.prs = nil
		// Do not leave proposers waiting on a leadership that is gone: an
		// entry that never reaches the log of a later leader would
		// otherwise keep its caller (and anything it holds) blocked
		// until the log happens to grow past its index.
		n.failWaitersFrom(n.commit+1, ErrLeadershipLost)
		for _, r := range n.pendingReads {
			r.ch <- &ErrNotLeader{LeaderHint: lead}
		}
		n.pendingReads = nil
	}
}

// campaign starts a pre-vote round, or with force (leadership transfer)
// a real election right away.
func (n *Node) campaign(force bool) {
	n.leaseUntil.Store(0)
	if !n.promotable() {
		return
	}
	if force {
		n.startElection(true)
		return
	}
	n.role = PreCandidate
	n.lead = None
	n.votes = map[uint64]bool{n.id: true}
	n.electionElapsed = 0
	n.resetRandTimeout()
	if n.quorum() == 1 {
		n.startElection(false)
		return
	}
	for _, id := range n.conf.Voters {
		if id != n.id {
			n.send(Message{Type: MsgPreVote, To: id, Term: n.term + 1, Index: n.lastIndex(), LogTerm: n.lastTerm()})
		}
	}
}

func (n *Node) startElection(force bool) {
	n.term++
	n.vote = n.id
	n.role = Candidate
	n.lead = None
	n.votes = map[uint64]bool{n.id: true}
	n.electionElapsed = 0
	n.resetRandTimeout()
	if !n.persistHardState(true) {
		return
	}
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	for _, id := range n.conf.Voters {
		if id != n.id {
			n.send(Message{Type: MsgVote, To: id, Index: n.lastIndex(), LogTerm: n.lastTerm(), Force: force})
		}
	}
}

func (n *Node) becomeLeader() {
	n.leaseUntil.Store(0)
	n.seqSent = nil
	n.role = Leader
	n.lead = n.id
	n.votes = nil
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	n.transferee = None
	n.prs = map[uint64]*progress{}
	for _, ids := range [][]uint64{n.conf.Voters, n.conf.Learners} {
		for _, id := range ids {
			if id != n.id {
				n.prs[id] = &progress{next: n.lastIndex() + 1, recentActive: true}
			}
		}
	}
	// A leader may only count replicas for entries of its own term, so
	// start the term with a no-op to commit everything before it.
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Type: EntryNoop}
	n.termStartIndex = e.Index
	// Also blocks membership changes until the no-op is applied: there
	// might be an unapplied conf change in the inherited log, and
	// single-server changes are only safe once the leader has committed
	// an entry in its own term.
	n.pendingConfIndex = e.Index
	if !n.appendLocal([]Entry{e}) {
		return
	}
	n.maybeCommit()
	n.bcastAppend()
}

// ---- tick ----

func (n *Node) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	defer n.publish()
	if n.stopped {
		return
	}
	if n.role != Leader {
		n.electionElapsed++
		if n.electionElapsed >= n.randTimeout {
			n.electionElapsed = 0
			n.campaign(false)
			n.applyCommitted()
		}
		return
	}
	n.electionElapsed++
	n.heartbeatElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.electionElapsed = 0
		// Check quorum: step down if a majority has been silent.
		active := 0
		for _, id := range n.conf.Voters {
			if id == n.id {
				active++
			} else if pr := n.prs[id]; pr != nil && pr.recentActive {
				active++
			}
		}
		for _, pr := range n.prs {
			pr.recentActive = false
		}
		if active < n.quorum() {
			n.becomeFollower(n.term, None)
			return
		}
	}
	if n.transferee != None {
		n.transferElapsed++
		if n.transferElapsed >= n.electionTimeout {
			n.transferee = None
		}
	}
	for _, pr := range n.prs {
		if pr.state == stateSnapshot {
			pr.snapTicks++
			if pr.snapTicks >= 4*n.electionTimeout {
				// Snapshot or its ack was probably lost; probe again.
				pr.state = stateProbe
				pr.paused = false
			}
		}
	}
	if n.heartbeatElapsed >= n.heartbeatTimeout {
		n.heartbeatElapsed = 0
		n.bcastHeartbeat()
	}
}
