package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
)

// None is the zero node ID, meaning "no node".
const None uint64 = 0

// StateMachine is the replicated application state of one group.
type StateMachine interface {
	// Apply applies a committed command and returns the value handed to
	// the Propose caller (on the proposing leader).
	Apply(index uint64, cmd []byte) any
	// Snapshot serializes the state as of the last applied index.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot.
	Restore(snap []byte) error
}

// AppliedIndexer is optionally implemented by durable state machines.
// On restart, entries at or below AppliedIndex are not re-applied and a
// stored snapshot at or below it is not restored.
type AppliedIndexer interface {
	AppliedIndex() uint64
}

// Role is a node's Raft role.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// EntryType distinguishes log entry kinds.
type EntryType uint8

const (
	EntryNormal     EntryType = iota // application command
	EntryNoop                        // appended by a new leader
	EntryConfChange                  // membership change (ConfChange)
)

// Entry is one log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// ConfChangeOp is a membership operation.
type ConfChangeOp uint8

const (
	ConfAddVoter ConfChangeOp = iota + 1
	ConfAddLearner
	ConfRemoveNode
)

// ConfChange is a single-server membership change.
type ConfChange struct {
	Op     ConfChangeOp
	NodeID uint64
}

func (c ConfChange) encode() []byte {
	b := make([]byte, 9)
	b[0] = byte(c.Op)
	binary.BigEndian.PutUint64(b[1:], c.NodeID)
	return b
}

func decodeConfChange(b []byte) (ConfChange, error) {
	if len(b) != 9 {
		return ConfChange{}, fmt.Errorf("raft: bad conf change encoding (%d bytes)", len(b))
	}
	return ConfChange{Op: ConfChangeOp(b[0]), NodeID: binary.BigEndian.Uint64(b[1:])}, nil
}

// Membership is a group's configuration. Both slices are sorted.
type Membership struct {
	Voters   []uint64
	Learners []uint64
}

func (m Membership) clone() Membership {
	return Membership{Voters: append([]uint64(nil), m.Voters...), Learners: append([]uint64(nil), m.Learners...)}
}

func contains(s []uint64, id uint64) bool {
	for _, x := range s {
		if x == id {
			return true
		}
	}
	return false
}

func insertSorted(s []uint64, id uint64) []uint64 {
	if contains(s, id) {
		return s
	}
	s = append(s, id)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s
}

func remove(s []uint64, id uint64) []uint64 {
	out := s[:0:0]
	for _, x := range s {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

// IsVoter reports whether id is a voter.
func (m Membership) IsVoter(id uint64) bool { return contains(m.Voters, id) }

// IsLearner reports whether id is a learner.
func (m Membership) IsLearner(id uint64) bool { return contains(m.Learners, id) }

// Snapshot is a state machine snapshot plus the Raft metadata needed to
// continue the log after it.
type Snapshot struct {
	Index uint64
	Term  uint64
	Conf  Membership
	Data  []byte
}

// MsgType is a Raft message type.
type MsgType uint8

const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgAppend
	MsgAppendResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnapshot
	MsgTimeoutNow
)

// Message is the single wire type exchanged between replicas.
//
// Field use by type:
//
//	PreVote/Vote      Index/LogTerm = candidate's last log position; Force
//	                  bypasses leader stickiness (leadership transfer)
//	*VoteResp         Reject
//	Append            Index/LogTerm = entry preceding Entries; Commit
//	AppendResp        success: Index = highest index known to match;
//	                  reject: Index = rejected prev index, Hint = where to retry
//	Heartbeat         Commit, Seq (read-index round)
//	HeartbeatResp     Seq echoed
//	Snapshot          Snapshot
type Message struct {
	Type     MsgType
	Group    uint64
	From, To uint64
	Term     uint64
	Index    uint64
	LogTerm  uint64
	Commit   uint64
	Entries  []Entry
	Reject   bool
	Hint     uint64
	Seq      uint64
	Force    bool
	Snapshot *Snapshot
}

// ErrNotLeader is returned by leader-only operations on a non-leader.
// LeaderHint is the node believed to be leader (None if unknown).
type ErrNotLeader struct {
	LeaderHint uint64
}

func (e *ErrNotLeader) Error() string {
	if e.LeaderHint == None {
		return "raft: not leader (leader unknown)"
	}
	return fmt.Sprintf("raft: not leader (try node %d)", e.LeaderHint)
}

// IsNotLeader reports whether err is an *ErrNotLeader and returns its hint.
func IsNotLeader(err error) (hint uint64, ok bool) {
	var nl *ErrNotLeader
	if errors.As(err, &nl) {
		return nl.LeaderHint, true
	}
	return None, false
}

var (
	// ErrStopped: the node or host was stopped.
	ErrStopped = errors.New("raft: node stopped")
	// ErrProposalDropped: the entry was overwritten by another leader's
	// log; it was not applied.
	ErrProposalDropped = errors.New("raft: proposal dropped")
	// ErrLeadershipLost: the leader stepped down before the proposal
	// committed. Its outcome is unknown (another leader may still commit
	// it), so callers must treat it as ambiguous.
	ErrLeadershipLost = errors.New("raft: leadership lost before commit; outcome unknown")
	// ErrConfChangeInProgress: another membership change is not applied yet.
	ErrConfChangeInProgress = errors.New("raft: membership change already in progress")
	// ErrInvalidConfChange: the change makes no sense for the current
	// membership (e.g. removing the last voter).
	ErrInvalidConfChange = errors.New("raft: invalid membership change")
	// ErrTransferFailed: the leadership transfer was aborted or timed out.
	ErrTransferFailed = errors.New("raft: leadership transfer failed")
	// ErrGroupExists: StartGroup for a group already running on the host.
	ErrGroupExists = errors.New("raft: group already started")
)

// Status is a point-in-time view of a node.
type Status struct {
	NodeID     uint64
	GroupID    uint64
	Role       Role
	Term       uint64
	Leader     uint64 // None if unknown
	Commit     uint64
	Applied    uint64
	FirstIndex uint64 // first log index still held (after compaction)
	LastIndex  uint64
	SnapIndex  uint64 // index of the latest local snapshot
	Voters     []uint64
	Learners   []uint64
	// Match is the per-peer replicated index (leader only).
	Match map[uint64]uint64
	// Err is set if the node halted on a storage/state machine failure.
	Err error
}

// Transport moves messages between hosts. Implementations must make Send
// non-blocking and best-effort (Raft tolerates loss, duplication and
// reordering), and must never invoke the handler synchronously from Send.
type Transport interface {
	// Send queues m for delivery to node m.To.
	Send(m Message)
	// SetHandler installs the callback for inbound messages. Called once
	// by the Host that owns the transport.
	SetHandler(h func(Message))
}
