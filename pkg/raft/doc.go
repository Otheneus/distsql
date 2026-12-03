// Package raft is a from-scratch multi-raft library: many independent
// Raft groups ("ranges") per process, all sharing one Transport and one
// storage.Engine.
//
// # Shape
//
//	Host       one per process/node. Owns the tick loop, routes inbound
//	           messages to groups by group ID, hands out Nodes.
//	Node       one replica of one Raft group. All public methods are safe
//	           for concurrent use.
//	Transport  moves Messages between hosts. MemNetwork (tests, with
//	           partition/drop controls) and GRPCTransport (pkg/rpc).
//
//	host := raft.NewHost(raft.HostConfig{NodeID: 1, Engine: eng, Transport: tr})
//	node, err := host.StartGroup(raft.GroupConfig{
//		GroupID: 7, Peers: []uint64{1, 2, 3}, StateMachine: sm,
//	})
//	res, err := node.Propose(ctx, cmd) // blocks until applied on this (leader) node
//	err = node.ReadIndex(ctx)          // linearizable read barrier, then read sm locally
//
// # Features
//
//   - Leader election with randomized timeouts and pre-vote; leader
//     stickiness (votes are ignored while a leader was heard from within
//     an election timeout) and check-quorum (a leader that cannot reach a
//     quorum for an election timeout steps down).
//   - Log replication with probe/replicate pipelining and fast conflict
//     backtracking; heartbeats.
//   - Linearizable reads through ReadIndex (heartbeat-quorum
//     confirmation, no clock assumptions). There is no time-based lease.
//   - Durable log + hard state (term, vote, commit) on the storage.Engine
//     under the key prefix "/raft/<groupID big-endian uint64>/"; every
//     log append and term/vote change is written with Apply(batch, true)
//     before any message that depends on it is sent.
//   - Snapshots and log compaction (automatic by SnapshotThreshold or
//     manual via Node.Compact); lagging followers get an InstallSnapshot.
//   - Membership: single-server changes (AddVoter / AddLearner /
//     RemoveNode), one in flight at a time, applied when committed.
//     AddVoter first adds the node as a learner, waits for it to catch
//     up, then promotes it. TransferLeadership moves the leader.
//
// # Bootstrapping and joining
//
// The initial members all call StartGroup with the same non-empty Peers
// on an empty engine. That writes identical AddVoter entries at the
// start of the log, so the membership is always derivable from the log
// (or a snapshot). A node that joins later calls StartGroup with nil
// Peers: it stays passive until the leader (after AddLearner/AddVoter)
// replicates the log or a snapshot to it. On restart Peers is ignored;
// state is recovered from the engine.
//
// # State machine contract
//
// Apply is called once per committed normal entry, in index order, from
// a single goroutine at a time, while the Node's internal lock is held:
// it must not call back into the same Node. Apply should be fast (it
// delays heartbeats of its group). A state machine is assumed volatile:
// after a restart the last snapshot is restored and the committed log
// suffix is replayed. A durable state machine can implement
// AppliedIndexer to skip restoring/replaying what it already has.
//
// # Proposal outcomes
//
// Propose returns (result, nil) only when the command was committed and
// applied locally. *ErrNotLeader and ErrProposalDropped mean it
// definitely was not and will not be applied under this proposal (safe
// to retry). A context error or ErrStopped is ambiguous: the command may
// still commit. Proposals keep waiting across a leadership loss because
// the entry can still commit under the next leader, so always pass a
// context with a deadline.
package raft
