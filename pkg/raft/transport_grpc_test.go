package raft

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/rpc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// TestGRPCTransport runs a 3-node group over real gRPC (gob codec) and
// partitions the leader with the rpc.FaultTable.
func TestGRPCTransport(t *testing.T) {
	ids := []uint64{1, 2, 3}
	type nodeEnv struct {
		faults *rpc.FaultTable
		srv    *rpc.Server
		peers  *rpc.Peers
		tr     *GRPCTransport
		host   *Host
		node   *Node
		sm     *testSM
	}
	envs := map[uint64]*nodeEnv{}
	addrs := map[uint64]string{}
	for _, id := range ids {
		e := &nodeEnv{faults: rpc.NewFaultTable(), sm: &testSM{}}
		e.srv = rpc.NewServer(id, e.faults)
		e.peers = rpc.NewPeers(id, e.faults)
		e.tr = NewGRPCTransport(e.srv, e.peers)
		addr, err := e.srv.Start("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[id] = addr
		envs[id] = e
	}
	for _, id := range ids {
		e := envs[id]
		for pid, addr := range addrs {
			e.peers.SetAddr(pid, addr)
		}
		h, err := NewHost(HostConfig{NodeID: id, Engine: storage.NewMemEngine(), Transport: e.tr, TickInterval: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		e.host = h
		if e.node, err = h.StartGroup(GroupConfig{GroupID: 1, Peers: ids, StateMachine: e.sm}); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, e := range envs {
			e.host.Stop()
			e.tr.Close()
			e.peers.Close()
			e.srv.Stop()
		}
	}()

	leader := func(exclude uint64) *nodeEnv {
		for id, e := range envs {
			if id == exclude || !e.node.IsLeader() {
				continue
			}
			ctx, cancel := ctxT(time.Second)
			err := e.node.ReadIndex(ctx)
			cancel()
			if err == nil {
				return e
			}
		}
		return nil
	}
	propose := func(cmd string, exclude uint64) {
		t.Helper()
		eventually(t, 20*time.Second, "propose "+cmd, func() bool {
			l := leader(exclude)
			if l == nil {
				return false
			}
			ctx, cancel := ctxT(5 * time.Second)
			defer cancel()
			_, err := l.node.Propose(ctx, []byte(cmd))
			if err == nil {
				return true
			}
			if _, ok := IsNotLeader(err); !ok && !errors.Is(err, ErrProposalDropped) {
				t.Fatalf("propose: %v", err)
			}
			return false
		})
	}
	converged := func(n int, exclude uint64) {
		t.Helper()
		eventually(t, 20*time.Second, fmt.Sprintf("%d commands applied", n), func() bool {
			for id, e := range envs {
				if id != exclude && len(e.sm.list()) != n {
					return false
				}
			}
			return true
		})
	}

	for i := 0; i < 10; i++ {
		propose(fmt.Sprintf("a%d", i), 0)
	}
	converged(10, 0)

	// Partition the leader away on every node's fault table, as the
	// chaos harness would.
	var old *nodeEnv
	eventually(t, 10*time.Second, "leader", func() bool { old = leader(0); return old != nil })
	oldID := old.node.ID()
	for _, e := range envs {
		e.faults.Isolate(oldID)
	}
	for i := 0; i < 5; i++ {
		propose(fmt.Sprintf("b%d", i), oldID)
	}
	converged(15, oldID)
	if got := len(old.sm.list()); got != 10 {
		t.Fatalf("isolated node applied %d commands, want 10", got)
	}
	for _, e := range envs {
		e.faults.Heal()
	}
	converged(15, 0)
	ref := envs[1].sm.list()
	for _, e := range envs {
		if !equalStrings(ref, e.sm.list()) {
			t.Fatal("state machines diverged")
		}
	}
}
