package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/storage"
)

const (
	testGroup = 1
	testTick  = 10 * time.Millisecond
)

// testSM keeps the full ordered list of applied commands, so two
// replicas can be compared for prefix consistency even across snapshots.
type testSM struct {
	mu      sync.Mutex
	cmds    []string
	last    uint64
	badness error
}

func (s *testSM) Apply(index uint64, cmd []byte) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.last {
		s.badness = fmt.Errorf("apply index went backwards: %d after %d", index, s.last)
	}
	s.last = index
	s.cmds = append(s.cmds, string(cmd))
	return len(s.cmds) // position of the command, 1-based
}

type smSnap struct {
	Cmds []string
	Last uint64
}

func (s *testSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(smSnap{s.cmds, s.last})
	return buf.Bytes(), err
}

func (s *testSM) Restore(b []byte) error {
	var sn smSnap
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&sn); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmds, s.last = sn.Cmds, sn.Last
	return nil
}

func (s *testSM) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cmds...)
}

type cluster struct {
	t       testing.TB
	net     *MemNetwork
	mu      sync.Mutex
	engines map[uint64]*storage.MemEngine
	hosts   map[uint64]*Host
	nodes   map[uint64]*Node
	sms     map[uint64]*testSM
	gcfg    GroupConfig // template
}

func newCluster(t testing.TB, n int, gcfg GroupConfig) *cluster {
	c := &cluster{
		t: t, net: NewMemNetwork(),
		engines: map[uint64]*storage.MemEngine{},
		hosts:   map[uint64]*Host{}, nodes: map[uint64]*Node{}, sms: map[uint64]*testSM{},
		gcfg: gcfg,
	}
	var peers []uint64
	for i := 1; i <= n; i++ {
		peers = append(peers, uint64(i))
	}
	for _, id := range peers {
		c.start(id, peers)
	}
	t.Cleanup(c.close)
	return c
}

func (c *cluster) close() {
	c.mu.Lock()
	hosts := c.hosts
	c.hosts = map[uint64]*Host{}
	c.mu.Unlock()
	for _, h := range hosts {
		h.Stop()
	}
	c.net.Close()
}

// start (re)starts node id on its engine. peers is only used on first boot.
func (c *cluster) start(id uint64, peers []uint64) *Node {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	eng := c.engines[id]
	if eng == nil {
		eng = storage.NewMemEngine()
		c.engines[id] = eng
	}
	h, err := NewHost(HostConfig{NodeID: id, Engine: eng, Transport: c.net.Transport(id), TickInterval: testTick, ElectionTicks: 10, HeartbeatTicks: 2})
	if err != nil {
		c.t.Fatal(err)
	}
	cfg := c.gcfg
	cfg.GroupID = testGroup
	cfg.Peers = peers
	sm := &testSM{}
	cfg.StateMachine = sm
	n, err := h.StartGroup(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.hosts[id], c.nodes[id], c.sms[id] = h, n, sm
	return n
}

func (c *cluster) stop(id uint64) {
	c.mu.Lock()
	h := c.hosts[id]
	delete(c.hosts, id)
	delete(c.nodes, id)
	c.mu.Unlock()
	if h != nil {
		h.Stop()
	}
}

func (c *cluster) node(id uint64) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) sm(id uint64) *testSM {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sms[id]
}

func (c *cluster) running() []*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*Node
	for _, n := range c.nodes {
		out = append(out, n)
	}
	return out
}

func eventually(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// leader returns a node that is leader and can prove it with a
// ReadIndex round, restricted to ids if given.
func (c *cluster) leader(ids ...uint64) *Node {
	for _, n := range c.running() {
		if len(ids) > 0 && !contains(ids, n.ID()) {
			continue
		}
		if !n.IsLeader() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		err := n.ReadIndex(ctx)
		cancel()
		if err == nil {
			return n
		}
	}
	return nil
}

func (c *cluster) waitLeader(ids ...uint64) *Node {
	c.t.Helper()
	var l *Node
	eventually(c.t, 15*time.Second, "a leader", func() bool {
		l = c.leader(ids...)
		return l != nil
	})
	return l
}

// mustPropose proposes through whoever is leader, retrying on
// leadership errors only (which are unambiguous), so the command is
// applied exactly once.
func (c *cluster) mustPropose(cmd string) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		l := c.leader()
		if l == nil {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := l.Propose(ctx, []byte(cmd))
		cancel()
		if err == nil {
			return
		}
		if _, ok := IsNotLeader(err); ok || errors.Is(err, ErrProposalDropped) {
			continue
		}
		c.t.Fatalf("propose %q: %v", cmd, err)
	}
	c.t.Fatalf("propose %q: no leader", cmd)
}

// waitConverged waits until the given nodes (default: all running) have
// applied exactly the same n commands, and returns them.
func (c *cluster) waitConverged(n int, ids ...uint64) []string {
	c.t.Helper()
	var ref []string
	eventually(c.t, 20*time.Second, fmt.Sprintf("%d applied commands everywhere", n), func() bool {
		ref = nil
		for _, nd := range c.running() {
			if len(ids) > 0 && !contains(ids, nd.ID()) {
				continue
			}
			l := c.sm(nd.ID()).list()
			if len(l) != n {
				return false
			}
			if ref == nil {
				ref = l
			} else if !equalStrings(ref, l) {
				c.t.Fatalf("state machines diverged:\n%v\n%v", ref, l)
			}
		}
		return ref != nil || n == 0
	})
	c.checkSMs()
	return ref
}

func (c *cluster) checkSMs() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, sm := range c.sms {
		sm.mu.Lock()
		err := sm.badness
		sm.mu.Unlock()
		if err != nil {
			c.t.Fatalf("node %d: %v", id, err)
		}
	}
	for id, n := range c.nodes {
		if st := n.Status(); st.Err != nil {
			c.t.Fatalf("node %d halted: %v", id, st.Err)
		}
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func isPrefix(a, b []string) bool {
	if len(a) > len(b) {
		a, b = b, a
	}
	return equalStrings(a, b[:len(a)])
}

func ctxT(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}
