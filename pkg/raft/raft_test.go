package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/storage"
)

func TestSingleNode(t *testing.T) {
	c := newCluster(t, 1, GroupConfig{})
	l := c.waitLeader()
	for i := 0; i < 10; i++ {
		ctx, cancel := ctxT(5 * time.Second)
		res, err := l.Propose(ctx, []byte(fmt.Sprintf("c%d", i)))
		cancel()
		if err != nil || res.(int) != i+1 {
			t.Fatalf("propose: %v %v", res, err)
		}
	}
	ctx, cancel := ctxT(5 * time.Second)
	defer cancel()
	if err := l.ReadIndex(ctx); err != nil {
		t.Fatal(err)
	}
	c.waitConverged(10)
}

func TestElectionAndReplication(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	l := c.waitLeader()
	for i := 0; i < 20; i++ {
		c.mustPropose(fmt.Sprintf("c%d", i))
	}
	c.waitConverged(20)
	// Everyone agrees on the leader and term, and there is one leader.
	lst := l.Status()
	eventually(t, 5*time.Second, "agreement on leader", func() bool {
		for _, n := range c.running() {
			st := n.Status()
			if st.Leader != lst.NodeID || st.Term != lst.Term {
				return false
			}
			if st.Role == Leader && st.NodeID != lst.NodeID {
				return false
			}
		}
		return true
	})
	if st := l.Status(); len(st.Voters) != 3 || len(st.Match) != 3 {
		t.Fatalf("unexpected status %+v", st)
	}
	// A stable cluster does not churn terms.
	time.Sleep(500 * time.Millisecond)
	if got := l.Status().Term; got != lst.Term {
		t.Fatalf("term changed from %d to %d without faults", lst.Term, got)
	}
}

func TestProposeOnFollower(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	l := c.waitLeader()
	c.mustPropose("x")
	for _, n := range c.running() {
		if n == l {
			continue
		}
		eventually(t, 5*time.Second, "follower learns leader", func() bool { return n.Status().Leader == l.ID() })
		ctx, cancel := ctxT(time.Second)
		_, err := n.Propose(ctx, []byte("nope"))
		hint, ok := IsNotLeader(err)
		if !ok || hint != l.ID() {
			t.Fatalf("want ErrNotLeader{%d}, got %v", l.ID(), err)
		}
		if _, ok := IsNotLeader(n.ReadIndex(ctx)); !ok {
			t.Fatalf("ReadIndex on follower should fail with ErrNotLeader")
		}
		cancel()
	}
	c.waitConverged(1)
}

func TestLeaderCrashAndReelection(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	for i := 0; i < 10; i++ {
		c.mustPropose(fmt.Sprintf("a%d", i))
	}
	old := c.waitLeader()
	oldID, oldTerm := old.ID(), old.Status().Term
	c.stop(oldID)
	l := c.waitLeader()
	if l.ID() == oldID || l.Status().Term <= oldTerm {
		t.Fatalf("no new leader in a new term: %+v", l.Status())
	}
	for i := 0; i < 10; i++ {
		c.mustPropose(fmt.Sprintf("b%d", i))
	}
	c.waitConverged(20)
	// The crashed node comes back and catches up.
	c.start(oldID, nil)
	c.waitConverged(20)
	c.mustPropose("c")
	c.waitConverged(21)
}

func TestLogDivergenceRepair(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	for i := 0; i < 5; i++ {
		c.mustPropose(fmt.Sprintf("a%d", i))
	}
	c.waitConverged(5)
	old := c.waitLeader()
	before := old.Status().LastIndex

	// Cut the leader off and give it entries it can never commit.
	c.net.Isolate(old.ID())
	const k = 5
	errs := make(chan error, k)
	for i := 0; i < k; i++ {
		go func(i int) {
			ctx, cancel := ctxT(20 * time.Second)
			defer cancel()
			_, err := old.Propose(ctx, []byte(fmt.Sprintf("lost%d", i)))
			errs <- err
		}(i)
	}
	eventually(t, 5*time.Second, "uncommitted entries on the old leader", func() bool {
		st := old.Status()
		return st.LastIndex >= before+k && st.Commit <= before
	})

	// The majority moves on.
	var others []uint64
	for _, n := range c.running() {
		if n != old {
			others = append(others, n.ID())
		}
	}
	c.waitLeader(others...)
	for i := 0; i < 8; i++ {
		c.mustPropose(fmt.Sprintf("b%d", i))
	}
	c.waitConverged(13, others...)

	// Heal: the old leader's divergent suffix is replaced.
	c.net.Heal()
	for i := 0; i < k; i++ {
		// The isolated leader steps down (check-quorum or the new term),
		// which fails its uncommitted proposals as ambiguous; if it learns
		// of the new term only via the overwriting append, they are dropped.
		if err := <-errs; !errors.Is(err, ErrProposalDropped) && !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("divergent proposal: want ErrProposalDropped or ErrLeadershipLost, got %v", err)
		}
	}
	got := c.waitConverged(13)
	for _, cmd := range got {
		if len(cmd) >= 4 && cmd[:4] == "lost" {
			t.Fatalf("uncommitted entry %q survived", cmd)
		}
	}
}

func TestMinorityLeaderCannotCommit(t *testing.T) {
	c := newCluster(t, 5, GroupConfig{})
	c.mustPropose("a")
	c.waitConverged(1)
	old := c.waitLeader()
	// Minority: the leader and one follower.
	minority := []uint64{old.ID()}
	var majority []uint64
	for _, n := range c.running() {
		if n == old {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, n.ID())
		} else {
			majority = append(majority, n.ID())
		}
	}
	c.net.Partition(minority, majority)

	ctx, cancel := ctxT(700 * time.Millisecond)
	_, err := old.Propose(ctx, []byte("minority"))
	cancel()
	if err == nil {
		t.Fatal("minority leader committed an entry")
	}
	// Check-quorum makes it step down, and it cannot serve reads.
	eventually(t, 5*time.Second, "minority leader steps down", func() bool { return !old.IsLeader() })
	ctx, cancel = ctxT(300 * time.Millisecond)
	if err := old.ReadIndex(ctx); err == nil {
		t.Fatal("minority node served a linearizable read")
	}
	cancel()
	for _, id := range minority {
		if got := c.sm(id).list(); len(got) != 1 {
			t.Fatalf("minority node %d applied %v", id, got)
		}
	}

	l := c.waitLeader(majority...)
	for i := 0; i < 5; i++ {
		ctx, cancel := ctxT(5 * time.Second)
		if _, err := l.Propose(ctx, []byte(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("majority propose: %v", err)
		}
		cancel()
	}
	c.net.Heal()
	got := c.waitConverged(6)
	for _, cmd := range got {
		if cmd == "minority" {
			t.Fatal("minority entry was committed")
		}
	}
}

func TestSnapshotInstall(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{SnapshotThreshold: 20, SnapshotTrailing: 5})
	l := c.waitLeader()
	var slow uint64
	for _, n := range c.running() {
		if n != l {
			slow = n.ID()
			break
		}
	}
	c.mustPropose("first")
	c.waitConverged(1)
	c.net.Isolate(slow)
	for i := 0; i < 100; i++ {
		c.mustPropose(fmt.Sprintf("c%d", i))
	}
	l = c.waitLeader()
	if st := l.Status(); st.SnapIndex == 0 || st.FirstIndex <= 20 {
		t.Fatalf("leader did not compact: %+v", st)
	}
	if st := c.node(slow).Status(); st.SnapIndex != 0 {
		t.Fatalf("isolated node should have no snapshot yet: %+v", st)
	}
	c.net.Heal()
	c.waitConverged(101)
	st := c.node(slow).Status()
	if st.SnapIndex == 0 || st.FirstIndex <= 20 {
		t.Fatalf("slow follower was not caught up by snapshot: %+v", st)
	}
	// It keeps replicating normally afterwards, and survives a restart
	// (snapshot restore + log replay).
	c.mustPropose("after")
	c.waitConverged(102)
	c.stop(slow)
	c.start(slow, nil)
	c.waitConverged(102)
}

func TestRestartRecoversState(t *testing.T) {
	for _, threshold := range []uint64{0, 16} {
		t.Run(fmt.Sprintf("snapshotThreshold=%d", threshold), func(t *testing.T) {
			c := newCluster(t, 3, GroupConfig{SnapshotThreshold: threshold})
			for i := 0; i < 50; i++ {
				c.mustPropose(fmt.Sprintf("c%d", i))
			}
			want := c.waitConverged(50)
			term := c.waitLeader().Status().Term
			for id := uint64(1); id <= 3; id++ {
				c.stop(id)
			}
			for id := uint64(1); id <= 3; id++ {
				n := c.start(id, nil)
				st := n.Status()
				if st.Term < term {
					t.Fatalf("node %d lost its term: %d < %d", id, st.Term, term)
				}
				if len(st.Voters) != 3 {
					t.Fatalf("node %d lost its membership: %+v", id, st)
				}
			}
			// Everything committed before the restart is recovered
			// (possibly only once the new leader re-commits the tail).
			got := c.waitConverged(50)
			if !equalStrings(want, got) {
				t.Fatalf("state changed across restart")
			}
			if l := c.waitLeader(); l.Status().Term <= term {
				t.Fatalf("expected a new term after full restart")
			}
			c.mustPropose("after")
			c.waitConverged(51)
		})
	}
}

func TestVotePersistence(t *testing.T) {
	// A restarted node must remember its term and vote.
	c := newCluster(t, 3, GroupConfig{})
	l := c.waitLeader()
	st := l.Status()
	c.stop(l.ID())
	eng := c.engines[l.ID()]
	loaded, err := newLogStore(eng, testGroup).load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.hs.term != st.Term || loaded.hs.vote != l.ID() {
		t.Fatalf("hard state on disk %+v, want term %d vote %d", loaded.hs, st.Term, l.ID())
	}
	if uint64(len(loaded.ents)) != st.LastIndex {
		t.Fatalf("log on disk has %d entries, want %d", len(loaded.ents), st.LastIndex)
	}
}

func TestMembershipChange(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{SnapshotThreshold: 30})
	for i := 0; i < 40; i++ { // enough to force a snapshot for joiners
		c.mustPropose(fmt.Sprintf("a%d", i))
	}
	total := 40

	// Grow 3 -> 5. Joiners start empty with nil peers.
	for _, id := range []uint64{4, 5} {
		c.start(id, nil)
		eventually(t, 15*time.Second, "add voter", func() bool {
			l := c.leader()
			if l == nil {
				return false
			}
			ctx, cancel := ctxT(5 * time.Second)
			defer cancel()
			return l.AddVoter(ctx, id) == nil
		})
		c.mustPropose(fmt.Sprintf("joined%d", id))
		total++
	}
	c.waitConverged(total)
	for _, n := range c.running() {
		n := n
		eventually(t, 5*time.Second, "5 voters everywhere", func() bool {
			st := n.Status()
			return len(st.Voters) == 5 && len(st.Learners) == 0
		})
	}

	// Learner: replicated to, but not a voter.
	c.start(6, nil)
	l := c.waitLeader()
	ctx, cancel := ctxT(5 * time.Second)
	if err := l.AddLearner(ctx, 6); err != nil {
		t.Fatal(err)
	}
	cancel()
	c.waitConverged(total)
	if st := c.node(6).Status(); len(st.Voters) != 5 || !contains(st.Learners, 6) {
		t.Fatalf("learner status %+v", st)
	}

	// Remove a follower, then the leader itself.
	l = c.waitLeader()
	var victim uint64
	for _, id := range l.Status().Voters {
		if id != l.ID() {
			victim = id
			break
		}
	}
	ctx, cancel = ctxT(5 * time.Second)
	if err := l.RemoveNode(ctx, victim); err != nil {
		t.Fatal(err)
	}
	cancel()
	c.stop(victim)
	c.mustPropose("after-remove")
	total++

	l = c.waitLeader()
	oldLeader := l.ID()
	ctx, cancel = ctxT(5 * time.Second)
	if err := l.RemoveNode(ctx, oldLeader); err != nil {
		t.Fatal(err)
	}
	cancel()
	eventually(t, 10*time.Second, "new leader after self-removal", func() bool {
		nl := c.leader()
		return nl != nil && nl.ID() != oldLeader
	})
	c.stop(oldLeader)
	c.mustPropose("after-leader-remove")
	total++
	c.waitConverged(total)
	st := c.waitLeader().Status()
	if len(st.Voters) != 3 || contains(st.Voters, victim) || contains(st.Voters, oldLeader) {
		t.Fatalf("final membership %+v", st)
	}

	// Cannot shrink below one voter.
	if err := (&Node{conf: Membership{Voters: []uint64{1}}}).validateConf(ConfChange{Op: ConfRemoveNode, NodeID: 1}); !errors.Is(err, ErrInvalidConfChange) {
		t.Fatalf("removing last voter: %v", err)
	}
}

func TestLeadershipTransfer(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	for i := 0; i < 5; i++ {
		c.mustPropose(fmt.Sprintf("c%d", i))
	}
	for round := 0; round < 3; round++ {
		l := c.waitLeader()
		target := l.ID()%3 + 1
		ctx, cancel := ctxT(5 * time.Second)
		if err := l.TransferLeadership(ctx, target); err != nil {
			t.Fatalf("transfer %d -> %d: %v", l.ID(), target, err)
		}
		cancel()
		nl := c.waitLeader()
		if nl.ID() != target {
			t.Fatalf("leader is %d, want %d", nl.ID(), target)
		}
		c.mustPropose(fmt.Sprintf("t%d", round))
	}
	c.waitConverged(8)

	// Transfer to an unreachable node aborts and the leader keeps going.
	l := c.waitLeader()
	target := l.ID()%3 + 1
	c.net.Isolate(target)
	ctx, cancel := ctxT(5 * time.Second)
	defer cancel()
	if err := l.TransferLeadership(ctx, target); !errors.Is(err, ErrTransferFailed) {
		t.Fatalf("want ErrTransferFailed, got %v", err)
	}
	c.net.Heal()
	c.mustPropose("still-works")
	c.waitConverged(9)
}

func TestReadIndex(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	l := c.waitLeader()
	// Reads interleaved with writes always observe the completed writes.
	for i := 0; i < 20; i++ {
		c.mustPropose(fmt.Sprintf("c%d", i))
		l = c.waitLeader()
		ctx, cancel := ctxT(5 * time.Second)
		if err := l.ReadIndex(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		if got := len(c.sm(l.ID()).list()); got < i+1 {
			t.Fatalf("read after write %d saw only %d commands", i, got)
		}
	}
	// With lossy links it still completes (heartbeats are retried).
	c.net.SetDropRate(0.3)
	for i := 0; i < 5; i++ {
		eventually(t, 10*time.Second, "read under loss", func() bool {
			ll := c.leader()
			if ll == nil {
				return false
			}
			ctx, cancel := ctxT(2 * time.Second)
			defer cancel()
			return ll.ReadIndex(ctx) == nil
		})
	}
	c.net.SetDropRate(0)
}

func TestMultiGroup(t *testing.T) {
	const groups = 16
	net := NewMemNetwork()
	defer net.Close()
	peers := []uint64{1, 2, 3}
	hosts := map[uint64]*Host{}
	sms := map[uint64]map[uint64]*testSM{}
	for _, id := range peers {
		h, err := NewHost(HostConfig{NodeID: id, Engine: storage.NewMemEngine(), Transport: net.Transport(id), TickInterval: testTick})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Stop()
		hosts[id] = h
		sms[id] = map[uint64]*testSM{}
		for g := uint64(1); g <= groups; g++ {
			sm := &testSM{}
			sms[id][g] = sm
			if _, err := h.StartGroup(GroupConfig{GroupID: g, Peers: peers, StateMachine: sm}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := h.StartGroup(GroupConfig{GroupID: 1, Peers: peers, StateMachine: &testSM{}}); !errors.Is(err, ErrGroupExists) {
			t.Fatalf("want ErrGroupExists, got %v", err)
		}
	}
	// Each group elects independently; proposals go to the right group.
	var wg sync.WaitGroup
	for g := uint64(1); g <= groups; g++ {
		wg.Add(1)
		go func(g uint64) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				cmd := fmt.Sprintf("g%d-%d", g, i)
				deadline := time.Now().Add(15 * time.Second)
				for {
					if time.Now().After(deadline) {
						t.Errorf("group %d: could not propose", g)
						return
					}
					var err error = &ErrNotLeader{}
					for _, id := range peers {
						if n := hosts[id].Group(g); n.IsLeader() {
							ctx, cancel := ctxT(5 * time.Second)
							_, err = n.Propose(ctx, []byte(cmd))
							cancel()
							break
						}
					}
					if err == nil {
						break
					}
					if _, ok := IsNotLeader(err); !ok && !errors.Is(err, ErrProposalDropped) {
						t.Errorf("group %d: %v", g, err)
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}(g)
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	eventually(t, 10*time.Second, "all groups converge", func() bool {
		for g := uint64(1); g <= groups; g++ {
			for _, id := range peers {
				l := sms[id][g].list()
				if len(l) != 5 {
					return false
				}
				for i, cmd := range l {
					if cmd != fmt.Sprintf("g%d-%d", g, i) {
						t.Fatalf("group %d node %d: wrong command %q at %d", g, id, cmd, i)
					}
				}
			}
		}
		return true
	})
	if got := len(hosts[1].Groups()); got != groups {
		t.Fatalf("host has %d groups", got)
	}
}

// TestRandomizedPartitions hammers a 5-node group with concurrent
// proposals while a nemesis isolates, partitions, restarts and heals
// nodes over lossy links. Invariants checked:
//   - at every moment all applied command lists are prefixes of one another;
//   - every acknowledged proposal is in the final log, at the position
//     Propose returned, exactly once;
//   - nothing is applied twice.
func TestRandomizedPartitions(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	const nodes = 5
	c := newCluster(t, nodes, GroupConfig{SnapshotThreshold: 40, SnapshotTrailing: 10})
	c.waitLeader()
	c.net.SetDropRate(0.02)

	var (
		stop    atomic.Bool
		wg      sync.WaitGroup
		ackedMu sync.Mutex
		acked   = map[string]int{} // cmd -> position returned by Propose
		tried   atomic.Int64
	)
	// Clients.
	for cl := 0; cl < 4; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed + int64(cl) + 1))
			for i := 0; !stop.Load(); i++ {
				cmd := fmt.Sprintf("c%d-%d", cl, i)
				var n *Node
				for _, cand := range c.running() {
					if cand.IsLeader() {
						n = cand
						break
					}
				}
				if n == nil {
					if rs := c.running(); len(rs) > 0 {
						n = rs[r.Intn(len(rs))]
					} else {
						continue
					}
				}
				tried.Add(1)
				ctx, cancel := ctxT(400 * time.Millisecond)
				res, err := n.Propose(ctx, []byte(cmd))
				cancel()
				if err == nil {
					ackedMu.Lock()
					acked[cmd] = res.(int)
					ackedMu.Unlock()
				} else {
					time.Sleep(time.Duration(r.Intn(5)) * time.Millisecond)
				}
			}
		}(cl)
	}
	// Prefix-consistency checker.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			var lists [][]string
			c.mu.Lock()
			for _, sm := range c.sms {
				lists = append(lists, sm.list())
			}
			c.mu.Unlock()
			for i := range lists {
				for j := i + 1; j < len(lists); j++ {
					if !isPrefix(lists[i], lists[j]) {
						t.Errorf("applied logs are not prefix-consistent")
						stop.Store(true)
						return
					}
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	// Nemesis.
	deadline := time.Now().Add(6 * time.Second)
	down := uint64(0)
	for time.Now().Before(deadline) && !stop.Load() {
		switch rng.Intn(6) {
		case 0:
			c.net.Heal()
		case 1:
			c.net.Heal()
			c.net.Isolate(uint64(rng.Intn(nodes) + 1))
		case 2:
			c.net.Heal()
			perm := rng.Perm(nodes)
			cut := 1 + rng.Intn(nodes-1)
			var a, b []uint64
			for i, p := range perm {
				if i < cut {
					a = append(a, uint64(p+1))
				} else {
					b = append(b, uint64(p+1))
				}
			}
			c.net.Partition(a, b)
		case 3:
			// One-directional link failure.
			c.net.Block(uint64(rng.Intn(nodes)+1), uint64(rng.Intn(nodes)+1))
		case 4:
			if down == 0 {
				down = uint64(rng.Intn(nodes) + 1)
				c.stop(down)
			}
		case 5:
			if down != 0 {
				c.start(down, nil)
				down = 0
			}
		}
		time.Sleep(time.Duration(100+rng.Intn(300)) * time.Millisecond)
	}
	c.net.Heal()
	c.net.SetDropRate(0)
	if down != 0 {
		c.start(down, nil)
	}
	// Let clients make progress on the healed cluster, then stop them.
	c.waitLeader()
	time.Sleep(300 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	if t.Failed() {
		return
	}

	// Converge: a final barrier command reaches everyone.
	c.mustPropose("final")
	var final []string
	eventually(t, 20*time.Second, "convergence after heal", func() bool {
		final = nil
		for _, n := range c.running() {
			l := c.sm(n.ID()).list()
			if len(l) == 0 || l[len(l)-1] != "final" {
				return false
			}
			if final == nil {
				final = l
			} else if !equalStrings(final, l) {
				return false
			}
		}
		return len(c.running()) == nodes
	})
	c.checkSMs()

	pos := map[string]int{}
	for i, cmd := range final {
		if _, dup := pos[cmd]; dup {
			t.Fatalf("command %q applied twice", cmd)
		}
		pos[cmd] = i + 1
	}
	for cmd, at := range acked {
		if pos[cmd] != at {
			t.Fatalf("acknowledged command %q: Propose said position %d, final log has it at %d (0 = lost)", cmd, at, pos[cmd])
		}
	}
	st := c.waitLeader().Status()
	t.Logf("proposals tried=%d acked=%d applied=%d; final term=%d firstIndex=%d lastIndex=%d", tried.Load(), len(acked), len(final)-1, st.Term, st.FirstIndex, st.LastIndex)
	if len(acked) < 20 {
		t.Fatalf("too little progress: only %d acknowledged proposals", len(acked))
	}
}

// durableSM survives "restarts" (the test reuses the object) and
// reports its applied index, so nothing may be applied twice.
type durableSM struct{ testSM }

func (d *durableSM) AppliedIndex() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.last
}

func (d *durableSM) Restore([]byte) error {
	return errors.New("durable state machine must not be restored from an older snapshot")
}

func TestDurableStateMachineSkipsReplay(t *testing.T) {
	net := NewMemNetwork()
	defer net.Close()
	eng := storage.NewMemEngine()
	sm := &durableSM{}
	start := func() (*Host, *Node) {
		h, err := NewHost(HostConfig{NodeID: 1, Engine: eng, Transport: net.Transport(1), TickInterval: testTick})
		if err != nil {
			t.Fatal(err)
		}
		n, err := h.StartGroup(GroupConfig{GroupID: 9, Peers: []uint64{1}, StateMachine: sm, SnapshotThreshold: 8})
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, 5*time.Second, "leader", n.IsLeader)
		return h, n
	}
	h, n := start()
	for i := 0; i < 30; i++ {
		ctx, cancel := ctxT(5 * time.Second)
		if _, err := n.Propose(ctx, []byte(fmt.Sprintf("c%d", i))); err != nil {
			t.Fatal(err)
		}
		cancel()
	}
	h.Stop()
	h, n = start()
	defer h.Stop()
	ctx, cancel := ctxT(5 * time.Second)
	defer cancel()
	if _, err := n.Propose(ctx, []byte("after")); err != nil {
		t.Fatal(err)
	}
	if got := sm.list(); len(got) != 31 || got[30] != "after" {
		t.Fatalf("commands re-applied or lost across restart: %d %v", len(got), got)
	}
	if sm.badness != nil {
		t.Fatal(sm.badness)
	}
}

func TestStopUnblocksCallers(t *testing.T) {
	c := newCluster(t, 3, GroupConfig{})
	l := c.waitLeader()
	c.net.Isolate(l.ID())
	errc := make(chan error, 1)
	go func() {
		_, err := l.Propose(context.Background(), []byte("x"))
		errc <- err
	}()
	time.Sleep(50 * time.Millisecond)
	c.stop(l.ID())
	select {
	case err := <-errc:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("want ErrStopped, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Propose still blocked after Stop")
	}
}
