package kv

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/raft"
	"github.com/Otheneus/distsql/pkg/storage"
)

// Dialer sends KV RPCs to other nodes (and to the local node).
type Dialer interface {
	// Send delivers ba to node `to`. A non-nil error means the request
	// could not be delivered or its outcome is unknown.
	Send(ctx context.Context, to NodeID, ba *BatchRequest) (*BatchResponse, error)
	// Nodes lists the node IDs currently known.
	Nodes() []NodeID
}

// Config configures a Node. Zero durations get production-ish defaults;
// tests use much smaller values (see kvtest).
type Config struct {
	NodeID        NodeID
	Engine        storage.Engine
	Clock         *hlc.Clock // nil: wall clock with hlc.DefaultMaxOffset
	RaftTransport raft.Transport
	Dialer        Dialer

	RaftTickInterval   time.Duration // 50ms
	RaftElectionTicks  int           // 10
	RaftHeartbeatTicks int           // 2
	RaftLogMaxEntries  uint64        // compact a replica's log beyond this (4096)

	ReplicationFactor int   // 3
	RangeMaxBytes     int64 // split threshold (64 MiB)

	TxnHeartbeatInterval time.Duration // 1s
	TxnExpiration        time.Duration // 5s: pending txn without heartbeat can be aborted
	PushWoundDelay       time.Duration // 50ms: wait before a higher-priority writer aborts a blocker

	GossipInterval   time.Duration // 1s
	StoreDeadTimeout time.Duration // 30s without gossip: replicas get replaced
	ScanInterval     time.Duration // 1s: lease / log / replica GC scanner
	AdminInterval    time.Duration // 1s: split and rebalance queues
	ReplicaGCGrace   time.Duration // 10s
	ProposeTimeout   time.Duration // 10s
	RequestTimeout   time.Duration // 30s: applied to client ops without a deadline

	DisableSplits    bool
	DisableRebalance bool
	// SyncIntentResolution makes Commit/Rollback wait until the txn's
	// intents are resolved (default: resolved in the background).
	SyncIntentResolution bool
}

func (c *Config) setDefaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.RaftTickInterval, 50*time.Millisecond)
	def(&c.TxnHeartbeatInterval, time.Second)
	def(&c.TxnExpiration, 5*time.Second)
	def(&c.PushWoundDelay, 50*time.Millisecond)
	def(&c.GossipInterval, time.Second)
	def(&c.StoreDeadTimeout, 30*time.Second)
	def(&c.ScanInterval, time.Second)
	def(&c.AdminInterval, time.Second)
	def(&c.ReplicaGCGrace, 10*time.Second)
	def(&c.ProposeTimeout, 10*time.Second)
	def(&c.RequestTimeout, 30*time.Second)
	if c.RaftElectionTicks <= 0 {
		c.RaftElectionTicks = 10
	}
	if c.RaftHeartbeatTicks <= 0 {
		c.RaftHeartbeatTicks = 2
	}
	if c.RaftLogMaxEntries == 0 {
		c.RaftLogMaxEntries = 4096
	}
	if c.ReplicationFactor <= 0 {
		c.ReplicationFactor = 3
	}
	if c.RangeMaxBytes <= 0 {
		c.RangeMaxBytes = 64 << 20
	}
}

type peerInfo struct {
	seen   time.Time
	ranges int
	leases int
}

// Node is one KV server: clock, engine, Raft host, store, plus the
// client side (DistSender, transaction coordinator) used by the SQL
// layer on this node.
type Node struct {
	cfg   Config
	clock *hlc.Clock
	store *Store
	ds    *DistSender
	db    *DB

	ctx     context.Context
	cancel  context.CancelFunc
	stopc   chan struct{}
	started time.Time
	wg      sync.WaitGroup

	mu    sync.Mutex
	peers map[NodeID]peerInfo
	// AddrHook, if set, receives peer addresses learned through gossip.
	addrs map[NodeID]string
}

// NewNode creates a node on cfg.Engine. Call Start to open the store.
func NewNode(cfg Config) (*Node, error) {
	if cfg.NodeID == 0 || cfg.Engine == nil || cfg.RaftTransport == nil || cfg.Dialer == nil {
		return nil, errors.New("kv: Config needs NodeID, Engine, RaftTransport and Dialer")
	}
	cfg.setDefaults()
	if cfg.Clock == nil {
		cfg.Clock = hlc.NewClock(nil, hlc.DefaultMaxOffset)
	}
	n := &Node{cfg: cfg, clock: cfg.Clock, stopc: make(chan struct{}), peers: map[NodeID]peerInfo{}, addrs: map[NodeID]string{}}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.store = newStore(n)
	n.ds = newDistSender(n)
	n.db = &DB{node: n, ds: n.ds, clock: n.clock, cfg: &n.cfg}
	return n, nil
}

// Start starts Raft and loads the replicas found on the engine.
func (n *Node) Start() error {
	host, err := raft.NewHost(raft.HostConfig{
		NodeID: n.cfg.NodeID, Engine: n.cfg.Engine, Transport: n.cfg.RaftTransport,
		TickInterval: n.cfg.RaftTickInterval, ElectionTicks: n.cfg.RaftElectionTicks,
		HeartbeatTicks: n.cfg.RaftHeartbeatTicks, OnUnknownGroup: n.store.onUnknownGroup,
	})
	if err != nil {
		return err
	}
	n.store.host = host
	n.started = time.Now()
	if err := n.store.start(); err != nil {
		host.Stop()
		return err
	}
	n.wg.Add(1)
	go n.gossipLoop()
	return nil
}

// Stop halts the node. The engine is left open (and can be reused by a
// new Node: a restart).
func (n *Node) Stop() {
	n.mu.Lock()
	select {
	case <-n.stopc:
		n.mu.Unlock()
		return
	default:
	}
	n.store.stopped.Store(true)
	close(n.stopc)
	n.mu.Unlock()
	n.cancel()
	if n.store.host != nil {
		n.store.host.Stop()
	}
	n.wg.Wait()
	n.store.wg.Wait()
	n.db.wg.Wait()
}

func (n *Node) ID() NodeID        { return n.cfg.NodeID }
func (n *Node) Clock() *hlc.Clock { return n.clock }
func (n *Node) Store() *Store     { return n.store }

// DB returns the transactional client of this node (a kvapi.DB).
func (n *Node) DB() *DB { return n.db }

func (n *Node) stopping() bool {
	select {
	case <-n.stopc:
		return true
	default:
		return false
	}
}

// HandleBatch is the server entry point for KV RPCs.
func (n *Node) HandleBatch(ctx context.Context, ba *BatchRequest) *BatchResponse {
	if n.stopping() || n.store.host == nil {
		return errResp(newError(ErrUnavailable, "n%d is stopped", n.cfg.NodeID))
	}
	if ba.Gossip != nil {
		n.handleGossip(ba.Gossip)
		return &BatchResponse{Now: n.clock.Now()}
	}
	// HLC propagation. A timestamp too far ahead of our clock means
	// clocks are out of spec: refuse rather than corrupt ordering.
	remote := ba.Now.Forward(ba.Timestamp)
	if ba.Txn != nil {
		remote = remote.Forward(ba.Txn.WriteTimestamp)
	}
	if err := n.clock.Update(remote); err != nil {
		return errResp(newError(ErrGeneric, "%v", err))
	}
	br := n.store.Send(ctx, ba)
	br.Now = n.clock.Now()
	return br
}

func (n *Node) handleGossip(g *GossipInfo) {
	n.mu.Lock()
	n.peers[g.NodeID] = peerInfo{seen: time.Now(), ranges: g.Ranges, leases: g.Leases}
	var hook func(NodeID, string)
	if ah, ok := n.cfg.Dialer.(interface{ SetAddr(NodeID, string) }); ok {
		hook = ah.SetAddr
	}
	n.mu.Unlock()
	if hook != nil {
		for id, a := range g.Addrs {
			if id != n.cfg.NodeID {
				hook(id, a)
			}
		}
	}
}

func (n *Node) gossipLoop() {
	defer n.wg.Done()
	tk := time.NewTicker(n.cfg.GossipInterval)
	defer tk.Stop()
	for {
		ranges, leases := n.store.counts()
		info := &GossipInfo{NodeID: n.cfg.NodeID, Ranges: ranges, Leases: leases}
		if ap, ok := n.cfg.Dialer.(interface{ Addrs() map[NodeID]string }); ok {
			info.Addrs = ap.Addrs()
		}
		for _, id := range n.cfg.Dialer.Nodes() {
			if id == n.cfg.NodeID {
				continue
			}
			go func(id NodeID) {
				ctx, cancel := context.WithTimeout(n.ctx, n.cfg.GossipInterval)
				defer cancel()
				_, _ = n.cfg.Dialer.Send(ctx, id, &BatchRequest{Gossip: info, From: n.cfg.NodeID})
			}(id)
		}
		select {
		case <-n.stopc:
			return
		case <-tk.C:
		}
	}
}

// storeStatus is the allocator's view of a node.
type storeStatus struct {
	id     NodeID
	live   bool // heard from recently
	dead   bool // silent for StoreDeadTimeout: its replicas should be replaced
	ranges int
	leases int
}

func (n *Node) storeStatuses() map[NodeID]storeStatus {
	out := map[NodeID]storeStatus{}
	ranges, leases := n.store.counts()
	out[n.cfg.NodeID] = storeStatus{id: n.cfg.NodeID, live: true, ranges: ranges, leases: leases}
	now := time.Now()
	n.mu.Lock()
	defer n.mu.Unlock()
	ids := n.cfg.Dialer.Nodes()
	for id := range n.peers {
		if !contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, id := range ids {
		if id == n.cfg.NodeID {
			continue
		}
		p, ok := n.peers[id]
		st := storeStatus{id: id, ranges: p.ranges, leases: p.leases}
		if ok {
			st.live = now.Sub(p.seen) < 4*n.cfg.GossipInterval
			st.dead = now.Sub(p.seen) > n.cfg.StoreDeadTimeout
		} else {
			st.dead = now.Sub(n.started) > n.cfg.StoreDeadTimeout
		}
		out[id] = st
	}
	return out
}

// ---- in-process network ----

// LocalNetwork connects in-process nodes (tests, single-binary
// clusters). Requests and responses are gob round-tripped so nothing is
// shared between nodes. Use it together with raft.MemNetwork.
type LocalNetwork struct {
	mu       sync.RWMutex
	nodes    map[NodeID]*Node
	known    map[NodeID]bool
	blocked  map[[2]NodeID]bool
	isolated map[NodeID]bool
}

func NewLocalNetwork() *LocalNetwork {
	return &LocalNetwork{nodes: map[NodeID]*Node{}, known: map[NodeID]bool{}, blocked: map[[2]NodeID]bool{}, isolated: map[NodeID]bool{}}
}

// Register makes n reachable (replacing a previous incarnation).
func (l *LocalNetwork) Register(n *Node) {
	l.mu.Lock()
	l.nodes[n.ID()] = n
	l.known[n.ID()] = true
	l.mu.Unlock()
}

// Unregister makes node id unreachable (it stays a known node).
func (l *LocalNetwork) Unregister(id NodeID) {
	l.mu.Lock()
	delete(l.nodes, id)
	l.mu.Unlock()
}

// Partition blocks traffic between the groups (see raft.MemNetwork).
func (l *LocalNetwork) Partition(groups ...[]NodeID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, g1 := range groups {
		for j, g2 := range groups {
			if i != j {
				for _, a := range g1 {
					for _, b := range g2 {
						l.blocked[[2]NodeID{a, b}] = true
					}
				}
			}
		}
	}
}

func (l *LocalNetwork) Isolate(id NodeID) {
	l.mu.Lock()
	l.isolated[id] = true
	l.mu.Unlock()
}

func (l *LocalNetwork) Heal() {
	l.mu.Lock()
	l.blocked = map[[2]NodeID]bool{}
	l.isolated = map[NodeID]bool{}
	l.mu.Unlock()
}

// Dialer returns the Dialer for node self.
func (l *LocalNetwork) Dialer(self NodeID) Dialer {
	l.mu.Lock()
	l.known[self] = true
	l.mu.Unlock()
	return &localDialer{net: l, self: self}
}

type localDialer struct {
	net  *LocalNetwork
	self NodeID
}

var errUnreachable = errors.New("kv: node unreachable")

func (d *localDialer) Send(ctx context.Context, to NodeID, ba *BatchRequest) (*BatchResponse, error) {
	l := d.net
	l.mu.RLock()
	n := l.nodes[to]
	cut := to != d.self && (l.isolated[d.self] || l.isolated[to] || l.blocked[[2]NodeID{d.self, to}] || l.blocked[[2]NodeID{to, d.self}])
	l.mu.RUnlock()
	if n == nil || cut {
		return nil, errUnreachable
	}
	var req BatchRequest
	if err := gobDecode(gobEncode(ba), &req); err != nil {
		return nil, err
	}
	br := n.HandleBatch(ctx, &req)
	var resp BatchResponse
	if err := gobDecode(gobEncode(br), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (d *localDialer) Nodes() []NodeID {
	d.net.mu.RLock()
	defer d.net.mu.RUnlock()
	ids := make([]NodeID, 0, len(d.net.known))
	for id := range d.net.known {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
