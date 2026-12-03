// Package kvtest runs an in-process multi-node KV cluster (in-memory
// Raft transport and RPC network, one storage engine per node) with
// fault injection: kill / restart nodes, partitions, clock skew.
package kvtest

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/kv"
	"github.com/Otheneus/distsql/pkg/raft"
	"github.com/Otheneus/distsql/pkg/storage"
)

// Config configures a test cluster. Zero values get fast test defaults.
type Config struct {
	Nodes             int // default 3
	ReplicationFactor int // default 3
	MaxOffset         time.Duration
	RangeMaxBytes     int64
	DisableSplits     bool
	DisableRebalance  bool
	// NewEngine creates a node's engine (default storage.NewMemEngine).
	NewEngine func(nodeID uint64) (storage.Engine, error)
	// Tune may adjust the node config before a node is created.
	Tune func(*kv.Config)
}

// Cluster is a set of in-process nodes. Node IDs are 1..N.
type Cluster struct {
	cfg     Config
	RaftNet *raft.MemNetwork
	KVNet   *kv.LocalNetwork

	mu      sync.Mutex
	engines map[uint64]storage.Engine
	clocks  map[uint64]*hlc.Clock
	nodes   map[uint64]*kv.Node // running nodes
	next    uint64
}

// Start bootstraps and starts a cluster.
func Start(cfg Config) (*Cluster, error) {
	if cfg.Nodes <= 0 {
		cfg.Nodes = 3
	}
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = 3
	}
	if cfg.MaxOffset <= 0 {
		cfg.MaxOffset = 30 * time.Millisecond
	}
	if cfg.NewEngine == nil {
		cfg.NewEngine = func(uint64) (storage.Engine, error) { return storage.NewMemEngine(), nil }
	}
	c := &Cluster{cfg: cfg, RaftNet: raft.NewMemNetwork(), KVNet: kv.NewLocalNetwork(),
		engines: map[uint64]storage.Engine{}, clocks: map[uint64]*hlc.Clock{}, nodes: map[uint64]*kv.Node{}}
	var voters []uint64
	for id := uint64(1); id <= uint64(min(cfg.Nodes, cfg.ReplicationFactor)); id++ {
		voters = append(voters, id)
	}
	for id := uint64(1); id <= uint64(cfg.Nodes); id++ {
		eng, err := cfg.NewEngine(id)
		if err != nil {
			return nil, err
		}
		c.engines[id] = eng
		c.clocks[id] = hlc.NewClock(nil, cfg.MaxOffset)
		if id <= uint64(len(voters)) {
			if err := kv.Bootstrap(eng, voters); err != nil {
				return nil, err
			}
		}
		c.KVNet.Dialer(id) // make every node known before any starts
	}
	c.next = uint64(cfg.Nodes) + 1
	for id := uint64(1); id <= uint64(cfg.Nodes); id++ {
		if err := c.startNode(id); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) nodeConfig(id uint64) kv.Config {
	cfg := kv.Config{
		NodeID: id, Engine: c.engines[id], Clock: c.clocks[id],
		RaftTransport: c.RaftNet.Transport(id), Dialer: c.KVNet.Dialer(id),
		RaftTickInterval: 10 * time.Millisecond, RaftElectionTicks: 10, RaftHeartbeatTicks: 2,
		RaftLogMaxEntries:    500,
		ReplicationFactor:    c.cfg.ReplicationFactor,
		RangeMaxBytes:        c.cfg.RangeMaxBytes,
		TxnHeartbeatInterval: 50 * time.Millisecond, TxnExpiration: 400 * time.Millisecond,
		PushWoundDelay: 20 * time.Millisecond,
		GossipInterval: 50 * time.Millisecond, StoreDeadTimeout: 1500 * time.Millisecond,
		ScanInterval: 50 * time.Millisecond, AdminInterval: 150 * time.Millisecond,
		ReplicaGCGrace: time.Second, ProposeTimeout: 5 * time.Second, RequestTimeout: 15 * time.Second,
		DisableSplits: c.cfg.DisableSplits, DisableRebalance: c.cfg.DisableRebalance,
	}
	if c.cfg.Tune != nil {
		c.cfg.Tune(&cfg)
	}
	return cfg
}

func (c *Cluster) startNode(id uint64) error {
	n, err := kv.NewNode(c.nodeConfig(id))
	if err != nil {
		return err
	}
	if err := n.Start(); err != nil {
		return err
	}
	c.KVNet.Register(n)
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	return nil
}

// Node returns the running node id (nil if it is down).
func (c *Cluster) Node(id uint64) *kv.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// DB returns node id's transactional client (a kvapi.DB).
func (c *Cluster) DB(id uint64) *kv.DB { return c.Node(id).DB() }

// NodeIDs lists the running nodes.
func (c *Cluster) NodeIDs() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for id := uint64(1); id < c.next; id++ {
		if c.nodes[id] != nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// Kill stops node id abruptly; its engine is kept for Restart.
func (c *Cluster) Kill(id uint64) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		c.KVNet.Unregister(id)
		n.Stop()
	}
}

// Restart starts node id again on the engine it had when it was killed.
func (c *Cluster) Restart(id uint64) error {
	if c.Node(id) != nil {
		return fmt.Errorf("kvtest: node %d is running", id)
	}
	return c.startNode(id)
}

// AddNode starts a new, empty node and returns its ID. The allocator
// moves replicas and leases to it.
func (c *Cluster) AddNode() (uint64, error) {
	c.mu.Lock()
	id := c.next
	c.next++
	c.mu.Unlock()
	eng, err := c.cfg.NewEngine(id)
	if err != nil {
		return 0, err
	}
	c.engines[id] = eng
	c.clocks[id] = hlc.NewClock(nil, c.cfg.MaxOffset)
	return id, c.startNode(id)
}

// Partition splits the listed nodes into groups that cannot talk to
// each other (Raft and KV traffic). Heal undoes it.
func (c *Cluster) Partition(groups ...[]uint64) {
	c.RaftNet.Partition(groups...)
	c.KVNet.Partition(groups...)
}

// Isolate cuts node id off from all others.
func (c *Cluster) Isolate(id uint64) {
	c.RaftNet.Isolate(id)
	c.KVNet.Isolate(id)
}

func (c *Cluster) Heal() {
	c.RaftNet.Heal()
	c.KVNet.Heal()
}

// SetSkew offsets node id's physical clock by d (keep |d| well within
// the max offset, as a real deployment must).
func (c *Cluster) SetSkew(id uint64, d time.Duration) { c.clocks[id].SetSkew(d) }

// Close stops everything.
func (c *Cluster) Close() {
	for _, id := range c.NodeIDs() {
		c.Kill(id)
	}
	c.RaftNet.Close()
}

// RangeCount returns the number of ranges according to the meta index.
func (c *Cluster) RangeCount(ctx context.Context) (int, error) {
	ids := c.NodeIDs()
	if len(ids) == 0 {
		return 0, fmt.Errorf("kvtest: no running node")
	}
	descs, err := c.DB(ids[0]).Ranges(ctx)
	return len(descs), err
}

// WaitFor polls cond until it holds or the timeout expires.
func WaitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Leaseholder returns the node currently holding the lease for key
// (0 if none right now).
func (c *Cluster) Leaseholder(key []byte) uint64 {
	for _, id := range c.NodeIDs() {
		if n := c.Node(id); n != nil && n.Store().HoldsLease(key) {
			return id
		}
	}
	return 0
}
