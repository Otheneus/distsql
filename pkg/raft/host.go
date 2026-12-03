package raft

import (
	"fmt"
	"sync"
	"time"

	"github.com/Otheneus/distsql/pkg/storage"
)

// HostConfig configures a Host (one per process).
type HostConfig struct {
	// NodeID is this node's ID, unique in the cluster and non-zero.
	NodeID uint64
	// Engine stores every group's log and hard state.
	Engine storage.Engine
	// Transport delivers messages to other hosts.
	Transport Transport
	// TickInterval is the logical clock period (default 50ms).
	TickInterval time.Duration
	// ElectionTicks: a follower starts an election after
	// [ElectionTicks, 2*ElectionTicks) ticks without a leader (default 10).
	ElectionTicks int
	// HeartbeatTicks: leader heartbeat period in ticks (default 2).
	HeartbeatTicks int
	// OnUnknownGroup, if set, is called (from a transport goroutine,
	// without locks held) when a message arrives for a group that is not
	// started here, e.g. so the KV layer can create the replica. The
	// triggering message is dropped; Raft will resend.
	OnUnknownGroup func(groupID, from uint64)
}

// Host runs many Raft groups in one process over a shared Transport and
// Engine. It owns the tick loop and routes inbound messages by group ID.
type Host struct {
	cfg HostConfig

	mu      sync.RWMutex
	groups  map[uint64]*Node
	stopped bool
	stopc   chan struct{}
	done    chan struct{}
}

// NewHost creates and starts a host.
func NewHost(cfg HostConfig) (*Host, error) {
	if cfg.NodeID == None {
		return nil, fmt.Errorf("raft: HostConfig.NodeID must be non-zero")
	}
	if cfg.Engine == nil || cfg.Transport == nil {
		return nil, fmt.Errorf("raft: HostConfig.Engine and Transport are required")
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 2
	}
	if cfg.HeartbeatTicks >= cfg.ElectionTicks {
		return nil, fmt.Errorf("raft: HeartbeatTicks must be smaller than ElectionTicks")
	}
	h := &Host{cfg: cfg, groups: map[uint64]*Node{}, stopc: make(chan struct{}), done: make(chan struct{})}
	cfg.Transport.SetHandler(h.deliver)
	go h.tickLoop()
	return h, nil
}

// NodeID returns the host's node ID.
func (h *Host) NodeID() uint64 { return h.cfg.NodeID }

// StartGroup starts (or, if the engine already holds state for it,
// recovers) this node's replica of a group.
func (h *Host) StartGroup(cfg GroupConfig) (*Node, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped {
		return nil, ErrStopped
	}
	if _, ok := h.groups[cfg.GroupID]; ok {
		return nil, ErrGroupExists
	}
	n, err := newNode(h, cfg)
	if err != nil {
		return nil, err
	}
	h.groups[cfg.GroupID] = n
	return n, nil
}

// Group returns the running replica of a group, or nil.
func (h *Host) Group(id uint64) *Node {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.groups[id]
}

// Groups returns the IDs of all running groups.
func (h *Host) Groups() []uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ids := make([]uint64, 0, len(h.groups))
	for id := range h.groups {
		ids = append(ids, id)
	}
	return ids
}

func (h *Host) removeGroup(n *Node) {
	h.mu.Lock()
	if h.groups[n.group] == n {
		delete(h.groups, n.group)
	}
	h.mu.Unlock()
}

// Stop stops the tick loop and all groups. It does not close the Engine
// or the Transport (the caller owns them).
func (h *Host) Stop() {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return
	}
	h.stopped = true
	nodes := make([]*Node, 0, len(h.groups))
	for _, n := range h.groups {
		nodes = append(nodes, n)
	}
	h.groups = map[uint64]*Node{}
	close(h.stopc)
	h.mu.Unlock()
	<-h.done
	for _, n := range nodes {
		n.mu.Lock()
		n.stopLocked()
		n.publish()
		n.mu.Unlock()
	}
}

func (h *Host) deliver(m Message) {
	h.mu.RLock()
	n := h.groups[m.Group]
	stopped := h.stopped
	h.mu.RUnlock()
	if stopped {
		return
	}
	if n == nil {
		if h.cfg.OnUnknownGroup != nil {
			h.cfg.OnUnknownGroup(m.Group, m.From)
		}
		return
	}
	n.step(m)
}

func (h *Host) tickLoop() {
	defer close(h.done)
	tk := time.NewTicker(h.cfg.TickInterval)
	defer tk.Stop()
	var nodes []*Node
	for {
		select {
		case <-h.stopc:
			return
		case <-tk.C:
		}
		nodes = nodes[:0]
		h.mu.RLock()
		for _, n := range h.groups {
			nodes = append(nodes, n)
		}
		h.mu.RUnlock()
		for _, n := range nodes {
			n.tick()
		}
	}
}
