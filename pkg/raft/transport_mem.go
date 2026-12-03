package raft

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// MemNetwork is an in-process network for tests. Each node gets an
// endpoint (Transport) with an inbox drained by its own goroutine, so
// delivery is asynchronous and ordered per destination. Faults can be
// changed at any time:
//
//	net.Isolate(3)                         // 3 can talk to nobody
//	net.Partition([]uint64{1,2}, []uint64{3,4,5})
//	net.Block(1, 2)                        // one direction only
//	net.SetDropRate(0.1)                   // random loss
//	net.SetDelay(5 * time.Millisecond)     // per-message delivery delay
//	net.Heal()                             // clear Isolate/Partition/Block
//
// Messages already queued at a destination when a fault is installed are
// still delivered (they were "on the wire").
type MemNetwork struct {
	mu       sync.RWMutex
	eps      map[uint64]*memEndpoint
	blocked  map[[2]uint64]bool
	isolated map[uint64]bool
	dropRate float64
	delay    time.Duration
	rng      *rand.Rand
	rngMu    sync.Mutex
	closed   bool
}

// NewMemNetwork creates an empty network.
func NewMemNetwork() *MemNetwork {
	return &MemNetwork{
		eps:      map[uint64]*memEndpoint{},
		blocked:  map[[2]uint64]bool{},
		isolated: map[uint64]bool{},
		rng:      rand.New(rand.NewSource(rand.Int63())),
	}
}

type memEndpoint struct {
	net     *MemNetwork
	id      uint64
	inbox   chan Message
	handler atomic.Pointer[func(Message)]
	done    chan struct{}
}

// Transport returns node id's endpoint, creating it on first use. A
// restarted Host reuses the endpoint (SetHandler replaces the handler).
func (n *MemNetwork) Transport(id uint64) Transport {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ep := n.eps[id]; ep != nil {
		return ep
	}
	ep := &memEndpoint{net: n, id: id, inbox: make(chan Message, 4096), done: make(chan struct{})}
	n.eps[id] = ep
	go ep.run()
	return ep
}

func (ep *memEndpoint) run() {
	for {
		select {
		case <-ep.done:
			return
		case m := <-ep.inbox:
			ep.net.mu.RLock()
			d := ep.net.delay
			ep.net.mu.RUnlock()
			if d > 0 {
				time.Sleep(d)
			}
			if h := ep.handler.Load(); h != nil {
				(*h)(m)
			}
		}
	}
}

func (ep *memEndpoint) SetHandler(h func(Message)) { ep.handler.Store(&h) }

func (ep *memEndpoint) Send(m Message) {
	n := ep.net
	n.mu.RLock()
	dst := n.eps[m.To]
	drop := n.closed || dst == nil || n.isolated[m.From] || n.isolated[m.To] || n.blocked[[2]uint64{m.From, m.To}]
	rate := n.dropRate
	n.mu.RUnlock()
	if drop {
		return
	}
	if rate > 0 {
		n.rngMu.Lock()
		lost := n.rng.Float64() < rate
		n.rngMu.Unlock()
		if lost {
			return
		}
	}
	select {
	case dst.inbox <- m:
	default: // inbox full: drop, Raft will retry
	}
}

// Block drops messages from -> to (one direction).
func (n *MemNetwork) Block(from, to uint64) {
	n.mu.Lock()
	n.blocked[[2]uint64{from, to}] = true
	n.mu.Unlock()
}

// Disconnect drops messages between a and b in both directions.
func (n *MemNetwork) Disconnect(a, b uint64) {
	n.mu.Lock()
	n.blocked[[2]uint64{a, b}] = true
	n.blocked[[2]uint64{b, a}] = true
	n.mu.Unlock()
}

// Partition splits the listed nodes into groups that cannot talk to
// each other. Nodes not listed are unaffected. It adds to existing
// faults; call Heal first to start clean.
func (n *MemNetwork) Partition(groups ...[]uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i, g1 := range groups {
		for j, g2 := range groups {
			if i == j {
				continue
			}
			for _, a := range g1 {
				for _, b := range g2 {
					n.blocked[[2]uint64{a, b}] = true
				}
			}
		}
	}
}

// Isolate cuts id off from every other node.
func (n *MemNetwork) Isolate(id uint64) {
	n.mu.Lock()
	n.isolated[id] = true
	n.mu.Unlock()
}

// Heal removes all Block/Disconnect/Partition/Isolate faults (drop rate
// and delay are separate settings).
func (n *MemNetwork) Heal() {
	n.mu.Lock()
	n.blocked = map[[2]uint64]bool{}
	n.isolated = map[uint64]bool{}
	n.mu.Unlock()
}

// SetDropRate makes each message be lost with probability p.
func (n *MemNetwork) SetDropRate(p float64) {
	n.mu.Lock()
	n.dropRate = p
	n.mu.Unlock()
}

// SetDelay delays the delivery of every message by d.
func (n *MemNetwork) SetDelay(d time.Duration) {
	n.mu.Lock()
	n.delay = d
	n.mu.Unlock()
}

// Close stops all endpoint goroutines.
func (n *MemNetwork) Close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return
	}
	n.closed = true
	for _, ep := range n.eps {
		close(ep.done)
	}
}
