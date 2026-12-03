package raft

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/rpc"
)

// MethodStep is the RPC carrying Raft messages between hosts.
const MethodStep = "/distsql.Raft/Step"

// MessageBatch is the Step request: all messages queued for one peer,
// for any number of groups (this is where heartbeats of many groups get
// coalesced into one RPC).
type MessageBatch struct {
	Msgs []Message
}

// StepResponse is the (empty) Step response.
type StepResponse struct {
	OK bool
}

// GRPCTransport sends Raft messages over pkg/rpc. One sender goroutine
// and bounded queue per peer; when a peer is slow or unreachable its
// queue overflows and messages are dropped (Raft retries). Fault
// injection comes for free from the rpc.FaultTable of Server and Peers.
type GRPCTransport struct {
	self    uint64
	peers   *rpc.Peers
	handler atomic.Pointer[func(Message)]

	mu     sync.Mutex
	queues map[uint64]chan Message
	stopc  chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	closed bool
}

const (
	grpcQueueLen   = 4096
	grpcMaxBatch   = 512
	grpcRPCTimeout = 3 * time.Second
	grpcSnapTimout = 60 * time.Second
)

// NewGRPCTransport registers the Step handler on srv (which must not be
// started yet) and returns a transport that reaches peers through
// `peers` (addresses are managed there via SetAddr).
func NewGRPCTransport(srv *rpc.Server, peers *rpc.Peers) *GRPCTransport {
	t := &GRPCTransport{self: peers.Self(), peers: peers, queues: map[uint64]chan Message{}, stopc: make(chan struct{})}
	t.ctx, t.cancel = context.WithCancel(context.Background())
	rpc.Handle(srv, MethodStep, func(_ context.Context, b *MessageBatch) (*StepResponse, error) {
		if h := t.handler.Load(); h != nil {
			for _, m := range b.Msgs {
				(*h)(m)
			}
		}
		return &StepResponse{OK: true}, nil
	})
	return t
}

func (t *GRPCTransport) SetHandler(h func(Message)) { t.handler.Store(&h) }

func (t *GRPCTransport) Send(m Message) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	q := t.queues[m.To]
	if q == nil {
		q = make(chan Message, grpcQueueLen)
		t.queues[m.To] = q
		t.wg.Add(1)
		go t.sender(m.To, q)
	}
	t.mu.Unlock()
	select {
	case q <- m:
	default:
	}
}

func (t *GRPCTransport) sender(to uint64, q chan Message) {
	defer t.wg.Done()
	for {
		var batch MessageBatch
		select {
		case <-t.stopc:
			return
		case m := <-q:
			batch.Msgs = append(batch.Msgs, m)
		}
		timeout := grpcRPCTimeout
	drain:
		for len(batch.Msgs) < grpcMaxBatch {
			select {
			case m := <-q:
				batch.Msgs = append(batch.Msgs, m)
			default:
				break drain
			}
		}
		for _, m := range batch.Msgs {
			if m.Type == MsgSnapshot {
				timeout = grpcSnapTimout
			}
		}
		ctx, cancel := context.WithTimeout(t.ctx, timeout)
		// Errors are dropped on purpose: the transport is best effort.
		_, _ = rpc.Call[MessageBatch, StepResponse](ctx, t.peers, to, MethodStep, &batch)
		cancel()
	}
}

// Close stops the sender goroutines. It does not close the rpc.Server
// or rpc.Peers.
func (t *GRPCTransport) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	close(t.stopc)
	t.cancel()
	t.mu.Unlock()
	t.wg.Wait()
}
