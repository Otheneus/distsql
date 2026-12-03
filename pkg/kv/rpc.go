package kv

import (
	"context"
	"sync"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/raft"
	"github.com/Otheneus/distsql/pkg/rpc"
	"github.com/Otheneus/distsql/pkg/storage"
)

// MethodBatch is the KV RPC (BatchRequest -> BatchResponse).
const MethodBatch = "/distsql.KV/Batch"

// RPCDialer is the gRPC Dialer (pkg/rpc, gob codec). Requests to the
// local node skip the network.
type RPCDialer struct {
	peers *rpc.Peers
	mu    sync.Mutex
	local *Node
	addr  string
}

func NewRPCDialer(peers *rpc.Peers) *RPCDialer { return &RPCDialer{peers: peers} }

func (d *RPCDialer) localNode() *Node {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.local
}

func (d *RPCDialer) Send(ctx context.Context, to NodeID, ba *BatchRequest) (*BatchResponse, error) {
	if to == d.peers.Self() {
		if n := d.localNode(); n != nil {
			return n.HandleBatch(ctx, ba), nil
		}
		return nil, errUnreachable
	}
	return rpc.Call[BatchRequest, BatchResponse](ctx, d.peers, to, MethodBatch, ba)
}

func (d *RPCDialer) Nodes() []NodeID {
	ids := d.peers.IDs()
	if !contains(ids, d.peers.Self()) {
		ids = append(ids, d.peers.Self())
	}
	return ids
}

// SetAddr records a peer address (also fed by gossip).
func (d *RPCDialer) SetAddr(id NodeID, addr string) { d.peers.SetAddr(id, addr) }

// Addrs returns the known addresses, including this node's.
func (d *RPCDialer) Addrs() map[NodeID]string {
	out := map[NodeID]string{}
	for _, id := range d.peers.IDs() {
		if a, ok := d.peers.Addr(id); ok {
			out[id] = a
		}
	}
	d.mu.Lock()
	if d.addr != "" {
		out[d.peers.Self()] = d.addr
	}
	d.mu.Unlock()
	return out
}

// ServerConfig configures a gRPC-served node.
type ServerConfig struct {
	NodeID     NodeID
	ListenAddr string            // "host:port" (port 0: any)
	Peers      map[NodeID]string // known peers (join list); more are learned by gossip
	Engine     storage.Engine
	Clock      *hlc.Clock
	Faults     *rpc.FaultTable
	// Bootstrap, if non-empty, initializes an empty engine with the
	// first range replicated on these nodes (same list on each of them).
	Bootstrap []NodeID
	Tune      func(*Config)
}

// Server is a node listening on gRPC (Raft and KV traffic on one port).
type Server struct {
	*Node
	Addr string
	rpc  *rpc.Server
	peer *rpc.Peers
	tr   *raft.GRPCTransport
}

// StartServer starts a node reachable over gRPC.
func StartServer(sc ServerConfig) (*Server, error) {
	if len(sc.Bootstrap) > 0 {
		if _, err := sc.Engine.Get(rangeDescKey(1)); err != nil {
			if err := Bootstrap(sc.Engine, sc.Bootstrap); err != nil {
				return nil, err
			}
		}
	}
	srv := rpc.NewServer(sc.NodeID, sc.Faults)
	peers := rpc.NewPeers(sc.NodeID, sc.Faults)
	for id, a := range sc.Peers {
		peers.SetAddr(id, a)
	}
	tr := raft.NewGRPCTransport(srv, peers)
	d := NewRPCDialer(peers)
	rpc.Handle(srv, MethodBatch, func(ctx context.Context, ba *BatchRequest) (*BatchResponse, error) {
		n := d.localNode()
		if n == nil {
			return errResp(newError(ErrUnavailable, "node starting")), nil
		}
		return n.HandleBatch(ctx, ba), nil
	})
	cfg := Config{NodeID: sc.NodeID, Engine: sc.Engine, Clock: sc.Clock, RaftTransport: tr, Dialer: d}
	if sc.Tune != nil {
		sc.Tune(&cfg)
	}
	n, err := NewNode(cfg)
	if err != nil {
		return nil, err
	}
	addr, err := srv.Start(sc.ListenAddr)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.local, d.addr = n, addr
	d.mu.Unlock()
	if err := n.Start(); err != nil {
		srv.Stop()
		return nil, err
	}
	return &Server{Node: n, Addr: addr, rpc: srv, peer: peers, tr: tr}, nil
}

// SetPeer tells the server where another node listens.
func (s *Server) SetPeer(id NodeID, addr string) { s.peer.SetAddr(id, addr) }

// Stop stops the node and its listener (the engine stays open).
func (s *Server) Stop() {
	s.Node.Stop()
	s.tr.Close()
	s.rpc.Stop()
	s.peer.Close()
}
