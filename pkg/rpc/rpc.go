package rpc

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	nodeHeader   = "x-distsql-node"
	adminService = "distsql.Admin"
	maxMsgSize   = 256 << 20

	// MethodSetFaults / MethodGetFaults are the admin RPCs every Server
	// with a FaultTable exposes.
	MethodSetFaults = "/" + adminService + "/SetFaults"
	MethodGetFaults = "/" + adminService + "/GetFaults"
)

// SetFaultsRequest replaces (or, with Append, extends) a node's fault rules.
type SetFaultsRequest struct {
	Rules  []Rule
	Append bool
}

// FaultsResponse carries the rules in effect after the call.
type FaultsResponse struct {
	Rules []Rule
}

// GetFaultsRequest asks for the current rules.
type GetFaultsRequest struct {
	Dummy bool // gob cannot encode a struct without exported fields
}

// Server is a gRPC server speaking the gob codec. Register handlers with
// Handle before calling Start/Serve.
type Server struct {
	nodeID uint64
	faults *FaultTable

	mu       sync.Mutex
	services map[string][]grpc.MethodDesc
	gs       *grpc.Server
	lis      net.Listener
}

// NewServer creates a server for node nodeID. faults may be nil (no
// fault injection, no admin RPCs).
func NewServer(nodeID uint64, faults *FaultTable) *Server {
	s := &Server{nodeID: nodeID, faults: faults, services: map[string][]grpc.MethodDesc{}}
	if faults != nil {
		Handle(s, MethodSetFaults, func(_ context.Context, r *SetFaultsRequest) (*FaultsResponse, error) {
			if r.Append {
				faults.Add(r.Rules...)
			} else {
				faults.Set(r.Rules)
			}
			return &FaultsResponse{Rules: faults.Rules()}, nil
		})
		Handle(s, MethodGetFaults, func(_ context.Context, _ *GetFaultsRequest) (*FaultsResponse, error) {
			return &FaultsResponse{Rules: faults.Rules()}, nil
		})
	}
	return s
}

// NodeID returns the node this server belongs to.
func (s *Server) NodeID() uint64 { return s.nodeID }

// Faults returns the server's fault table (may be nil).
func (s *Server) Faults() *FaultTable { return s.faults }

func splitMethod(full string) (service, method string, err error) {
	parts := strings.Split(strings.TrimPrefix(full, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("rpc: bad method name %q, want /service/method", full)
	}
	return parts[0], parts[1], nil
}

// Handle registers a unary handler for fullMethod ("/service/method").
// It must be called before the server starts and panics on a malformed
// name or late registration (programming errors).
func Handle[Req, Resp any](s *Server, fullMethod string, fn func(ctx context.Context, req *Req) (*Resp, error)) {
	service, method, err := splitMethod(fullMethod)
	if err != nil {
		panic(err)
	}
	desc := grpc.MethodDesc{
		MethodName: method,
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			req := new(Req)
			if err := dec(req); err != nil {
				return nil, err
			}
			h := func(ctx context.Context, r any) (any, error) { return fn(ctx, r.(*Req)) }
			if interceptor == nil {
				return h(ctx, req)
			}
			return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod}, h)
		},
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gs != nil {
		panic("rpc: Handle called after the server started")
	}
	s.services[service] = append(s.services[service], desc)
}

// CallerID returns the node ID of the calling peer inside a handler
// (0 if the caller did not identify itself, e.g. an external tool).
func CallerID(ctx context.Context) uint64 {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return 0
	}
	v := md.Get(nodeHeader)
	if len(v) == 0 {
		return 0
	}
	id, _ := strconv.ParseUint(v[0], 10, 64)
	return id
}

func (s *Server) intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	if s.faults != nil && !strings.HasPrefix(info.FullMethod, "/"+adminService+"/") {
		if err := s.faults.Inject(ctx, CallerID(ctx), s.nodeID); err != nil {
			return nil, err
		}
	}
	return h(ctx, req)
}

// Start listens on addr ("host:port", port 0 for any) and serves in the
// background. It returns the bound address.
func (s *Server) Start(addr string) (string, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	go s.Serve(lis)
	return lis.Addr().String(), nil
}

// Serve serves on lis until Stop. It blocks.
func (s *Server) Serve(lis net.Listener) error {
	s.mu.Lock()
	if s.gs != nil {
		s.mu.Unlock()
		lis.Close()
		return fmt.Errorf("rpc: server already started")
	}
	gs := grpc.NewServer(
		grpc.UnaryInterceptor(s.intercept),
		grpc.MaxRecvMsgSize(maxMsgSize),
		grpc.MaxSendMsgSize(maxMsgSize),
	)
	for name, methods := range s.services {
		gs.RegisterService(&grpc.ServiceDesc{
			ServiceName: name,
			HandlerType: (*any)(nil),
			Methods:     methods,
		}, struct{}{})
	}
	s.gs, s.lis = gs, lis
	s.mu.Unlock()
	return gs.Serve(lis)
}

// Addr returns the listen address ("" before Start).
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lis == nil {
		return ""
	}
	return s.lis.Addr().String()
}

// Stop closes the listener and all connections immediately.
func (s *Server) Stop() {
	s.mu.Lock()
	gs := s.gs
	s.mu.Unlock()
	if gs != nil {
		gs.Stop()
	}
}

func dial(addr string, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.ForceCodec(Codec{}),
			grpc.MaxCallRecvMsgSize(maxMsgSize),
			grpc.MaxCallSendMsgSize(maxMsgSize),
		),
		// Reconnect quickly after a peer restarts; the defaults back off
		// up to two minutes, which is far too slow for a database node.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: 2 * time.Second,
		}),
	}
	return grpc.NewClient(addr, append(opts, extra...)...)
}

// Dial connects to a raw address with the gob codec and no fault
// injection or caller identity. Used by tools (chaos harness, CLI).
func Dial(addr string) (*grpc.ClientConn, error) { return dial(addr) }

// Invoke performs a unary call on an existing connection.
func Invoke[Req, Resp any](ctx context.Context, cc *grpc.ClientConn, method string, req *Req) (*Resp, error) {
	resp := new(Resp)
	if err := cc.Invoke(ctx, method, req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// Peers maps node IDs to addresses and keeps one lazily-dialed
// connection per peer. Calls made through it identify the local node to
// the callee and pass through the local FaultTable.
type Peers struct {
	self   uint64
	faults *FaultTable

	mu    sync.Mutex
	addrs map[uint64]string
	conns map[uint64]*grpc.ClientConn
}

// NewPeers creates a peer table for local node self. faults may be nil.
func NewPeers(self uint64, faults *FaultTable) *Peers {
	return &Peers{self: self, faults: faults, addrs: map[uint64]string{}, conns: map[uint64]*grpc.ClientConn{}}
}

// Self returns the local node ID.
func (p *Peers) Self() uint64 { return p.self }

// SetAddr sets (or changes) the address of node id.
func (p *Peers) SetAddr(id uint64, addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.addrs[id] == addr {
		return
	}
	p.addrs[id] = addr
	if cc := p.conns[id]; cc != nil {
		cc.Close()
		delete(p.conns, id)
	}
}

// Addr returns the known address of node id.
func (p *Peers) Addr(id uint64) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a, ok := p.addrs[id]
	return a, ok
}

// IDs returns all node IDs with a known address.
func (p *Peers) IDs() []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]uint64, 0, len(p.addrs))
	for id := range p.addrs {
		ids = append(ids, id)
	}
	return ids
}

// Conn returns the connection to node id, dialing it on first use.
func (p *Peers) Conn(id uint64) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cc := p.conns[id]; cc != nil {
		return cc, nil
	}
	addr, ok := p.addrs[id]
	if !ok {
		return nil, fmt.Errorf("rpc: no address for node %d", id)
	}
	self := strconv.FormatUint(p.self, 10)
	cc, err := dial(addr, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := p.faults.Inject(ctx, p.self, id); err != nil {
			return err
		}
		ctx = metadata.AppendToOutgoingContext(ctx, nodeHeader, self)
		return invoker(ctx, method, req, reply, cc, opts...)
	}))
	if err != nil {
		return nil, err
	}
	p.conns[id] = cc
	return cc, nil
}

// Close closes all connections.
func (p *Peers) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, cc := range p.conns {
		cc.Close()
		delete(p.conns, id)
	}
}

// Call performs a unary call to node `to`.
func Call[Req, Resp any](ctx context.Context, p *Peers, to uint64, method string, req *Req) (*Resp, error) {
	cc, err := p.Conn(to)
	if err != nil {
		return nil, err
	}
	return Invoke[Req, Resp](ctx, cc, method, req)
}

// SetFaults replaces the fault rules of the node listening on addr
// (admin RPC; works even if that node is partitioned by its own rules).
func SetFaults(ctx context.Context, addr string, rules []Rule) error {
	cc, err := Dial(addr)
	if err != nil {
		return err
	}
	defer cc.Close()
	_, err = Invoke[SetFaultsRequest, FaultsResponse](ctx, cc, MethodSetFaults, &SetFaultsRequest{Rules: rules})
	return err
}

// GetFaults fetches the fault rules of the node listening on addr.
func GetFaults(ctx context.Context, addr string) ([]Rule, error) {
	cc, err := Dial(addr)
	if err != nil {
		return nil, err
	}
	defer cc.Close()
	resp, err := Invoke[GetFaultsRequest, FaultsResponse](ctx, cc, MethodGetFaults, &GetFaultsRequest{})
	if err != nil {
		return nil, err
	}
	return resp.Rules, nil
}
