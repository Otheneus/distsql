package rpc

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pingReq struct {
	N    int
	Data []byte
}
type pingResp struct {
	N    int
	From uint64
}

func startPing(t *testing.T, id uint64, ft *FaultTable) (*Server, string) {
	t.Helper()
	s := NewServer(id, ft)
	Handle(s, "/distsql.Test/Ping", func(ctx context.Context, r *pingReq) (*pingResp, error) {
		return &pingResp{N: r.N + 1, From: CallerID(ctx)}, nil
	})
	addr, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s, addr
}

func ping(p *Peers, to uint64) (*pingResp, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return Call[pingReq, pingResp](ctx, p, to, "/distsql.Test/Ping", &pingReq{N: 41, Data: make([]byte, 1000)})
}

func TestCallAndFaults(t *testing.T) {
	ft1, ft2 := NewFaultTable(), NewFaultTable()
	_, addr1 := startPing(t, 1, ft1)
	_, addr2 := startPing(t, 2, ft2)
	p1, p2 := NewPeers(1, ft1), NewPeers(2, ft2)
	defer p1.Close()
	defer p2.Close()
	p1.SetAddr(2, addr2)
	p2.SetAddr(1, addr1)

	r, err := ping(p1, 2)
	if err != nil || r.N != 42 || r.From != 1 {
		t.Fatalf("ping: %+v %v", r, err)
	}

	// Client-side drop on node 1.
	ft1.Partition(1, 2)
	if _, err := ping(p1, 2); status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
	// Node 2 has no rules, but node 1's server-side check drops inbound 2 -> 1.
	if _, err := ping(p2, 1); status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
	ft1.Heal()
	if _, err := ping(p1, 2); err != nil {
		t.Fatal(err)
	}

	// Latency.
	ft1.SetLatency(1, 2, 80*time.Millisecond)
	start := time.Now()
	if _, err := ping(p1, 2); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 80*time.Millisecond {
		t.Fatalf("latency not applied: %v", d)
	}
	ft1.Heal()

	// Admin RPC toggles rules remotely, and still works while isolated.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := SetFaults(ctx, addr2, []Rule{{From: 2, Drop: true}, {To: 2, Drop: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := ping(p1, 2); status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
	rules, err := GetFaults(ctx, addr2)
	if err != nil || len(rules) != 2 {
		t.Fatalf("GetFaults: %v %v", rules, err)
	}
	if err := SetFaults(ctx, addr2, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ping(p1, 2); err != nil {
		t.Fatal(err)
	}
}

func TestUnknownPeerAndReconnect(t *testing.T) {
	p := NewPeers(1, nil)
	defer p.Close()
	if _, err := ping(p, 9); err == nil {
		t.Fatal("expected error for unknown peer")
	}
	s, addr := startPing(t, 2, nil)
	p.SetAddr(2, addr)
	if _, err := ping(p, 2); err != nil {
		t.Fatal(err)
	}
	s.Stop()
	if _, err := ping(p, 2); err == nil {
		t.Fatal("expected error after server stop")
	}
	_, addr2 := startPing(t, 2, nil)
	p.SetAddr(2, addr2)
	if _, err := ping(p, 2); err != nil {
		t.Fatal(err)
	}
}
