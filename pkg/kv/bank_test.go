package kv_test

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Otheneus/distsql/pkg/kv"
	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/kv/kvtest"
	"github.com/Otheneus/distsql/pkg/storage"
)

func acct(i int) []byte { return []byte(fmt.Sprintf("acct%03d", i)) }

func bankTotal(ctx context.Context, db *kv.DB, iso kvapi.Isolation, n int) (int, error) {
	total := 0
	err := db.Run(ctx, iso, func(tx *kv.Txn) error {
		total = 0
		kvs, err := tx.Scan(ctx, acct(0), acct(n), 0)
		if err != nil {
			return err
		}
		if len(kvs) != n {
			return fmt.Errorf("saw %d accounts, want %d", len(kvs), n)
		}
		for _, e := range kvs {
			v, _ := strconv.Atoi(string(e.Value))
			total += v
		}
		return nil
	})
	return total, err
}

// Concurrent transfers across many ranges while ranges split
// (automatically and by AdminSplit), a node joins (rebalancing), and a
// node holding replicas is killed and later restarted. Every snapshot
// read must see the same total.
func TestBankSplitsRebalanceKill(t *testing.T) {
	c := startCluster(t, kvtest.Config{Nodes: 4, RangeMaxBytes: 6 << 10})
	ctx := ctxT(t, 80*time.Second)
	const accounts, initial = 24, 100
	mustCommit(t, ctx, c.DB(1), func(tx *kv.Txn) error {
		for i := 0; i < accounts; i++ {
			if err := tx.Put(ctx, acct(i), []byte(strconv.Itoa(initial))); err != nil {
				return err
			}
		}
		return nil
	})
	var stop atomic.Bool
	var transfers, checks atomic.Int64
	var wg sync.WaitGroup
	fail := make(chan error, 16)
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			db := c.DB(uint64(w%2 + 1)) // gateways 1 and 2 stay up
			iso := kvapi.Isolation(w % 2)
			for !stop.Load() {
				a, b := rng.Intn(accounts), rng.Intn(accounts)
				if a == b {
					continue
				}
				amt := rng.Intn(10)
				octx, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := db.Run(octx, iso, func(tx *kv.Txn) error {
					va, _, err := tx.Get(octx, acct(a))
					if err != nil {
						return err
					}
					vb, _, err := tx.Get(octx, acct(b))
					if err != nil {
						return err
					}
					na, _ := strconv.Atoi(string(va))
					nb, _ := strconv.Atoi(string(vb))
					if err := tx.Put(octx, acct(a), []byte(strconv.Itoa(na-amt))); err != nil {
						return err
					}
					return tx.Put(octx, acct(b), []byte(strconv.Itoa(nb+amt)))
				})
				cancel()
				if err == nil {
					transfers.Add(1)
				} // errors (timeouts during faults, unknown outcomes) are fine: atomicity is what we check
			}
		}(w)
	}
	wg.Add(1)
	go func() { // invariant checker
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			octx, cancel := context.WithTimeout(ctx, 5*time.Second)
			total, err := bankTotal(octx, c.DB(uint64(i%2+1)), kvapi.Isolation(i%2), accounts)
			cancel()
			if err == nil {
				checks.Add(1)
				if total != accounts*initial {
					fail <- fmt.Errorf("total = %d, want %d", total, accounts*initial)
					return
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	time.Sleep(500 * time.Millisecond)
	for _, i := range []int{6, 12, 18} {
		if err := c.DB(2).AdminSplit(ctx, acct(i)); err != nil {
			t.Errorf("admin split: %v", err)
		}
	}
	id, err := c.AddNode() // node 5: replicas and leases move to it
	if err != nil {
		t.Fatal(err)
	}
	if !kvtest.WaitFor(15*time.Second, func() bool {
		n, _ := c.Node(id).Store().Counts()
		return n > 0
	}) {
		t.Error("new node received no replicas")
	}
	time.Sleep(time.Second)
	c.Kill(4) // dies for good as far as the allocator knows
	time.Sleep(4 * time.Second)
	if err := c.Restart(4); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	select {
	case err := <-fail:
		t.Fatal(err)
	default:
	}
	for _, gw := range []uint64{1, 2, 5} {
		total, err := bankTotal(ctx, c.DB(gw), kvapi.Serializable, accounts)
		if err != nil || total != accounts*initial {
			t.Fatalf("final total via n%d = %d (%v), want %d", gw, total, err, accounts*initial)
		}
	}
	descs, err := c.DB(1).Ranges(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range descs {
		if len(d.Replicas) < 3 {
			t.Errorf("under-replicated: %s", &d)
		}
	}
	t.Logf("%d transfers, %d consistent snapshot checks, %d ranges", transfers.Load(), checks.Load(), len(descs))
	if len(descs) < 5 || transfers.Load() == 0 || checks.Load() == 0 {
		t.Fatalf("test did not exercise enough: ranges=%d transfers=%d checks=%d", len(descs), transfers.Load(), checks.Load())
	}
}

// Leaseholder failure: the range stays available through the other
// replicas and nothing committed is lost.
func TestLeaderFailover(t *testing.T) {
	c := startCluster(t, kvtest.Config{DisableSplits: true})
	ctx := ctxT(t, 40*time.Second)
	put(t, ctx, c.DB(1), "a", "1")
	var lh uint64
	if !kvtest.WaitFor(5*time.Second, func() bool { lh = c.Leaseholder([]byte("a")); return lh != 0 }) {
		t.Fatal("no leaseholder")
	}
	c.Kill(lh)
	gw := lh%3 + 1
	put(t, ctx, c.DB(gw), "a", "2", "b", "2")
	if v, _, err := c.DB(gw).Get(ctx, []byte("a")); err != nil || string(v) != "2" {
		t.Fatalf("after failover: %q %v", v, err)
	}
	if err := c.Restart(lh); err != nil {
		t.Fatal(err)
	}
	tx := c.DB(lh).NewTxn(kvapi.Serializable)
	if get(t, ctx, tx, "a") != "2" || get(t, ctx, tx, "b") != "2" {
		t.Fatal("restarted node serves stale data")
	}
}

// Three nodes over real gRPC (pkg/rpc + raft gRPC transport).
func TestGRPCCluster(t *testing.T) {
	ctx := ctxT(t, 40*time.Second)
	tune := func(cfg *kv.Config) {
		cfg.RaftTickInterval = 20 * time.Millisecond
		cfg.GossipInterval, cfg.ScanInterval, cfg.AdminInterval = 100*time.Millisecond, 100*time.Millisecond, 200*time.Millisecond
		cfg.TxnHeartbeatInterval = 100 * time.Millisecond
	}
	var servers []*kv.Server
	for id := uint64(1); id <= 3; id++ {
		s, err := kv.StartServer(kv.ServerConfig{NodeID: id, ListenAddr: "127.0.0.1:0", Engine: storage.NewMemEngine(),
			Bootstrap: []uint64{1, 2, 3}, Tune: tune})
		if err != nil {
			t.Fatal(err)
		}
		servers = append(servers, s)
		t.Cleanup(s.Stop)
	}
	for _, s := range servers {
		for _, o := range servers {
			s.SetPeer(o.ID(), o.Addr)
		}
	}
	put(t, ctx, servers[0].DB(), "a", "1", "q", "1")
	if err := servers[1].DB().AdminSplit(ctx, []byte("m")); err != nil {
		t.Fatal(err)
	}
	put(t, ctx, servers[2].DB(), "a", "2", "q", "2")
	tx := servers[1].DB().NewTxn(kvapi.Serializable)
	if get(t, ctx, tx, "a") != "2" || get(t, ctx, tx, "q") != "2" {
		t.Fatal("bad read over gRPC")
	}
}
