// Command chaos runs randomized fault-injection tests against an
// in-process distsql KV cluster and checks every history.
//
// Each run: start N nodes (small ranges, so they split), run concurrent
// clients doing Elle-style list-append txns and bank transfers while a
// nemesis kills/restarts nodes, partitions the network and skews clocks.
// Then heal, read final state, and check:
//
//   - list-append history: Elle-style cycle checker (SI or serializable)
//
//   - bank: total balance constant in every snapshot read
//
//     chaos -runs 20 -nodes 5 -dur 20s -iso mixed
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	_ "net/http/pprof"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/chaos/check"
	"github.com/Otheneus/distsql/pkg/kv"
	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/kv/kvtest"
	"github.com/Otheneus/distsql/pkg/storage"
	"github.com/Otheneus/distsql/pkg/storage/lsm"
)

var (
	runs      = flag.Int("runs", 5, "number of randomized runs")
	nodes     = flag.Int("nodes", 5, "nodes per cluster")
	dur       = flag.Duration("dur", 15*time.Second, "workload time per run")
	clients   = flag.Int("clients", 8, "list-append client goroutines")
	bankCl    = flag.Int("bank-clients", 4, "bank client goroutines")
	keys      = flag.Int("keys", 12, "list-append keys")
	isoFlag   = flag.String("iso", "mixed", "si | ser | mixed (checked as SI if any txn is SI)")
	maxOffset = flag.Duration("max-offset", 100*time.Millisecond, "HLC max clock offset")
	engine    = flag.String("engine", "lsm", "lsm | mem")
	outDir    = flag.String("out", "chaos-runs", "where to write summaries / failing histories")
	seed      = flag.Int64("seed", time.Now().UnixNano(), "base seed")
	maxRun    = flag.Duration("max-run", 2*time.Minute, "a run taking longer counts as a liveness failure")
	noFaults  = flag.Bool("no-faults", false, "disable the nemesis (baseline)")
	pprofAddr = flag.String("pprof", "", "serve net/http/pprof here (debugging hangs)")
)

const (
	accounts = 8
	initBal  = 100
)

type RunSummary struct {
	Run        int            `json:"run"`
	Seed       int64          `json:"seed"`
	Nodes      int            `json:"nodes"`
	Seconds    float64        `json:"seconds"`
	Faults     map[string]int `json:"faults"`
	TxnOK      int            `json:"txn_ok"`
	TxnFail    int            `json:"txn_fail"`
	TxnInfo    int            `json:"txn_info"`
	Ranges     int            `json:"ranges_at_end"`
	Elle       string         `json:"elle_level"`
	ElleValid  bool           `json:"elle_valid"`
	Anomalies  []string       `json:"anomalies,omitempty"`
	BankReads  int            `json:"bank_reads"`
	BankValid  bool           `json:"bank_valid"`
	BankErrors []string       `json:"bank_errors,omitempty"`
	Valid      bool           `json:"valid"`
	WallSec    float64        `json:"wall_seconds"`
	Stalled    bool           `json:"stalled"` // took longer than -max-run
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime)
	if *pprofAddr != "" {
		go func() { log.Println(http.ListenAndServe(*pprofAddr, nil)) }()
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		log.Fatal(err)
	}
	var all []RunSummary
	bad := 0
	stalled := 0
	for i := 0; i < *runs; i++ {
		t0 := time.Now()
		s, err := oneRun(i, *seed+int64(i)*1_000_003)
		s.WallSec = time.Since(t0).Seconds()
		if s.WallSec > maxRun.Seconds() {
			s.Stalled = true
			stalled++
		}
		if err != nil {
			log.Fatalf("run %d: %v", i, err)
		}
		all = append(all, s)
		if !s.Valid {
			bad++
		}
		log.Printf("run %d seed=%d valid=%v ok=%d fail=%d info=%d faults=%v ranges=%d elle(%s)=%v bank(%d reads)=%v %v %v",
			i, s.Seed, s.Valid, s.TxnOK, s.TxnFail, s.TxnInfo, s.Faults, s.Ranges, s.Elle, s.ElleValid, s.BankReads, s.BankValid, s.Anomalies, s.BankErrors)
	}
	b, _ := json.MarshalIndent(all, "", "  ")
	_ = os.WriteFile(filepath.Join(*outDir, "summary.json"), b, 0o644)
	var ok, fail, info, faults int
	for _, s := range all {
		ok += s.TxnOK
		fail += s.TxnFail
		info += s.TxnInfo
		for _, n := range s.Faults {
			faults += n
		}
	}
	fmt.Printf("\n%d runs, %d with anomalies, %d stalled (> %v); txns ok=%d fail=%d indeterminate=%d; %d faults injected\n",
		len(all), bad, stalled, *maxRun, ok, fail, info, faults)
	if bad > 0 || stalled > 0 {
		os.Exit(1)
	}
}

func oneRun(run int, seed int64) (RunSummary, error) {
	r := rand.New(rand.NewSource(seed))
	sum := RunSummary{Run: run, Seed: seed, Nodes: *nodes, Faults: map[string]int{}}
	tmp, err := os.MkdirTemp("", "distsql-chaos-")
	if err != nil {
		return sum, err
	}
	defer os.RemoveAll(tmp)
	cfg := kvtest.Config{Nodes: *nodes, ReplicationFactor: 3, MaxOffset: *maxOffset, RangeMaxBytes: 16 << 10}
	if *engine == "lsm" {
		cfg.NewEngine = func(id uint64) (storage.Engine, error) {
			return lsm.Open(filepath.Join(tmp, fmt.Sprintf("n%d", id)), lsm.Options{MemtableSize: 1 << 20})
		}
	}
	c, err := kvtest.Start(cfg)
	if err != nil {
		return sum, err
	}
	defer c.Close()

	ctx := context.Background()
	// seed bank accounts
	if err := retry(ctx, c, r, func(db *kv.DB) error {
		return db.Run(ctx, kvapi.Serializable, func(t *kv.Txn) error {
			for a := 0; a < accounts; a++ {
				if err := t.Put(ctx, bankKey(a), []byte(strconv.Itoa(initBal))); err != nil {
					return err
				}
			}
			return nil
		})
	}); err != nil {
		return sum, fmt.Errorf("seed bank: %w", err)
	}
	// pre-split so 2PC crosses ranges
	for _, k := range []string{"la/k04", "la/k08", "bank/3", "bank/6"} {
		_ = retry(ctx, c, r, func(db *kv.DB) error { return db.AdminSplit(ctx, []byte(k)) })
	}

	listRec, bankRec := check.NewRecorder(), check.NewRecorder()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var nextVal atomic.Int64
	anySI := atomic.Bool{}
	for p := 0; p < *clients; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			pr := rand.New(rand.NewSource(seed ^ int64(p+1)*7919))
			for !stopped(stop) {
				iso := pickIso(pr)
				if iso == kvapi.Snapshot {
					anySI.Store(true)
				}
				listTxn(c, pr, listRec, p, iso, &nextVal)
			}
		}(p)
	}
	for p := 0; p < *bankCl; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			pr := rand.New(rand.NewSource(seed ^ int64(p+101)*104729))
			for !stopped(stop) {
				bankTxn(c, pr, bankRec, 1000+p)
			}
		}(p)
	}

	start := time.Now()
	if !*noFaults {
		nemesis(c, r, *dur, sum.Faults)
	} else {
		time.Sleep(*dur)
	}
	close(stop)
	wg.Wait()
	// heal everything and restart dead nodes before final reads
	c.Heal()
	for id := uint64(1); id <= uint64(*nodes); id++ {
		c.SetSkew(id, 0)
		if c.Node(id) == nil {
			if err := c.Restart(id); err != nil {
				log.Printf("restart n%d: %v", id, err)
			}
		}
	}
	// final reads of all keys (one txn per key, serializable)
	for k := 0; k < *keys; k++ {
		listFinalRead(c, r, listRec, 9999, k)
	}
	sum.Seconds = time.Since(start).Seconds()
	if n, err := c.RangeCount(ctx); err == nil {
		sum.Ranges = n
	}

	h := listRec.History()
	for _, op := range append(h, bankRec.History()...) {
		switch op.Type {
		case check.OK:
			sum.TxnOK++
		case check.Fail:
			sum.TxnFail++
		case check.Info, check.Invoke:
			sum.TxnInfo++
		}
	}
	var res check.Result
	if anySI.Load() {
		res = check.CheckSI(h, check.Opts{})
	} else {
		res = check.CheckSerializable(h, check.Opts{})
	}
	sum.Elle, sum.ElleValid = res.Level, res.Valid
	for _, t := range res.ForbiddenTypes() {
		sum.Anomalies = append(sum.Anomalies, string(t))
	}
	br := check.CheckBank(bankRec.History(), check.BankOpts{Total: accounts * initBal, Accounts: accounts})
	sum.BankReads, sum.BankValid = br.Reads, br.Valid
	for _, e := range br.Errors {
		sum.BankErrors = append(sum.BankErrors, e.Message)
	}
	sum.Valid = sum.ElleValid && sum.BankValid
	if !sum.Valid {
		base := filepath.Join(*outDir, fmt.Sprintf("run-%d-seed-%d", run, seed))
		_ = h.SaveJSONL(base + "-listappend.jsonl")
		_ = bankRec.History().SaveJSONL(base + "-bank.jsonl")
		_ = os.WriteFile(base+"-elle.txt", []byte(res.String()), 0o644)
	}
	return sum, nil
}

func stopped(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func pickIso(r *rand.Rand) kvapi.Isolation {
	switch *isoFlag {
	case "si":
		return kvapi.Snapshot
	case "ser":
		return kvapi.Serializable
	}
	if r.Intn(2) == 0 {
		return kvapi.Snapshot
	}
	return kvapi.Serializable
}

// liveDB picks a random running node's client.
func liveDB(c *kvtest.Cluster, r *rand.Rand) *kv.DB {
	for {
		ids := c.NodeIDs()
		if len(ids) > 0 {
			if n := c.Node(ids[r.Intn(len(ids))]); n != nil {
				return n.DB()
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func retry(ctx context.Context, c *kvtest.Cluster, r *rand.Rand, f func(*kv.DB) error) error {
	var err error
	for i := 0; i < 50; i++ {
		if err = f(liveDB(c, r)); err == nil {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return err
}

func listKey(k int) []byte { return []byte(fmt.Sprintf("la/k%02d", k)) }
func bankKey(a int) []byte { return []byte(fmt.Sprintf("bank/%d", a)) }

func decodeList(b []byte) []int {
	if len(b) == 0 {
		return []int{}
	}
	parts := strings.Split(string(b), ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		v, _ := strconv.Atoi(p)
		out = append(out, v)
	}
	return out
}

// classify: definite failure (Fail) vs unknown outcome (Info).
func outcome(err error, committing bool) check.OpType {
	if err == nil {
		return check.OK
	}
	if kvapi.IsRetryable(err) || errors.Is(err, kvapi.ErrConditionFailed) {
		return check.Fail
	}
	if committing || kv.IsAmbiguous(err) {
		return check.Info
	}
	return check.Fail
}

func listTxn(c *kvtest.Cluster, r *rand.Rand, rec *check.Recorder, proc int, iso kvapi.Isolation, next *atomic.Int64) {
	n := 1 + r.Intn(4)
	ops := make([]check.MicroOp, n)
	for i := range ops {
		k := fmt.Sprintf("%d", r.Intn(*keys))
		if r.Intn(2) == 0 {
			ops[i] = check.ReadList(k, nil)
		} else {
			ops[i] = check.Append(k, int(next.Add(1)))
		}
	}
	id := rec.Invoke(proc, ops)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db := liveDB(c, r)
	txn, err := db.Begin(ctx, iso)
	if err != nil {
		_ = rec.Fail(id, err.Error())
		return
	}
	done := make([]check.MicroOp, n)
	for i, op := range ops {
		k, _ := strconv.Atoi(op.Key)
		key := listKey(k)
		v, _, err := txn.Get(ctx, key)
		if err == nil && op.F == "append" {
			nv := strconv.Itoa(op.Value)
			if len(v) > 0 {
				nv = string(v) + "," + nv
			}
			err = txn.Put(ctx, key, []byte(nv))
			done[i] = op
		} else if err == nil {
			done[i] = check.ReadList(op.Key, decodeList(v))
		}
		if err != nil {
			_ = txn.Rollback(context.Background())
			_ = rec.Complete(id, outcome(err, false), nil, err.Error())
			return
		}
	}
	err = txn.Commit(ctx)
	if t := outcome(err, true); t == check.OK {
		_ = rec.OK(id, done)
	} else {
		_ = rec.Complete(id, t, nil, err.Error())
	}
}

func listFinalRead(c *kvtest.Cluster, r *rand.Rand, rec *check.Recorder, proc, k int) {
	for attempt := 0; attempt < 20; attempt++ {
		op := check.ReadList(strconv.Itoa(k), nil)
		id := rec.Invoke(proc, []check.MicroOp{op})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		txn, err := liveDB(c, r).Begin(ctx, kvapi.Serializable)
		var v []byte
		if err == nil {
			v, _, err = txn.Get(ctx, listKey(k))
		}
		if err == nil {
			err = txn.Commit(ctx)
		}
		cancel()
		if err == nil {
			_ = rec.OK(id, []check.MicroOp{check.ReadList(op.Key, decodeList(v))})
			return
		}
		_ = rec.Fail(id, err.Error())
		time.Sleep(100 * time.Millisecond)
	}
}

func bankTxn(c *kvtest.Cluster, r *rand.Rand, rec *check.Recorder, proc int) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db := liveDB(c, r)
	if r.Intn(3) == 0 { // read all balances in one txn
		var ops []check.MicroOp
		for a := 0; a < accounts; a++ {
			ops = append(ops, check.ReadReg(strconv.Itoa(a), 0))
		}
		id := rec.Invoke(proc, ops)
		txn, err := db.Begin(ctx, pickIso(r))
		if err != nil {
			_ = rec.Fail(id, err.Error())
			return
		}
		res := make([]check.MicroOp, 0, accounts)
		for a := 0; a < accounts; a++ {
			v, _, err := txn.Get(ctx, bankKey(a))
			if err != nil {
				_ = txn.Rollback(context.Background())
				_ = rec.Fail(id, err.Error())
				return
			}
			n, _ := strconv.Atoi(string(v))
			res = append(res, check.ReadReg(strconv.Itoa(a), n))
		}
		if err := txn.Commit(ctx); err != nil {
			_ = rec.Fail(id, err.Error()) // read-only: outcome irrelevant
			return
		}
		_ = rec.OK(id, res)
		return
	}
	from, to := r.Intn(accounts), r.Intn(accounts)
	if from == to {
		return
	}
	amt := 1 + r.Intn(20)
	id := rec.Invoke(proc, []check.MicroOp{check.Write(strconv.Itoa(from), -amt), check.Write(strconv.Itoa(to), amt)})
	txn, err := db.Begin(ctx, pickIso(r))
	if err != nil {
		_ = rec.Fail(id, err.Error())
		return
	}
	err = func() error {
		fb, _, err := txn.Get(ctx, bankKey(from))
		if err != nil {
			return err
		}
		tb, _, err := txn.Get(ctx, bankKey(to))
		if err != nil {
			return err
		}
		f, _ := strconv.Atoi(string(fb))
		t, _ := strconv.Atoi(string(tb))
		if f < amt {
			return nil // insufficient funds: no-op
		}
		if err := txn.Put(ctx, bankKey(from), []byte(strconv.Itoa(f-amt))); err != nil {
			return err
		}
		return txn.Put(ctx, bankKey(to), []byte(strconv.Itoa(t+amt)))
	}()
	if err != nil {
		_ = txn.Rollback(context.Background())
		_ = rec.Complete(id, outcome(err, false), nil, err.Error())
		return
	}
	err = txn.Commit(ctx)
	if t := outcome(err, true); t == check.OK {
		_ = rec.OK(id, nil)
	} else {
		_ = rec.Complete(id, t, nil, err.Error())
	}
}

// nemesis injects one fault at a time, each lasting 1-3s, then heals.
func nemesis(c *kvtest.Cluster, r *rand.Rand, d time.Duration, count map[string]int) {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(500+r.Intn(1000)) * time.Millisecond)
		hold := time.Duration(1000+r.Intn(2000)) * time.Millisecond
		ids := c.NodeIDs()
		switch f := r.Intn(5); f {
		case 0: // kill a node, restart later
			if len(ids) <= *nodes-1 { // keep at most one down
				continue
			}
			id := ids[r.Intn(len(ids))]
			c.Kill(id)
			count["kill"]++
			time.Sleep(hold)
			if err := c.Restart(id); err != nil {
				log.Printf("restart n%d: %v", id, err)
			}
		case 1: // partition: random minority vs majority
			perm := r.Perm(*nodes)
			k := 1 + r.Intn((*nodes-1)/2)
			var a, b []uint64
			for i, p := range perm {
				if i < k {
					a = append(a, uint64(p+1))
				} else {
					b = append(b, uint64(p+1))
				}
			}
			c.Partition(a, b)
			count["partition"]++
			time.Sleep(hold)
			c.Heal()
		case 2: // isolate one node
			c.Isolate(uint64(1 + r.Intn(*nodes)))
			count["isolate"]++
			time.Sleep(hold)
			c.Heal()
		case 3: // clock skew on some nodes, within the max offset budget
			for id := uint64(1); id <= uint64(*nodes); id++ {
				if r.Intn(2) == 0 {
					s := time.Duration(r.Int63n(int64(*maxOffset)*8/10)) - *maxOffset*4/10
					c.SetSkew(id, s)
				}
			}
			count["clock-skew"]++
			time.Sleep(hold)
			for id := uint64(1); id <= uint64(*nodes); id++ {
				c.SetSkew(id, 0)
			}
		case 4: // kill + partition together
			if len(ids) <= *nodes-1 {
				continue
			}
			id := ids[r.Intn(len(ids))]
			c.Kill(id)
			other := uint64(1 + r.Intn(*nodes))
			c.Isolate(other)
			count["kill+isolate"]++
			time.Sleep(hold)
			c.Heal()
			if err := c.Restart(id); err != nil {
				log.Printf("restart n%d: %v", id, err)
			}
		}
	}
}
