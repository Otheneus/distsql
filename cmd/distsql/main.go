// Command distsql runs one database node: KV + Raft over gRPC and a
// PostgreSQL wire-protocol SQL endpoint.
//
// Three-node local cluster:
//
//	distsql -id 1 -data d1 -listen :7001 -sql :26257 -peers 1=:7001,2=:7002,3=:7003 -bootstrap 1,2,3
//	distsql -id 2 -data d2 -listen :7002 -sql :26258 -peers 1=:7001,2=:7002,3=:7003 -bootstrap 1,2,3
//	distsql -id 3 -data d3 -listen :7003 -sql :26259 -peers 1=:7001,2=:7002,3=:7003 -bootstrap 1,2,3
//	psql -h 127.0.0.1 -p 26257 -U root defaultdb
//
// A node added later omits -bootstrap and lists any live peer in -peers.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Otheneus/distsql/pkg/hlc"
	"github.com/Otheneus/distsql/pkg/kv"
	"github.com/Otheneus/distsql/pkg/pgwire"
	"github.com/Otheneus/distsql/pkg/rpc"
	"github.com/Otheneus/distsql/pkg/sql"
	"github.com/Otheneus/distsql/pkg/storage/lsm"
)

func main() {
	var (
		id        = flag.Uint64("id", 1, "node ID (unique, > 0)")
		dataDir   = flag.String("data", "distsql-data", "data directory")
		listen    = flag.String("listen", "127.0.0.1:7001", "gRPC address (Raft + KV)")
		sqlAddr   = flag.String("sql", "127.0.0.1:26257", "PostgreSQL wire address")
		peers     = flag.String("peers", "", "join list: id=host:port,...")
		bootstrap = flag.String("bootstrap", "", "initial voters of range 1, e.g. 1,2,3 (same on each; only used on an empty store)")
		maxOffset = flag.Duration("max-offset", 250*time.Millisecond, "max clock offset between nodes")
		rangeMax  = flag.Int64("range-max-bytes", 8<<20, "split ranges above this size")
		repl      = flag.Int("replication", 3, "replication factor")
		pprofAddr = flag.String("pprof", "", "serve net/http/pprof on this address")
	)
	flag.Parse()
	log.SetPrefix(fmt.Sprintf("n%d ", *id))
	if *pprofAddr != "" {
		go func() { log.Println(http.ListenAndServe(*pprofAddr, nil)) }()
	}

	eng, err := lsm.Open(*dataDir, lsm.Options{})
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	pm := map[kv.NodeID]string{}
	for _, p := range splitList(*peers) {
		k, v, ok := strings.Cut(p, "=")
		n, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil {
			log.Fatalf("bad -peers entry %q", p)
		}
		pm[kv.NodeID(n)] = v
	}
	var boot []kv.NodeID
	for _, s := range splitList(*bootstrap) {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			log.Fatalf("bad -bootstrap entry %q", s)
		}
		boot = append(boot, kv.NodeID(n))
	}
	ks, err := kv.StartServer(kv.ServerConfig{
		NodeID:     kv.NodeID(*id),
		ListenAddr: *listen,
		Peers:      pm,
		Engine:     eng,
		Clock:      hlc.NewClock(nil, *maxOffset),
		Faults:     rpc.NewFaultTable(),
		Bootstrap:  boot,
		Tune: func(c *kv.Config) {
			c.RangeMaxBytes = *rangeMax
			c.ReplicationFactor = *repl
		},
	})
	if err != nil {
		log.Fatalf("start kv: %v", err)
	}
	http.HandleFunc("/debug/leases", func(w http.ResponseWriter, _ *http.Request) {
		r, l := ks.Store().Counts()
		fmt.Fprintln(w, r, l) // replicas, leases held
	})
	ss := sql.NewServer(ks.DB(), sql.Options{NodeID: int(*id)})
	pg := pgwire.NewServer(ss, pgwire.Config{Logf: log.Printf})
	ln, err := net.Listen("tcp", *sqlAddr)
	if err != nil {
		log.Fatalf("sql listen: %v", err)
	}
	go func() {
		if err := pg.Serve(ln); err != nil {
			log.Printf("pgwire: %v", err)
		}
	}()
	log.Printf("node %d up: kv %s, sql %s, data %s", *id, ks.Addr, ln.Addr(), *dataDir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("shutting down")
	pg.Close()
	ss.Close()
	ks.Stop()
	_ = eng.Close()
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
