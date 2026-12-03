# distsql design

Mini CockroachDB in Go. One binary (`cmd/distsql`) per node. Layers, bottom up:

```
pgwire (pkg/pgwire)           Postgres v3 protocol, simple + extended query
sql    (pkg/sql/...)          parser -> catalog -> cost-based planner -> vectorized executor
kvapi  (pkg/kv/kvapi)         DB/Txn contract (SQL only talks to this)
kv     (pkg/kv)               ranges, DistSender, txn coordinator (2PC), splits, rebalancing
mvcc   (pkg/mvcc), hlc        versioned keys, write intents, conflict rules, hybrid logical clock
raft   (pkg/raft)             multi-raft: one group per range, gRPC transport
storage(pkg/storage/lsm)      LSM: WAL, memtable, SSTables, bloom filters, block cache, compaction
```

## Contracts (do not change without telling the main session)

- `pkg/storage.Engine` — ordered byte KV with batches, snapshots, iterators. `storage.MemEngine` for tests.
- `pkg/kv/kvapi.DB` / `Txn` — what SQL uses. `kvapi.MemDB` is a single-process stand-in for SQL tests.
- RPC: gRPC with a gob codec (`pkg/rpc`), no protoc needed.

## Key space

```
/meta/<range end key>          range descriptors (meta range, range 1)
/sys/...                       node liveness, txn records live next to their anchor key
/t/<tableID>/<indexID>/<cols>  SQL rows (primary index) and secondary index entries
```

SQL key encoding is order-preserving (`pkg/sql/encoding`).

## Transactions

- HLC timestamps. Each txn has read ts = write ts at start; pushes on conflict.
- Writes leave intents (`mvcc` meta with txn id). Txn record lives on the range of the txn's first written key (anchor).
- Commit = 2PC: (1) all intents written (prepare), (2) txn record -> COMMITTED via Raft on anchor range (commit point), (3) async intent resolution.
- Snapshot isolation: first-committer-wins via write-write conflict (write ts pushed above a newer committed version -> retry error).
- Serializable (stretch): read refresh at commit — if write ts > read ts, re-check read spans for newer writes; fail -> retry.
- Uncertainty interval = max clock offset (default 250ms) for reads under clock skew.

## Fault injection

`cmd/chaos` starts N node processes, injects kill -9, network partitions (via the in-process gRPC fault proxy in `pkg/rpc`), and clock skew (HLC offset injection). Histories checked with Porcupine (linearizable registers) and an Elle-style list-append cycle checker (G0/G1c/G-single/G2 anomalies) for SI/serializable.
