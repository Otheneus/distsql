# distsql

A distributed SQL database in Go, built from scratch: a small CockroachDB.
Data is split into ranges, each range is replicated with Raft, transactions are
MVCC with snapshot isolation (serializable as an option) and two-phase commit
across ranges, and SQL goes through a cost-based planner and a vectorized
executor. Clients connect over the PostgreSQL wire protocol, so `psql` and any
Postgres driver work.

```
pgwire   pkg/pgwire             Postgres v3 protocol (simple + extended query, binary formats, cancel)
sql      pkg/sql/...            parser -> catalog + leases -> cost-based optimizer -> vectorized executor
kv       pkg/kv                 ranges, DistSender, txn coordinator (2PC), splits, rebalancing
mvcc     pkg/mvcc, pkg/hlc      versioned keys, write intents, uncertainty, hybrid logical clock
raft     pkg/raft, pkg/rpc      multi-raft (one group per range) over gRPC
storage  pkg/storage/lsm        LSM tree: WAL, memtable, SSTables, bloom filters, block cache, compaction
chaos    pkg/chaos/check        Elle-style anomaly checker, Porcupine linearizability, bank invariant
```

See [DESIGN.md](DESIGN.md) for the key space and the transaction protocol.

## Results

All on one laptop (i9-13900H, 20 threads, WSL2, ext4 on a virtual disk where one fsync takes ~8.8 ms). Nodes are local processes with the LSM engine and fsync on every Raft append, replication factor 3. Raw output in [results/](results/).

**TPC-C-like workload** (`cmd/bench`: the five TPC-C transactions at the standard mix, 16 warehouses, 1,000 items, 100 customers per district, 16 client connections with no think time, 60 s after 5 s warmup):

| Cluster | Throughput | tpmC (NewOrder/min) | p99 (all txns) | NewOrder p50 / p99 | Payment p50 / p99 | Errors |
|---|---|---|---|---|---|---|
| 3 nodes | 40.7 txn/s | 1,104 | 934 ms | 440 / 1,101 ms | 385 / 782 ms | 0 |
| 5 nodes | 40.8 txn/s | 1,089 | 1,281 ms | 397 / 1,484 ms | 342 / 1,185 ms | 0 |

Five nodes are no faster than three here: every node shares the same virtual disk, and the data set fits in one range, so one Raft group does all the writes. These are single-machine numbers, not a scaling result.

**Recovery after kill -9 of the leaseholder** (5 nodes, same workload, the node holding the lease of the only range killed 20 s in): throughput fell to 6 txn/s for about 1 second and was back at the pre-kill rate within about 2 seconds (Raft election plus lease acquisition); 3 of 2,251 transactions failed (connections to the killed node).

**Fault injection** (`cmd/chaos`, 5 in-process nodes on the LSM engine, small ranges so data spans 5-6 ranges, each run 15 s of list-append + bank transactions while the nemesis kills/restarts nodes, partitions and isolates nodes, and skews clocks):

| Runs | Isolation checked | Committed txns | Indeterminate | Faults injected | Anomalies | Stalled runs (> 2 min) |
|---|---|---|---|---|---|---|
| 40 | snapshot isolation (mixed SI + serializable txns) | 5,497 | 145 | 216 | 0 | 0 (longest run 23 s) |
| 20 | serializable | 2,586 | 88 | 109 | 0 | 0 (longest run 24 s) |

The chaos runs found two liveness bugs, both fixed: (1) a Raft leader that stepped down left its uncommitted proposals waiting forever, and the KV layer held key latches until they resolved, so keys on a quiet range stayed blocked; step-down now fails them as ambiguous. (2) A range lookup that met an intent left by a split whose node was killed tried to push that transaction, which needed another range lookup, which met the same intent: unbounded recursion at full CPU. Range lookups are now inconsistent reads that skip intents (as in CockroachDB); a stale answer is corrected by the RangeKeyMismatch retry.

**Storage engine** (`go test -bench` in `pkg/storage/lsm`, 16-byte keys, 100-byte values): 4.8 µs/put, 4.5-5.6 µs/get (200k keys), 215-254 ns for a missing key (99% skipped by the bloom filter), group commit of 174 writes per fsync under parallel sync writes.

How the throughput got here: the first end-to-end run did 0.5 txn/s. Profiling found (1) descriptor leases re-written through Raft every 50 ms, (2) one Raft round per written row (now buffered and sent once per range at commit), (3) intents resolved one at a time after commit (now one batch per range), (4) the Raft leader fsyncing before sending to followers (now overlapped), and (5) every read waiting for the Raft node lock, which is held across fsyncs (now lock-free status plus leader-lease reads that skip the heartbeat round while a quorum acknowledged the leader recently).

## What's in it

**Storage (`pkg/storage/lsm`)**: write-ahead log with CRC32C framing, group commit and torn-tail recovery; concurrent skiplist memtable; SSTables with prefix-compressed blocks, restart points, per-table bloom filters (0.85% false positives at 10 bits/key) and a sharded LRU block cache; MANIFEST-based version set; leveled compaction that respects open snapshots; write stalls under L0 pressure.

**Replication (`pkg/raft`)**: Raft from scratch: pre-vote, check-quorum, pipelined log replication, snapshots and log compaction, single-server membership changes with learner catch-up, leadership transfer, ReadIndex reads. Many groups per node share one transport. The leader sends entries to followers before its own fsync, so the disk writes overlap.

**Ranges and transactions (`pkg/kv`)**: ranges split automatically by size (or by `AdminSplit`), descriptors live in a meta range, and the DistSender routes and retries across splits and leader changes. A simple allocator keeps 3 replicas (learner -> snapshot -> voter) and moves replicas when nodes join or die.
Transactions use HLC timestamps with an uncertainty interval, write intents, a txn record with heartbeats, and conflict resolution by pushing (readers push timestamps, writers wait or wound). Writes are buffered on the coordinator and sent in one parallel round per range; commit is two-phase: intents everywhere, then the txn record flips to COMMITTED through Raft (the commit point), then intents are resolved in one batch per range. Snapshot isolation is first-committer-wins; serializable adds read refresh at commit. A timestamp cache keeps writes from landing under reads that were already served.

**SQL (`pkg/sql`)**: hand-written parser; tables and indexes stored as order-preserving KV keys; a cost-based optimizer that picks access paths (full scan / primary span / secondary index, covering or with an index join), orders joins with dynamic programming, chooses hash vs lookup join, removes sorts an index already provides and pushes down limits (`EXPLAIN` / `EXPLAIN ANALYZE`). The executor runs on column batches of 1024 rows: scans, filters, projections, hash joins (inner/left/right/full), lookup joins, hash aggregation, distinct, sort and top-K, set operations. DML keeps every secondary index in sync; `ON CONFLICT` / `UPSERT` / `RETURNING` work.
**Online schema changes**: `CREATE INDEX`, `ALTER TABLE ADD INDEX / ADD COLUMN / DROP COLUMN` run while writes continue, F1-style: delete-only -> write-only -> chunked backfill -> public, with descriptor leases so at most two versions are in use at once.

**Fault injection (`cmd/chaos`)**: an in-process cluster runs Elle-style list-append transactions and bank transfers while a nemesis kills and restarts nodes, partitions the network (minority/majority and single-node isolation) and skews clocks within the max offset. Every history is checked for G0, G1a/b/c, G-single, lost updates and (for serializable runs) G2, plus a constant-total bank invariant.

## Run it

Needs Go 1.26+.

```sh
go build -o bin/ ./cmd/...
# three nodes
bin/distsql -id 1 -data d1 -listen 127.0.0.1:7001 -sql 127.0.0.1:26257 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -bootstrap 1,2,3 &
bin/distsql -id 2 -data d2 -listen 127.0.0.1:7002 -sql 127.0.0.1:26258 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -bootstrap 1,2,3 &
bin/distsql -id 3 -data d3 -listen 127.0.0.1:7003 -sql 127.0.0.1:26259 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -bootstrap 1,2,3 &
psql "postgres://root@127.0.0.1:26257/defaultdb?sslmode=disable"
```

```sql
CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT, balance FLOAT);
CREATE INDEX accounts_owner ON accounts (owner) STORING (balance);
INSERT INTO accounts VALUES (1, 'ada', 100), (2, 'bob', 50);
EXPLAIN SELECT balance FROM accounts WHERE owner = 'ada';
BEGIN ISOLATION LEVEL SERIALIZABLE;
UPDATE accounts SET balance = balance - 10 WHERE id = 1;
UPDATE accounts SET balance = balance + 10 WHERE id = 2;
COMMIT;
```

Tests, benchmarks, chaos:

```sh
go test -race ./...
scripts/run_benchmarks.sh 16 60s     # TPC-C-like at 3 and 5 nodes + kill -9 recovery -> results/
go run ./cmd/chaos -runs 50 -dur 15s # randomized fault-injection runs -> chaos-runs/summary.json
```

## Limits

Honest list of what is simplified or missing:

- One machine only was used for every number here; nodes are local processes, so network latency is ~0 and fsync dominates.
- No follower reads, no parallel commits, no 1PC fast path; every write txn pays txn-record + intents + commit (3 Raft rounds).
- Locking reads (`SELECT FOR UPDATE`) are parsed but not implemented; hot rows are handled optimistically (retries).
- Chaos runs use the in-process cluster (killed nodes keep their engine; no torn writes). Real-process kill -9 is exercised by the recovery benchmark only.
- SQL gaps: no correlated subqueries, CTEs, window functions, foreign keys, CHECK constraints or savepoints; DECIMAL is float64 rounded to scale; schema changes are not resumed if their node dies.
- Raft: no joint consensus (one membership change at a time), snapshots sent as one message.
