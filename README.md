# Raft KV Store

[![CI](https://github.com/rahul-challa/Raft-KV-Store/actions/workflows/ci.yml/badge.svg)](https://github.com/rahul-challa/Raft-KV-Store/actions/workflows/ci.yml)

A fault-tolerant, linearizable key-value store in Go, built on a from-scratch
implementation of the [Raft](https://raft.github.io/raft.pdf) consensus algorithm.
Every write is replicated to a majority of nodes before it is acknowledged, and the
cluster elects a new leader by itself when the current one fails.

**[Try the live demo](https://rahulchalla.com/Raft-KV-Store/)**: crash or cut off nodes in
a five-node cluster and watch it recover. The demo is this repository's Raft and KV code
compiled to WebAssembly, running in your browser over a simulated network. The server
version uses gRPC.

---

## Features

| Feature | Detail |
|---|---|
| Leader election | Randomised 150–300 ms timeouts; a leader that loses its majority steps down |
| Log replication | AppendEntries with fast log conflict resolution (Raft §5.3) |
| Log compaction | Snapshots and InstallSnapshot for followers that fall behind |
| Retry-safe writes | Session and sequence numbers stop a retried write from applying twice |
| Linearizability | Randomised fault tests checked with [Porcupine](https://github.com/anishathalye/porcupine) |
| Durability | State is flushed to disk before a node votes or acknowledges |

### Measured results

All nodes in one process on one 24-thread machine (Go 1.25, Linux container), talking over
local gRPC with in-memory persistence. Expect different numbers across real machines and disks.

| Measurement | Result |
|---|---|
| Failover after a leader crash, 5 nodes, 40 trials | median 172 ms, 95th percentile 246 ms, maximum 364 ms |
| Writes, 3 nodes, 32 clients | about 600 writes/s, median latency about 50 ms |

---

## Project Layout

```
raft-kv/
├── cmd/
│   ├── server/main.go        # Node entry point (Raft + KV gRPC servers)
│   ├── client/main.go        # CLI: get / put / delete
│   └── demo/main.go          # Browser demo (WebAssembly)
├── internal/
│   ├── raft/
│   │   ├── raft.go           # Raft struct, applier goroutine, persistence
│   │   ├── election.go       # RequestVote RPC + candidate logic
│   │   ├── replication.go    # AppendEntries RPC + leader send loop
│   │   ├── snapshot.go       # InstallSnapshot RPC + log compaction
│   │   ├── log.go            # Log accessors (snapshot-offset aware)
│   │   ├── persister.go      # IPersister interface + in-memory / file implementations
│   │   └── rpc.go            # gRPC server adapter for Raft RPCs
│   ├── kvserver/
│   │   ├── server.go         # KV state machine; applies committed Raft entries
│   │   ├── client.go         # Smart client: leader discovery + retry
│   │   └── grpcserver.go     # gRPC server adapter for KV RPCs
│   ├── sim/                  # Whole cluster over a faulty in-memory network + chaos test
│   └── transport/
│       └── grpc.go           # gRPC dial + connection pool per peer
├── proto/
│   ├── raft.proto            # RequestVote, AppendEntries, InstallSnapshot
│   ├── kv.proto              # Get, Put, Delete
│   ├── raftpb/               # Generated Go code (do not edit)
│   └── kvpb/                 # Generated Go code (do not edit)
├── config/
│   └── cluster.yaml          # Example 3-node cluster config
├── tests/
│   ├── cluster.go            # In-process test cluster harness
│   ├── election_test.go      # Leader election correctness
│   ├── replication_test.go   # Log replication under concurrent writes
│   ├── regression_test.go    # One test per bug found in review
│   ├── fault_test.go         # Leader crash, minority partition, failover latency
│   ├── linearizability_test.go # Porcupine linearizability checker
│   └── snapshot_test.go      # Snapshot + log compaction correctness
├── benchmarks/
│   └── bench_test.go         # Throughput and failover latency benchmarks
└── web/                      # Demo page and its build script
```

---

## Getting Started

### Prerequisites

- Go 1.25.4+
- For regenerating protobuf code: `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`
  (the generated files are already committed so this is optional)

### Build

```bash
git clone https://github.com/rahul-challa/Raft-KV-Store
cd Raft-KV-Store
go build ./...
```

### Run a 3-node cluster with Docker

```bash
docker compose up --build -d
go run ./cmd/client put hello world
docker compose stop node0             # stop any one node
go run ./cmd/client get hello         # still answers
docker compose start node0
```

### Run a 3-node cluster without Docker

Open three terminals:

```bash
# Terminal 1 — node 0
go run ./cmd/server \
  -id 0 \
  -raft-addr localhost:7000 \
  -kv-addr   localhost:8000 \
  -peer localhost:7000 \
  -peer localhost:7001 \
  -peer localhost:7002

# Terminal 2 — node 1
go run ./cmd/server \
  -id 1 \
  -raft-addr localhost:7001 \
  -kv-addr   localhost:8001 \
  -peer localhost:7000 \
  -peer localhost:7001 \
  -peer localhost:7002

# Terminal 3 — node 2
go run ./cmd/server \
  -id 2 \
  -raft-addr localhost:7002 \
  -kv-addr   localhost:8002 \
  -peer localhost:7000 \
  -peer localhost:7001 \
  -peer localhost:7002
```

### Use the CLI client

```bash
# Write a key
go run ./cmd/client put hello world

# Read it back
go run ./cmd/client get hello
# world

# Delete it
go run ./cmd/client delete hello

# Point at a specific cluster
go run ./cmd/client -servers localhost:8000,localhost:8001,localhost:8002 get hello
```

### Observe failover

```bash
# In a 4th terminal, write continuously
while true; do go run ./cmd/client put ts $(date +%s); sleep 0.1; done

# Kill one of the server processes — the cluster re-elects a leader
# and writes resume automatically.
```

---

## Running Tests

`go test -race ./...` runs everything. The suite starts its own in-process clusters.

> **Windows note:** Windows Smart App Control blocks executables compiled into
> `%TEMP%`. Compile the test binary locally first:

```bash
# Compile
go test -c -o ./tests.exe ./tests/    # and ./internal/raft, ./internal/sim

# Run all tests
./tests.exe --test.run=. --test.v --test.timeout=120s

# Run a specific group
./tests.exe --test.run=TestElection --test.v --test.timeout=30s
./tests.exe --test.run=TestFault    --test.v --test.timeout=60s
./tests.exe --test.run=TestLinear  --test.v --test.timeout=30s
./tests.exe --test.run=TestSnapshot --test.v --test.timeout=60s
```

On Linux/macOS `go test ./tests/ -v -timeout 120s` works directly.

### Test inventory

| Test | What it checks |
|---|---|
| `TestElectionBasic` | Single leader elected in a 3-node cluster |
| `TestElectionAfterLeaderCrash` | New leader elected within 600 ms of crash |
| `TestElectionMinorityPartition` | Cluster survives killing a minority (2/5) |
| `TestElectionMajorityPartition` | No leader when majority is down |
| `TestElectionMultipleCrashes` | Two sequential leader crashes, cluster recovers |
| `TestReplicationBasic` | Put → Get round-trip on 3 nodes |
| `TestReplicationDelete` | Delete removes key across cluster |
| `TestReplicationConcurrent` | 5 clients × 20 ops concurrent writes |
| `TestReplicationAfterFollowerRestart` | A restarted follower recovers its state, catches up and counts towards the majority |
| `TestFaultLeaderCrashNoLoss` | Writes before and after crash both survive |
| `TestFaultFailoverLatency` | Failover completes within 1 s, and logs the time taken |
| `TestFaultMinorityPartitionWrites` | Cluster accepts writes with minority down |
| `TestFaultSequentialCrashes` | Two sequential crashes, all data survives |
| `TestLinearizability` | 5 clients × 50 ops verified by Porcupine |
| `TestLinearizabilityUnderFaults` | Same but with a mid-flight leader crash |
| `TestSnapshotBasic` | Reads correct after log is compacted |
| `TestSnapshotNewWritesAfterCompaction` | Overwrites and new writes correct post-snapshot |
| `TestChaosLinearizability` | 6 clients during random crashes, restarts, network cuts and compaction: history is linearizable and replicas converge |
| `TestOverwrittenWriteIsNotAcknowledged` | A write replaced by a new leader is never reported as successful |
| `TestFullRestartRecoversWithoutNewWrites` | After all nodes restart, committed data returns with no new writes |
| `TestSingleNodeCluster` | A one-node cluster elects itself and commits |
| `TestSeparateCLIProcessesAreNotDeduplicated` | Separate CLI runs are not mistaken for retries |
| `TestSnapshotTrimsLogAndKeepsIndexes` | Compaction removes entries without shifting the rest |
| `TestDelayedAppendAfterSnapshot` | A late message overlapping a snapshot is ignored |

### Benchmarks

```bash
go test -c -o ./bench.exe ./benchmarks/
./bench.exe --test.bench=. --test.benchtime=5s --test.v
```

---

## Architecture

```
Client
  │  gRPC (Get/Put/Delete)
  ▼
KVServer ───────────────────────────────────────
  │  Start(command)                apply(ApplyMsg)  │
  ▼                                        ▲        │
Raft ─── AppendEntries ──► Peers    applyCh        │
  │      RequestVote                               │
  │      InstallSnapshot                           │
  └── Persister (WAL / snapshot) ──────────────────┘
```

1. **Client** sends a `Put(k, v)` to any node.
2. **KVServer** calls `Raft.Start(op)` — returns `(logIndex, term, isLeader)`.
   If not the leader, returns `"not leader"` and the client retries on the next node.
3. **Raft leader** appends the entry to its log, replicates via `AppendEntries` to all
   peers, and advances `commitIndex` once a **majority** acknowledge.
4. The **applier goroutine** reads committed entries from the channel and sends them to
   the KV state machine.
5. **KVServer** applies the op, looks up the waiting RPC handler by log index, and
   returns the result to the client, unless a different leader's entry was committed at
   that index. In that case the client retries.

### Retries

Each client has a random session ID and numbers its requests. The state machine remembers
the highest number applied per session, so a write retried after a timeout or failover is
applied once, even if an old copy arrives late.

### Log compaction

When `persister.RaftStateSize()` exceeds the threshold (default 1 MB), the KV server
serialises its entire key-value map + dedup table to a snapshot and calls
`Raft.Snapshot(index, data)`. Raft truncates the log prefix and saves the snapshot
atomically. If a follower falls so far behind that the leader no longer has the needed
log entries, the leader sends an `InstallSnapshot` RPC instead of `AppendEntries`.

---

## Configuration

`config/cluster.yaml` is a reference; the server binary currently reads flags, not
YAML. Relevant flags for `cmd/server`:

| Flag | Default | Description |
|---|---|---|
| `-id` | required | Node ID (0-based, must match index in peer list) |
| `-raft-addr` | required | `host:port` for Raft gRPC traffic |
| `-kv-addr` | required | `host:port` for client KV gRPC traffic |
| `-peer` | required (repeat) | Raft addresses of ALL nodes in order of ID |
| `-data-dir` | `./data` | Directory for durable state files |

---

## Implementation Notes

**Why does a new leader write an empty entry?**
A leader can only directly commit entries from its own term. The empty entry commits
whatever earlier terms left behind, so a restarted cluster recovers without waiting for a
client to write.

**Why 150 ms RPC timeout?**
Election timeout is 150–300 ms. An RPC to a dead peer must fail fast enough that the
leader can still send successful heartbeats within the timeout window.

**Why does only one goroutine send on `applyCh`?**
`InstallSnapshot` hands its snapshot to the applier goroutine. Sending it directly could
place it between older commands that the applier is still delivering.

### Known limits

- Each log change saves the whole uncompacted log. An append-only log file would be faster.
- Reads go through the log, so they cost as much as writes.
- Cluster membership is fixed at start-up.
- Session records are kept forever, so memory grows with the number of clients.
- Connections are not encrypted or authenticated. Run it on a trusted network.

---

## References

- [Raft paper](https://raft.github.io/raft.pdf) — read §§3–5, then §7 for snapshots
- [MIT 6.824 Lab 2](https://pdos.csail.mit.edu/6.824/labs/lab-raft.html) — the labs
  this project is modelled after
- [etcd source](https://github.com/etcd-io/etcd) — production reference
- [Porcupine](https://github.com/anishathalye/porcupine) — linearizability checker used in tests
