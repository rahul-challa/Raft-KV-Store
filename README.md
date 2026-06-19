# Raft KV Store

A fault-tolerant, linearizable distributed key-value store built from scratch in Go.
A cluster of nodes reaches consensus using the [Raft](https://raft.github.io/raft.pdf)
algorithm. Any node accepts client requests; they are forwarded to the current leader,
replicated to a majority, and then acknowledged — with automatic failover if the leader
crashes.

This is architecturally identical to [etcd](https://github.com/etcd-io/etcd), the
backing store for Kubernetes.

---

## Features

| Feature | Detail |
|---|---|
| Leader election | Randomised election timeouts (150–300 ms); ~200 ms typical failover |
| Log replication | AppendEntries with fast log conflict resolution (Raft §5.3) |
| Log compaction | Snapshot + InstallSnapshot; bounded storage under sustained writes |
| Exactly-once semantics | Client-ID + request-ID deduplication in the KV state machine |
| Linearizability | Verified with the [Porcupine](https://github.com/anishathalye/porcupine) checker |
| Durable persistence | Atomic-write file persister; in-memory persister for tests |
| gRPC transport | Connection pool with per-RPC timeouts; all peer RPCs are non-blocking |

---

## Project Layout

```
raft-kv/
├── cmd/
│   ├── server/main.go        # Node entry point (Raft + KV gRPC servers)
│   └── client/main.go        # CLI: get / put / delete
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
│   ├── fault_test.go         # Leader crash, minority partition, failover latency
│   ├── linearizability_test.go # Porcupine linearizability checker
│   └── snapshot_test.go      # Snapshot + log compaction correctness
└── benchmarks/
    └── bench_test.go         # Throughput and failover latency benchmarks
```

---

## Getting Started

### Prerequisites

- Go 1.21+
- For regenerating protobuf code: `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`
  (the generated files are already committed so this is optional)

### Build

```bash
git clone https://github.com/YOUR_USERNAME/raft-kv
cd raft-kv

# Update the module path to match your fork (optional)
# go mod edit -module github.com/YOUR_USERNAME/raft-kv

go build ./...
```

### Run a 3-node local cluster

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
# in ~200 ms and writes resume automatically.
```

---

## Running Tests

The test suite spins up in-process clusters (no external processes needed).

> **Windows note:** Windows Smart App Control blocks executables compiled into
> `%TEMP%`. Compile the test binary locally first:

```bash
# Compile
go test -c -o ./tests.exe ./tests/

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
| `TestReplicationAfterFollowerRestart` | Lagging follower catches up after restart |
| `TestFaultLeaderCrashNoLoss` | Writes before and after crash both survive |
| `TestFaultFailoverLatency` | Failover completes in ≤ 300 ms |
| `TestFaultMinorityPartitionWrites` | Cluster accepts writes with minority down |
| `TestFaultSequentialCrashes` | Two sequential crashes, all data survives |
| `TestLinearizability` | 5 clients × 50 ops verified by Porcupine |
| `TestLinearizabilityUnderFaults` | Same but with a mid-flight leader crash |
| `TestSnapshotBasic` | Reads correct after log is compacted |
| `TestSnapshotNewWritesAfterCompaction` | Overwrites and new writes correct post-snapshot |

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
KVServer ──────────────────────────────────────────────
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
   returns the result to the client.

### Exactly-once delivery

Every client request carries a `(clientID, requestID)` pair. The KV server tracks the
last applied `requestID` per client. If a request is retried (e.g., after a timeout
during failover) and has already been applied, the response is returned immediately
without re-applying the mutation.

### Log compaction

When `persister.RaftStateSize()` exceeds the threshold (default 8 MB), the KV server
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

**Why no no-op entry after election?**
New writes from clients naturally play the same role: the first current-term entry
committed by the new leader piggybacks the commit of any previous-term entries.

**Why 150 ms RPC timeout?**
Election timeout is 150–300 ms. An RPC to a dead peer must fail fast enough that the
leader can still send successful heartbeats within the timeout window.

**Deadlock hazard (fixed):**
`InstallSnapshot` releases `rf.mu` *before* sending on `applyCh`. If it held the lock,
the KV applier draining the channel would call back into `rf.Snapshot → rf.mu.Lock()`
and deadlock.

---

## References

- [Raft paper](https://raft.github.io/raft.pdf) — read §§3–5, then §7 for snapshots
- [MIT 6.824 Lab 2](https://pdos.csail.mit.edu/6.824/labs/lab-raft.html) — the labs
  this project is modelled after
- [etcd source](https://github.com/etcd-io/etcd) — production reference
- [Porcupine](https://github.com/anishathalye/porcupine) — linearizability checker used in tests
