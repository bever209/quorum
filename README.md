# Quorum

A replicated, strongly consistent key-value store built on my own implementation of the Raft consensus algorithm in Go. Clients talk to it over gRPC. Every acknowledged write is fsynced on a majority of nodes before the client hears "ok", and reads are linearizable.

The point of the project was to build a distributed system and then **prove it is correct under failure**, not just that it works on a good day. So alongside the server there is a fault-injecting network, a chaos test suite, and a linearizability checker that validates every operation history the tests produce.

![dashboard during a failover](docs/img/dashboard-failover.jpg)

*The React dashboard right after the leader (n4) was killed: n3 won the term 3 election and every node caught back up to the same commit index.*

## Results

Measured on an Apple M3 Pro laptop, real servers over loopback gRPC, fsync on, 64 concurrent clients, 128-byte values (`go run ./cmd/bench`). Raw output is in [`docs/bench/`](docs/bench).

| nodes | reads | ops/s | writes/s | write p50 / p99 | read p50 / p99 |
|---|---|---|---|---|---|
| 3 | 0% | 2,942 | 2,942 | 20.4 / 39.2 ms | |
| 3 | 50% | 4,422 | 2,221 | 20.4 / 40.7 ms | 5.1 / 21.8 ms |
| 3 | 90% | 6,390 | 641 | 19.7 / 34.3 ms | 8.1 / 24.5 ms |
| 5 | 0% | 2,247 | 2,247 | 26.6 / 49.2 ms | |
| 5 | 50% | 3,371 | 1,690 | 25.0 / 50.2 ms | 8.2 / 31.9 ms |
| 5 | 90% | 5,100 | 511 | 24.1 / 43.9 ms | 8.6 / 31.1 ms |

Zero errors in every run.

**Leader failover** (`go run ./cmd/bench -failover 20`, 300 ms election timeout): the leader is killed under load and the clock stops when a client's next write succeeds.

| nodes | client-visible median | max | election median |
|---|---|---|---|
| 3 | 538 ms | 884 ms | 521 ms |
| 5 | 512 ms | 641 ms | 475 ms |

**Correctness:** about 620,000 client operations across the chaos scenarios (network partitions, crash and restart, 10% message loss, 25 ms random delay, all at once) were checked and every history was linearizable. A control test that deliberately reads from a random replica is caught by the checker every time, so the checker is not vacuously passing.

## What's in it

| Package | What it does |
|---|---|
| [`raft/`](raft) | Raft: leader election with **pre-vote** and **check-quorum**, log replication with fast conflict backtracking, a no-op entry on election, **ReadIndex** linearizable reads, snapshots and InstallSnapshot, and **group commit** |
| [`raft/storage.go`](raft/storage.go) | Durable storage: an append-only WAL with CRC32C per record and torn-write recovery, plus atomic-rename state and snapshot files |
| [`kv/`](kv) | The state machine: put, delete, compare-and-swap, with client sessions for **exactly-once** writes across retries |
| [`api/quorum.proto`](api/quorum.proto) | Protobuf definitions for the Raft RPCs and the public KV service |
| [`transport/`](transport), [`server/`](server) | gRPC transport, the server, an HTTP API, and **Prometheus** metrics at `/metrics` |
| [`client/`](client) | Go client with leader discovery, redirects, retries and backoff |
| [`memnet/`](memnet) | In-process network for tests: partitions, drops, delays, crashes |
| [`linearizability/`](linearizability) | A Wing & Gong / Lowe style linearizability checker with memoization (2,000 ops checked in about 9 ms) |
| [`chaos/`](chaos), [`e2e/`](e2e) | Fault-injection tests and end-to-end tests over real gRPC and disk |
| [`dashboard/`](dashboard) | React + TypeScript (Vite, Vitest) live cluster view |
| [`cmd/`](cmd) | `quorumd` server, `quorumctl` CLI, `bench` load and failover benchmark |
| [`deploy/`](deploy) | Dockerfile, docker-compose (5 nodes + Prometheus + dashboard), Kubernetes StatefulSet |

About 4,700 lines of Go (not counting generated code) and 360 lines of TypeScript.

## Run it

Requires Go 1.27+. The dashboard needs Node 22.

```sh
# A 5-node cluster on localhost, data in ./data
scripts/cluster.sh start
export QUORUM_PEERS=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003,n4=127.0.0.1:7004,n5=127.0.0.1:7005

bin/quorumctl put greeting hello
bin/quorumctl get greeting
bin/quorumctl cas greeting hello bye     # compare-and-swap
bin/quorumctl status                     # role, term, commit index per node

scripts/cluster.sh kill 3                # SIGKILL a node (try the leader)
scripts/cluster.sh restart 3             # it recovers from its WAL and catches up

# Dashboard at http://localhost:5173
cd dashboard && npm ci && npm run dev
```

HTTP works too: `curl -X PUT localhost:8001/kv/x -d '{"value":"1"}'`, `curl localhost:8001/metrics`.

With Docker: `docker compose up --build` starts five nodes, Prometheus on :9090 and the dashboard on :5173. For Kubernetes: `kubectl apply -f deploy/k8s/quorum.yaml`. (The Docker and Kubernetes files are checked by CI's image build, but I developed and benchmarked everything on bare processes.)

## Tests

```sh
go test -race -short ./...   # about 20 s: every unit, chaos and e2e test, shorter chaos runs
go test -race ./chaos -v     # the full chaos suite
cd dashboard && npm test
```

What the tests cover:

- **Raft unit tests** (11), on the fault-injecting network: initial election, re-election after a leader partition, pre-vote stops a rejoining node from disrupting a healthy leader, no commits without a quorum, follower and leader crash with recovery from disk, divergent logs being repaired, constant churn on an unreliable network, snapshots and catch-up, and ReadIndex refusing to serve without a quorum.
- **Storage tests**: round trip, a torn final write, a corrupted record, snapshots.
- **Chaos tests**: concurrent clients run gets, puts and CAS while the harness partitions, crashes and restarts nodes and drops or delays messages. Every history goes through the linearizability checker.
- **End-to-end tests** over real gRPC and real disk: every acknowledged write survives four leader kills and a full cluster restart, and histories stay linearizable through repeated leader restarts.

## Write-up

The longer story, including the design decisions, the bugs the tests found, and how group commit gave a 9.7x write speedup, is in [`docs/DESIGN.md`](docs/DESIGN.md).

## License

MIT
