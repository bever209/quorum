# Quorum

A replicated, strongly consistent key-value store built on my own implementation of the Raft consensus algorithm in Go. Clients talk to it over gRPC. Every acknowledged write is fsynced on a majority of nodes before the client hears "ok", and reads are linearizable.

The point of the project was to build a distributed system and then **prove it is correct under failure**, not just that it works on a good day. So alongside the server there is a fault-injecting network, a chaos test suite, and a linearizability checker that validates every operation history the tests produce.

![dashboard during a failover and a leadership transfer](docs/img/failover.gif)

*The live dashboard on a 5-node cluster under a steady write load (recorded with [`scripts/record-demo.mjs`](scripts/record-demo.mjs)):*
1. *The leader is killed with SIGKILL. The others notice and elect a new leader in a higher term, and the commit index keeps climbing.*
2. *The dead node restarts and catches up.*
3. *`quorumctl transfer` hands leadership off gracefully. No node goes down, and the new leader takes over in tens of milliseconds instead of an election timeout.*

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

Zero errors in every run. Repeated runs on this laptop vary by about 10%.

**Leader failover** (`go run ./cmd/bench -failover 100`, 300 ms election timeout): the leader is killed under load and the clock stops when a client's next write succeeds.

| nodes | client-visible median | max | election median | model prediction (election median) |
|---|---|---|---|---|
| 3 | 472 ms | 730 ms | 430 ms | 418 ms |
| 5 | 434 ms | 950 ms | 388 ms | 387 ms |

The election times follow a first-principles model (the minimum of n-1 uniform timeouts, plus ticker delay and the fsyncs in the vote path) with a Kolmogorov-Smirnov p of 0.33 and 0.41. Fitting that model is how I found two avoidable delays: gRPC's reconnect backoff left a restarted node without heartbeats for over a second, and each voter fsynced its state twice. Fixing both cut the 3-node election median from 521 ms. Details are in [DESIGN.md](docs/DESIGN.md#checking-the-numbers). Load throughput matches Little's law (64 clients / mean latency) to within 0.7%.

**Planned leader changes** (`go run ./cmd/bench -handoff kill|transfer|remove`, 60 rounds each): one client writes back to back, and unavailability is the longest gap between acknowledged writes (one write, about 12 ms, when nothing happens). Leadership transfer cuts a planned handoff from an election timeout to a few disk writes.

| nodes | kill the leader | graceful handoff | leader removes itself (before / now) |
|---|---|---|---|
| 3 | 452 ms (p95 629) | 61 ms (p95 70) | 503 ms (p95 647) / 46 ms (p95 50) |
| 5 | 438 ms (p95 578) | 73 ms (p95 83) | 439 ms (p95 602) / 65 ms (p95 76) |

Medians, with p95 in parentheses. Details and the time to the new leader are in [DESIGN.md](docs/DESIGN.md#leadership-transfer).

**Correctness:** about 620,000 client operations across the chaos scenarios (network partitions, crash and restart, 10% message loss, 25 ms random delay, all at once) were checked and every history was linearizable. A control test that deliberately reads from a random replica is caught by the checker every time, so the checker is not vacuously passing. The checker itself agrees with a brute-force checker written from the definition on 60,000 small random histories.

## What's in it

| Package | What it does |
|---|---|
| [`raft/`](raft) | Raft: leader election with **pre-vote** and **check-quorum**, log replication with fast conflict backtracking, a no-op entry on election, **ReadIndex** linearizable reads, snapshots and InstallSnapshot, and **group commit** |
| [`raft/transfer.go`](raft/transfer.go) | **Leadership transfer** (dissertation 3.10): the leader stops taking writes, catches the target up and sends TimeoutNow; used when the leader removes itself, on graceful shutdown, and by `quorumctl transfer` |
| [`raft/membership.go`](raft/membership.go) | **Dynamic membership** with single-server changes (Raft dissertation, chapter 4): new servers join as non-voting **learners** and are promoted once caught up; any server can be removed, including the leader |
| [`raft/storage.go`](raft/storage.go) | Durable storage: an append-only WAL with CRC32C per record and torn-write recovery, plus atomic-rename state and snapshot files |
| [`kv/`](kv) | The state machine: put, delete, compare-and-swap, with client sessions for **exactly-once** writes across retries |
| [`api/quorum.proto`](api/quorum.proto) | Protobuf definitions for the Raft RPCs, the public KV service and the Admin (membership) service |
| [`transport/`](transport), [`server/`](server) | gRPC transport, the server, an HTTP API, and **Prometheus** metrics at `/metrics` |
| [`client/`](client) | Go client with leader discovery, redirects, retries and backoff |
| [`memnet/`](memnet) | In-process network for tests: partitions, drops, delays, crashes |
| [`linearizability/`](linearizability) | A Wing & Gong / Lowe style linearizability checker with memoization (2,000 ops checked in about 9 ms), tested against a brute-force checker |
| [`chaos/`](chaos), [`e2e/`](e2e) | Fault-injection tests and end-to-end tests over real gRPC and disk |
| [`dashboard/`](dashboard) | React + TypeScript (Vite, Vitest) live cluster view |
| [`cmd/`](cmd) | `quorumd` server, `quorumctl` CLI, `bench` load and failover benchmark |
| [`deploy/`](deploy) | Dockerfile, docker-compose (5 nodes + Prometheus + dashboard), Kubernetes StatefulSet |

About 6,400 lines of Go (not counting generated code) and 360 lines of TypeScript.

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

### Add and remove nodes

The cluster's membership can change while it runs, one server at a time.

```sh
# Start a new node in join mode. It is not a member yet and will not start elections.
bin/quorumd --id n6 --join --peers n6=127.0.0.1:7006 --http 127.0.0.1:8006 --data ./data/n6 &
export QUORUM_PEERS=$QUORUM_PEERS,n6=127.0.0.1:7006

bin/quorumctl add n6 127.0.0.1:7006   # joins as a learner, promoted to voter once caught up
bin/quorumctl members                 # voters and learners, as the leader sees them
bin/quorumctl remove n2               # any member, including the current leader
bin/quorumctl transfer n3             # hand leadership to n3 (no argument: the most caught-up voter)
```

Removing the leader hands leadership to a remaining voter instead of waiting for an election. So does stopping `quorumd` with SIGTERM or Ctrl-C (a second signal stops it at once). `scripts/cluster.sh kill` sends SIGKILL, which skips the handoff.

`add` returns once the promotion has committed (it waits up to 60 s by default). It fails if another change is still in progress, or if the new node does not catch up within the timeout, in which case the learner is removed again. Keep `--join` on that node's command line when you restart it. `/status` shows `voters`, `learners`, `config_index` and `config_pending`.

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
- **Membership tests** (14): a new node catches up as a learner and becomes a voter that the quorum then depends on; a caught-up learner plus the leader cannot commit in a 3-voter cluster; removing a follower (which keeps running and must not disrupt); removing the leader; a leader whose removal is pending does not count itself; growing 3 to 5 and shrinking back to 3; a second change is refused while one is pending; a change during a partition, with the minority leader's uncommitted change rolled back after healing; a full restart restores the config from the log and from a snapshot; plus direct checks of the leader-side rules, config rollback on log truncation, snapshot config, and that a joining node never campaigns.
- **Leadership transfer tests** (7, plus 3 end-to-end): transfer to a named follower and to an automatically chosen one (never a partitioned voter or a learner); a target 1,500 entries behind is caught up first; proposals are refused during a transfer and a client's retry succeeds; a transfer to an unreachable target times out and the old leader carries on; a leader that removes itself hands over within one election timeout; graceful `Stop` hands over; and the transfer flag lifts leader stickiness without weakening it for ordinary elections or the log check.
- **Storage tests**: round trip, a torn final write, a corrupted record, snapshots.
- **Chaos tests**: concurrent clients run gets, puts and CAS while the harness partitions, crashes and restarts nodes and drops or delays messages. Every history goes through the linearizability checker. One scenario also changes membership the whole time: from a pool of 6 nodes it adds and removes voters (the leader included), keeping 3 to 5, and transfers leadership at random, and at the end checks that every member agrees on one committed config.
- **End-to-end tests** over real gRPC and real disk: every acknowledged write survives four leader kills and a full cluster restart, histories stay linearizable through repeated leader restarts, and a node started with `--join` is added through the Admin RPC, the leader is removed, and the new config and data survive a full restart.

## Write-up

The longer story, including the design decisions, a safety proof for single-server membership changes, the failover model and the other numeric checks, the bugs the tests found, how group commit gave a 9.7x write speedup, and how membership changes work, is in [`docs/DESIGN.md`](docs/DESIGN.md).

## License

MIT
