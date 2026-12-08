# Quorum: design and lessons

## Goal

Build a key-value store that keeps working when machines crash and networks misbehave, and never returns a wrong answer while doing it. "Wrong" has a precise meaning here: the history of operations clients observe must be **linearizable**, meaning it looks as if every operation happened instantly at some point between when it was sent and when it returned.

## Architecture

```
   client (Go lib / quorumctl / dashboard)
        │  gRPC KV.Put / Get / CompareAndSwap          HTTP /kv /status /metrics
        ▼
 ┌──────────────── node ────────────────┐
 │ server   ─ kvService, HTTP, metrics  │
 │ kv.Store ─ sessions, waiters, state  │◀── ApplyMsg ── applier goroutine
 │ raft.Node                            │
 │   ticker      elections, pre-vote    │
 │   replicator  one goroutine per peer │──── gRPC Raft.AppendEntries / RequestVote / InstallSnapshot ───▶ peers
 │   persister   group commit to WAL    │
 │ FileStorage  wal │ state.json │ snap │
 └──────────────────────────────────────┘
```

A write goes: client → leader's `kv.Store.Write` → `raft.Propose` appends to the in-memory log → the persister fsyncs it → replicators send it to followers, who fsync it too → once a majority has it durably, the leader advances the commit index → the applier applies it to the map and wakes the waiting request.

## Decisions worth explaining

**Pre-vote and check-quorum.** Plain Raft lets a node that was partitioned away keep bumping its term, then force a healthy leader to step down when it rejoins. With pre-vote, a node first asks "would you vote for me?" without changing any terms, and only runs a real election if a majority says yes. Check-quorum is the other half: a leader that hasn't heard from a majority for two election timeouts steps down by itself, so a leader stuck on the minority side of a partition stops accepting work.

**Reads go through ReadIndex, not the log.** Putting every read in the log would be correct but slow. Instead the leader records its commit index, confirms it is still the leader with one round of heartbeats, waits until that index is applied, then answers. This is why reads have a p50 of 5 to 9 ms while writes, which need an fsync on a majority, sit around 20 ms.

**Exactly-once writes.** A client that times out has to retry, and a retried put or CAS must not apply twice. Each client has an ID and numbers its requests. The state machine remembers the last sequence number and result per client, so a duplicate returns the saved result. Because this table lives in the state machine, it is replicated and included in snapshots like everything else.

**The WAL format.** Each record is `[length][CRC32C][payload]`. On startup, replay stops at the first record that is short or fails its checksum, because that is what a crash in the middle of a write looks like. State and snapshots are written to a temp file, fsynced, renamed into place, and then the directory is fsynced, so they are either the old version or the new one and never half-written.

## Group commit: 153 to 1,479 writes/s

The first version called fsync once per proposed entry, while holding the node's lock. On macOS a real flush (`F_FULLFSYNC`) takes several milliseconds, so with 32 clients the store did **153 writes/s at a p50 of about 190 ms**.

The fix was to take disk writes out of the request path. Proposals now only append to the in-memory log and signal a persister goroutine. The persister grabs everything that arrived since its last flush, writes it in one batch, does one fsync, and then publishes the new `persistedIndex`. The leader counts its own log toward the commit majority only up to `persistedIndex`, which keeps the safety rule (a majority must have the entry *on disk*) intact.

There was one subtle part. If the log gets truncated (a new leader overwrites conflicting entries) or compacted by a snapshot while the persister is mid-batch, the persister could write stale entries. A generation counter, bumped on every truncation and snapshot, lets it notice and redo the batch.

Result with the same 32 clients: **1,479 writes/s at a p50 of 20 ms, about 9.7x faster.** With 64 clients a 3-node cluster reaches 2,942 writes/s.

## Bugs the tests found

These are the ones worth writing down, because each was found by a test and not by reading the code.

1. **Acknowledging an uncommitted write.** In a live test on the real cluster, a follower that didn't know who the leader was answered with an empty redirect hint. The client read that as success. The fix was an explicit `not_leader` field in the protobuf responses, client handling for it, and an end-to-end test that kills leaders mid-write and then checks every acknowledged write is still there. That test failed 3 out of 3 times on the old code and passes now.
2. **A data race in AppendEntries.** The handler changed a field on the incoming request struct while building its reply. The race detector caught it in the chaos tests.
3. **Pre-vote stepping down too late.** The step-down check compared the reply term with `term+1` instead of `term`, so a node could stay a pre-candidate after seeing a newer term.
4. **A control test that couldn't fail.** The first "the checker should catch stale reads" experiment read from deposed leaders. Check-quorum makes those leaders step down so quickly that no stale read ever happened, so the control passed when it should have failed. Reading from a random replica produces real stale reads, and the checker catches them.
5. **Failover stuck at about 970 ms.** Elections finished in about 500 ms, but clients took twice as long to notice. The client kept following stale hints back to the dead leader with growing backoff. It now remembers which nodes it has already tried in the current sweep and follows each hint only once. Client-visible failover dropped to within about 20 to 40 ms of the election time.

## The linearizability checker

The checker takes the full history (call time, return time, input, output) and searches for an order of operations that matches a sequential key-value map while respecting real time. It checks each key on its own, since operations on different keys don't interact. It uses the Wing & Gong search with Lowe's memoization: the search state is the set of operations already placed plus the current value, and states it has already ruled out are cached. An operation whose result the client never saw (it timed out) is treated as possibly happening at any point after its call, or never. That is necessary for histories with crashes, and it is also what makes the problem hard in general.

## What I'd do next

- Membership changes (joint consensus) so nodes can be added without a restart.
- Leader leases for reads without a heartbeat round, at the cost of trusting clocks.
- Run the chaos suite under a deterministic simulator so any failure can be replayed exactly.
