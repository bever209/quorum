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

## Membership changes

The cluster can add and remove servers while it runs. I used single-server changes from chapter 4 of Diego Ongaro's dissertation, not joint consensus: each change adds or removes exactly one voter.

**Why one server at a time is safe.** Take an old config with N voters and a new one with N+1 (or N-1). Any majority of the old config and any majority of the new one share at least one server. So there is never a moment where two disjoint groups can each elect a leader or each commit an entry, no matter which servers have switched to the new config yet. That is what lets each server switch on its own, without coordination.

**The rules, as implemented** (`raft/membership.go`):

1. A configuration is a log entry of its own type (`EntryConfig`, JSON voters, learners and addresses).
2. Every server uses the latest configuration in its log, committed or not. A server switches the moment it appends the entry, not when it commits.
3. If a config entry is truncated (a new leader overwrites it), the server goes back to the previous config: the latest config entry still in its log, else the one in its snapshot. I check this by recomputing the config after any truncation that reaches the current config's index.
4. A snapshot stores the config as of the snapshot's index (not the latest one, which may come later and be uncommitted). It is written in the snapshot header on disk and sent with InstallSnapshot, so a restart or a new follower restores it.
5. The leader accepts at most one uncommitted config entry. A second change is refused with `ErrConfigPending`.
6. A new leader must commit an entry in its own term before it may start a change (`ErrNoTermCommit`). This is the fix for the bug Ongaro described in 2015: without it, a change from an old term that never committed and a new change could together allow two disjoint majorities. The no-op every leader appends on election satisfies this quickly.
7. Every quorum uses the current voter set: commit index advancement, votes in pre-vote and real elections (only grants from current voters count), check-quorum, and ReadIndex acknowledgements.

**Adding a server: the learner step.** A brand new server has an empty log. If it became a voter right away, a 3-node cluster would become 4 with quorum 3, and until the new server caught up, losing any one old server would stop all commits. So `AddServer` first commits a config with the new server as a learner. A learner gets the log and snapshots like any follower, but it never counts toward a quorum and never starts an election. The rule I chose for promotion: the learner's `matchIndex` must be within 128 entries of the leader's last index on 3 checks in a row, one heartbeat apart. Then the leader commits a second config that makes it a voter. If that has not happened after 20 election timeouts (6 s with the default 300 ms), the add is aborted and a config without the learner is proposed. The dissertation suggests counting rounds of replication against an election timeout, which handles a fast-moving log better; a fixed lag in entries was simpler to reason about and test. All three numbers are settings in `raft.Config`.

A server that will join is started with `--join`. It then has no config at all, so it is not a voter in its own eyes and never campaigns. It sits idle until the leader starts replicating to it, and learns the cluster (including every member's address) from the config entries it receives.

**Removing a server, including the leader.** The leader stops replicating to a removed server as soon as it appends the entry. That server never learns it was removed. It keeps timing out and asking for pre-votes, which the other servers refuse because they hear from a live leader. Even if it got past pre-vote during an election, it could not win: its log lacks the committed removal, and the overlap argument above means not enough servers would vote for it. Servers that do know they are outside the config, and learners, never start elections at all.

A leader that removes itself keeps leading until the entry commits. During that time it does not count itself in any majority: not for commits, check-quorum or ReadIndex. Once the entry commits it steps down. It is outside the config, so it will not campaign again, and the remaining servers elect a new leader after one election timeout.

**Things I found while building it.**

- The removed follower being "permanently confused" surprised me at first. The dissertation accepts this, and the test `TestRemoveFollower` checks that a removed node left running for many election timeouts does not change the leader's term and never runs a real election.
- When the leader removes itself, it steps down right after the commit, before any follower hears about the new commit index. So the followers commit the entry only when the next leader commits its no-op. That costs one election timeout of unavailability. A leadership transfer (TimeoutNow) would avoid it; I did not implement that.
- The first version of `quorumd --listen` replaced this node's advertised address with its bind address in the peer map. With fixed membership that was harmless, but config entries now carry addresses, so in Docker other nodes would have tried to dial `0.0.0.0`. I found this by reading the code, not with a test, and fixed it by keeping the bind address separate.
- The initial config is not a log entry; it comes from `--peers`. So every initial node must be started with the same `--peers`, and a node that joined must keep `--join` on restart. Otherwise, if it restarted before receiving any config entry, it would treat its `--peers` list as the cluster.

**How it is tested.** Unit tests on the in-memory network cover adding a node that catches up and becomes a voter the quorum depends on, removing a follower, removing the leader (including the case where its removal must wait for the new majority), growing 3 to 5 and shrinking back, a second change refused while one is pending, a change during a partition whose minority-side entry is rolled back after healing, and restart restoring the config from both the log and a snapshot. A chaos scenario keeps adding and removing servers (6-node pool, 3 to 5 voters, leader included) while clients run under partitions, crashes and, in one variant, 10% message loss, and every history goes through the linearizability checker. An end-to-end test does the same steps over real gRPC and disk.

To check the tests can fail, I broke one rule at a time and ran the membership tests:

| rule broken | tests that failed |
|---|---|
| learners counted toward the commit quorum | `TestLearnerDoesNotCountTowardCommit` |
| two uncommitted changes allowed | `TestConfigChangeRejectedWhilePending`, `TestConfigChangeRules` |
| a leader being removed counts itself | `TestRemoveLeaderNeedsNewMajority` |
| no current-term commit required | `TestConfigChangeRules` |
| servers outside the config may campaign | `TestJoiningNodeDoesNotCampaign`, `TestAddServerCatchesUpAndBecomesVoter` |
| no config rollback on truncation | `TestConfigRevertsOnTruncation`, `TestSnapshotRecordsConfig` |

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

- Leadership transfer (TimeoutNow), so a leader that removes itself, or is about to be restarted, can hand over without an election timeout.
- Leader leases for reads without a heartbeat round, at the cost of trusting clocks.
- Run the chaos suite under a deterministic simulator so any failure can be replayed exactly.
