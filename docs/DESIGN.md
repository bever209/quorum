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

**Pre-vote and check-quorum.** Plain Raft lets a node that was partitioned away keep bumping its term, then force a healthy leader to step down when it rejoins. With pre-vote, a node first asks "would you vote for me?" without changing any terms, and only runs a real election if a majority says yes. Check-quorum is the other half: a leader that hasn't heard from a majority for two election timeouts steps down by itself, so a leader stuck on the minority side of a partition stops accepting work. Real votes also have leader stickiness (dissertation 4.2.3): a server that heard from a leader within the minimum election timeout ignores a RequestVote for a newer term and does not adopt that term. Pre-vote already stops most disruptions; stickiness covers servers that skip pre-vote or slip past it, and it is the rule a leadership transfer has to get around (see below).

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

**Why one server at a time is safe.** Here is the argument in full, because the rest of the design leans on it.

*Notation.* A configuration is its set of voters. A majority (quorum) of a set X is any Q ⊆ X with |Q| > |X|/2, that is |Q| ≥ floor(|X|/2) + 1. This is what `quorum()` computes: `len(Voters)/2 + 1`.

*Lemma.* Let C and C' be voter sets that differ by one server. Then every majority Q1 of C and every majority Q2 of C' share at least one server.

*Proof.* Both Q1 and Q2 are subsets of C ∪ C'. If they were disjoint, then |Q1| + |Q2| ≤ |C ∪ C'|. So it is enough to show |Q1| + |Q2| > |C ∪ C'|. Let n = |C|. We use floor(n/2) + floor((n+1)/2) = n for every integer n ≥ 0.

- Add (C' = C ∪ {s}). Then |C ∪ C'| = n + 1, |Q1| ≥ floor(n/2) + 1 and |Q2| ≥ floor((n+1)/2) + 1. So |Q1| + |Q2| ≥ n + 2 > n + 1. Concretely: n = 2m gives (m+1) + (m+1) = 2m + 2 > 2m + 1; n = 2m+1 gives (m+1) + (m+2) = 2m + 3 > 2m + 2.
- Remove (C' = C \ {s}, n ≥ 2). Then |C ∪ C'| = n, |Q1| ≥ floor(n/2) + 1 and |Q2| ≥ floor((n-1)/2) + 1. So |Q1| + |Q2| ≥ (n - 1) + 2 = n + 1 > n. Concretely: n = 2m gives (m+1) + m = 2m + 1 > 2m; n = 2m+1 gives (m+1) + (m+1) = 2m + 2 > 2m + 1.

In every case the sum is larger than the union, so Q1 ∩ Q2 is not empty. ∎

The lemma is tight: a change of two servers breaks it. With C = {a, b, c} and C' = {a, b, c, d, e}, the sets {a, b} and {c, d, e} are majorities of C and C' and are disjoint. That is why joint consensus exists for larger changes.

*Consequence: one leader per term.* A server votes at most once per term (`votedFor` is on disk before the vote is sent). A candidate counts only grants from voters of the configuration it is using. Suppose two servers both became leader of term t, one counting votes against C and one against C', where C and C' are equal or differ by one server. Their two sets of voters are majorities of C and C', so by the lemma some server is in both, and it voted twice in term t, which is impossible. The same overlap is what carries Raft's Leader Completeness proof (§5.4.3) across a change: the majority that stored a committed entry and the majority that elects any later leader overlap, and the server in the overlap only votes for a candidate whose log is at least as up to date as its own. In particular, a server whose log lacks the latest committed configuration C cannot win: it needs a majority of its own older configuration, which differs from C by one server, and that majority overlaps the majority of C that stores C.

The lemma only covers two configurations that differ by one server. Rules 5 and 6 in the list below are what make that the only case that can arise.

*Rule 5: one uncommitted change at a time.* If a leader could append C1 and then C2 before C1 commits, different servers could at the same moment be using C0, C1 and C2. C0 and C2 can differ by two servers, and the lemma no longer applies (the {a, b, c} to {a, b, c, d, e} example above). Refusing a second change while one is uncommitted means that at any moment the configurations in use are the last committed one and at most one newer one, a single step apart.

*Rule 6: commit an entry of the current term before changing the configuration.* Rule 5 is not enough across leader changes, because "uncommitted" is judged by each leader separately. Diego Ongaro reported this on the raft-dev mailing list in July 2015 (["bug in single-server membership changes"](https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E)); the fix is this rule, and the [dissertation's README](https://github.com/ongardie/dissertation) points to that post. The shape of the bug, with voters {S1, S2, S3, S4}:

1. S1 leads term 1 and appends C1 = {S1, S2, S3, S4, S5}. Only S1 and S5 receive it.
2. S2 is elected in term 2 with votes from S2, S3, S4 (a majority of the old config). It does not know about C1, so by its own view no change is pending, and it appends C2 = {S2, S3, S4} (removing S1). C2 commits on S2 and S3, a majority of C2.
3. S1 is elected in term 3 with votes from S1, S4, S5, a majority of C1. Its log (ending in C1 at term 1) is at least as up to date as S4's and S5's, which never saw anything from term 2.
4. S1 now replicates its log and overwrites the committed C2 entry. Safety is lost.

The problem is that C1 and C2 are each one step from the old config but two steps from each other ({S1, ..., S5} and {S2, S3, S4} differ by S1 and S5), so their majorities need not overlap. With rule 6, S2 must first commit an entry of term 2 under the old config, so that entry is stored on a majority of {S1, S2, S3, S4}. By the lemma, that majority overlaps every majority of C1. So any server whose log still ends with C1 at term 1 (S1 or S5, if they did not receive the term 2 entry) is refused by a server whose log ends in term 2, and cannot be elected. A server that did receive the term 2 entry had C1 replaced by it, since C1 was never committed. Either way, C1 can no longer win an election, and the configurations still in play are the old one and C2, one step apart. In our code the no-op every leader appends on election satisfies the rule within one round trip, so in practice it costs nothing.

*Learners do not affect any of this.* Every quorum in the code, commit advancement, pre-votes, real votes, check-quorum and ReadIndex, counts only `conf.Voters`. Learners are not in that set and never campaign. So a configuration, for the purpose of the lemma, is only its voter set. Adding or removing a learner leaves the voter set unchanged (C = C', trivially overlapping), and promoting a learner is exactly the "add" case above. Learners only change who receives the log, not who decides.

**The rules, as implemented** (`raft/membership.go`):

1. A configuration is a log entry of its own type (`EntryConfig`, JSON voters, learners and addresses).
2. Every server uses the latest configuration in its log, committed or not. A server switches the moment it appends the entry, not when it commits.
3. If a config entry is truncated (a new leader overwrites it), the server goes back to the previous config: the latest config entry still in its log, else the one in its snapshot. I check this by recomputing the config after any truncation that reaches the current config's index.
4. A snapshot stores the config as of the snapshot's index (not the latest one, which may come later and be uncommitted). It is written in the snapshot header on disk and sent with InstallSnapshot, so a restart or a new follower restores it.
5. The leader accepts at most one uncommitted config entry. A second change is refused with `ErrConfigPending`.
6. A new leader must commit an entry in its own term before it may start a change (`ErrNoTermCommit`). This is the fix for the bug Ongaro described in 2015 (worked through above). The no-op every leader appends on election satisfies this quickly.
7. Every quorum uses the current voter set: commit index advancement, votes in pre-vote and real elections (only grants from current voters count), check-quorum, and ReadIndex acknowledgements.

**Adding a server: the learner step.** A brand new server has an empty log. If it became a voter right away, a 3-node cluster would become 4 with quorum 3, and until the new server caught up, losing any one old server would stop all commits. So `AddServer` first commits a config with the new server as a learner. A learner gets the log and snapshots like any follower, but it never counts toward a quorum and never starts an election. The rule I chose for promotion: the learner's `matchIndex` must be within 128 entries of the leader's last index on 3 checks in a row, one heartbeat apart. Then the leader commits a second config that makes it a voter. If that has not happened after 20 election timeouts (6 s with the default 300 ms), the add is aborted and a config without the learner is proposed. The dissertation suggests counting rounds of replication against an election timeout, which handles a fast-moving log better; a fixed lag in entries was simpler to reason about and test. All three numbers are settings in `raft.Config`.

A server that will join is started with `--join`. It then has no config at all, so it is not a voter in its own eyes and never campaigns. It sits idle until the leader starts replicating to it, and learns the cluster (including every member's address) from the config entries it receives.

**Removing a server, including the leader.** The leader stops replicating to a removed server as soon as it appends the entry. That server never learns it was removed. It keeps timing out and asking for pre-votes, which the other servers refuse because they hear from a live leader. Even if it got past pre-vote during an election, it could not win: its log lacks the committed removal, and the overlap argument above means not enough servers would vote for it. Servers that do know they are outside the config, and learners, never start elections at all.

A leader that removes itself keeps leading until the entry commits. During that time it does not count itself in any majority: not for commits, check-quorum or ReadIndex. Once the entry commits it transfers leadership to the most caught-up voter of the new config (next section) and then steps down. If the transfer fails within one election timeout it just steps down, and the remaining servers elect a leader the normal way. It is outside the config, so it will not campaign again.

**Things I found while building it.**

- The removed follower being "permanently confused" surprised me at first. The dissertation accepts this, and the test `TestRemoveFollower` checks that a removed node left running for many election timeouts does not change the leader's term and never runs a real election.
- In the first version, a leader that removed itself stepped down right after the commit, before any follower heard about the new commit index. So the followers committed the entry only when the next leader committed its no-op, after an election timeout. Leadership transfer (next section) removed that wait.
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

## Leadership transfer

Without a handoff, a leader that shuts down or removes itself leaves the cluster waiting for an election timeout: about 430 ms on 3 nodes with the 300 ms setting (see the failover model below). Leadership transfer, from section 3.10 of the dissertation, cuts that to a few round trips. The code is in `raft/transfer.go`.

**How it works.**

1. `TransferLeadership(target)` on the leader records the transfer. An empty target means "the voter with the highest matchIndex that answered within the last election timeout". Only voters of the current config can be targets; a learner or stranger gets `ErrNotVoter`.
2. While the transfer runs, the leader refuses new proposals and config changes with `ErrTransferring`. That error wraps `ErrNotLeader`, so the KV layer answers `not_leader` and every client retries. The redirect hint names the target, which is about to take over. Reads still work.
3. The leader keeps replicating to the target. When the target's matchIndex reaches the leader's last index, the leader sends `TimeoutNow`.
4. The target starts an election at once, in term t+1, without pre-vote. Its RequestVote carries `Transfer: true`.
5. Voters ignore leader stickiness for a flagged request. Nothing else changes: the term check, one vote per term, and the log up-to-date check all apply.
6. The old leader steps down when it sees term t+1 (the TimeoutNow reply or the RequestVote). If none of this happens within one election timeout, it aborts, and with the same term it accepts proposals again.

Uses: a leader that removes itself transfers after the removal commits; `server.Stop(server.Graceful(d))` and SIGTERM or SIGINT to `quorumd` transfer before shutting down (a second signal skips it); and `quorumctl transfer [id]` calls a new Admin RPC.

**Why it is safe.** The transfer adds no new way to become leader. The target wins only through an ordinary election in a higher term, so the two facts the Raft safety proof rests on are untouched:

- *One leader per term.* A voter grants at most one vote per term, and `votedFor` is on disk before the reply. The flag does not touch this rule.
- *Leader Completeness.* A voter grants only to a candidate whose log is at least as up to date as its own, flag or not. So, exactly as in §5.4.3, a committed entry is stored on a majority, every winning majority overlaps it, and the server in the overlap refuses a candidate without that entry.

The flag only lifts two liveness heuristics: pre-vote, which the target skips, and leader stickiness, which voters ignore for it. Neither is part of the safety proof. Raft in the original paper has neither and is safe. So skipping them can at worst cost availability (an unneeded election), never correctness.

The catch-up step is for liveness, not safety. Proposals are stopped, so the leader's log ends with an entry of term t (at least its no-op) and does not grow. Every voter's log is either a prefix of it or ends in an older term. A target holding the leader's whole log is therefore at least as up to date as every voter and passes the election restriction everywhere. A target that lacks entries would be refused by the voters that have them, and could lose. That is what the mutation check below shows.

If the transfer aborts and the old leader resumes in term t, a late election by the target is just a slow candidate. If the old leader commits a new entry in term t, that entry is on a majority, and the overlap argument above stops a target without it from winning. A stale `TimeoutNow` is ignored by its term, and a stale flagged RequestVote is refused by the term check. A delayed flagged request can still depose a healthy leader, which costs one election, nothing more.

For a leader that removed itself, the target is a voter of the new config whose log holds the committed config entry, so it runs its election with the new voter set, as rule 2 of the membership rules requires.

**Tests.** `raft/transfer_test.go` on the in-memory network (150 ms election timeout, so an ordinary election cannot finish within 150 ms of the last heartbeat):

- `TestTransferToFollower`: a 5-node leader hands over to a named follower; it leads within 150 ms and started exactly one TimeoutNow election.
- `TestTransferAutoTarget`: with no target, the leader never picks a partitioned voter or a learner, and naming a learner or a stranger is refused.
- `TestTransferWaitsForCatchUp`: the target is 1,500 entries (three batches) behind; it still wins and holds every entry.
- `TestTransferTimesOut`: with the target partitioned, proposals and config changes get `ErrTransferring`; after one election timeout the leader aborts, keeps its term and commits again.
- `TestRemoveLeaderTransfers`: a leader that removes itself is replaced within 150 ms, by a TimeoutNow election.
- `TestStickinessStillBlocksDisruption`: a removed server forced to run real elections (skipping pre-vote) does not change any voter's term or depose the leader. `TestPreVotePreventsDisruption` still passes.
- `TestTransferFlagOnlyBypassesStickiness`: on a follower that just heard from the leader, an unflagged newer-term vote is ignored, a flagged one from a shorter log is refused, and a flagged one from an up-to-date log is granted.

Over real gRPC and disk (`e2e/transfer_test.go`): four transfers through the Admin RPC while four clients write (every write acknowledged and readable afterwards); a write sent while a transfer to a stopped node is running is refused, retried by the client, and succeeds on the same leader after the abort; and `Stop(Graceful)` on the leader produces a TimeoutNow election. The chaos membership scenario now also transfers leadership at random (named or automatic target) between its adds and removes, under partitions, crashes and in one variant 10% loss, and every history still goes through the linearizability checker.

**Mutation check.** I broke one piece at a time and ran the transfer tests:

| change | tests that failed |
|---|---|
| send TimeoutNow without waiting for catch-up | `TestTransferWaitsForCatchUp` |
| the flag also bypasses the log up-to-date check | `TestTransferFlagOnlyBypassesStickiness` |
| no leader stickiness on real votes | `TestStickinessStillBlocksDisruption`, `TestTransferFlagOnlyBypassesStickiness` |
| voters ignore the transfer flag | `TestTransferToFollower`, `TestRemoveLeaderTransfers`, `TestTransferFlagOnlyBypassesStickiness` (and `TestTransferAutoTarget` in one of two runs) |
| a transfer never times out | `TestTransferTimesOut` |

With the flag ignored, a 3-node transfer still worked: the old leader adopts term t+1 from the TimeoutNow reply, then grants the vote at an equal term, where stickiness does not apply, and two votes are a majority of three. That is why `TestTransferToFollower` uses 5 nodes.

**Measured.** `go run ./cmd/bench -handoff kill|transfer|remove -rounds 60 -nodes 3|5`, real servers over loopback gRPC with fsync, 300 ms election timeout. One client writes back to back the whole time. A round's unavailability is the longest gap between two consecutive acknowledged writes, counting from the last write before the action. With no fault that gap is one write latency (median 12 to 13 ms here). "New leader" is the time from the action to another node being leader. "Remove, before" is the same benchmark built against the previous commit. 60 rounds each; raw data in `docs/bench/handoff_*.json`.

| nodes | action | unavailability median / p95 | new leader median / p95 |
|---|---|---|---|
| 3 | kill the leader | 452 / 629 ms | 431 / 576 ms |
| 3 | graceful handoff (transfer) | 61 / 70 ms | 43 / 55 ms |
| 3 | leader removes itself, before | 503 / 647 ms | 470 / 631 ms |
| 3 | leader removes itself, now | 46 / 50 ms | 61 / 71 ms |
| 5 | kill the leader | 438 / 578 ms | 402 / 534 ms |
| 5 | graceful handoff (transfer) | 73 / 83 ms | 52 / 66 ms |
| 5 | leader removes itself, before | 439 / 602 ms | 426 / 588 ms |
| 5 | leader removes itself, now | 65 / 76 ms | 80 / 93 ms |

So a planned handoff costs about 50 to 75 ms of client-visible unavailability instead of 440 to 500 ms, roughly 7 to 10 times less. It is not zero. The new leader needs two disk writes before it wins (its new term, then each voter's vote, each a file plus a directory fsync) and one more round to commit, and the client spends 10 to 20 ms finding it, because it backs off (5 ms doubling) between sweeps. For removal, unavailability is lower than the new-leader time: the old leader still takes writes while the removal entry commits, so the write gap starts only when the transfer does. The kill numbers agree with the earlier failover runs (430 and 388 ms election medians with 100 rounds); this benchmark measures from the stop call, which is a few ms earlier.

The transfer adds two checks to the write path (a nil check in `Propose`, and a cheap call after each successful append). Running the old and new code alternately on the 3-node, 50%-read load gave 4,252 and 4,386 ops/s (old) and 4,377 and 4,374 (new), so throughput did not change.

## Checking the numbers

The README quotes failover times, throughput and a checker that "validates" histories. This section checks each claim against a model or an independent implementation.

### Failover: a model of the election, and what it found

**The model.** Settings: election timeout T = 300 ms, heartbeat H = 50 ms, k = n - 1 survivors. Reading the code (`raft/raft.go`):

- Every AppendEntries resets a follower's deadline to now + U, with U uniform on [T, 2T) (`resetElectionTimer`).
- A 10 ms ticker checks the deadline, so a timer fires Q after its deadline, Q uniform on [0, 10 ms).
- The first follower to fire runs pre-vote. Others grant it because their last leader contact is at least T old (every deadline is at least T after the last contact, and all followers heard the same last message). It then writes its new term (`SetHardState`: a file fsync plus a directory fsync), sends RequestVote, and each voter writes term and vote before replying.
- The benchmark kills the leader right after a client write, so every follower heard from it about 1 ms before it died (traced median: 0.85 ms for 3 nodes, 2.3 ms for 5). The heartbeat age a is close to 0, not uniform on [0, H]. That is a property of this benchmark: a leader that dies at a random moment would give E[a] = H/2 = 25 ms less.

So the time from the kill to a new leader is

    election = min(U_1, ..., U_k) - a + Q + D

where D is the pre-vote round trip, the candidate's write, and the vote round trip including the voter's write. For k uniforms on [T, 2T]: P(min > x) = ((2T - x)/T)^k, so E[min] = T + T/(k+1) and median = 2T - T * 2^(-1/k). D is disk time and I take it from traces (below) rather than derive it.

The "naive" version of this model (a uniform on [0, 50], no Q, no D) predicts 400 - 25 = 375 ms for 3 nodes and 360 - 25 = 335 ms for 5. The original measurements were 521 and 475 ms (medians). To find the gap I added temporary logging (deadline fired and how late, each pre-vote and vote reply with its round-trip time, election start, leader elected, the kill time) and traced 30 rounds of each size.

**What the traces showed.**

1. **A survivor was not eligible in almost every round.** The node killed in the previous round had been restarted, but in 27 of 30 rounds (3 nodes) and 26 of 30 (5 nodes) it had still not received a single AppendEntries when the next leader was killed, about a second later. Its log was behind, so it could not win. The cause was gRPC's reconnect backoff: while the node was down, the new leader's connection to it failed and gRPC waited about 1 s (default base, growing by 1.6x per failure up to 120 s) before dialing again. So k was effectively n - 2: one candidate for 3 nodes (E = 450 ms instead of 400) and three for 5 nodes (375 ms instead of 360). This is a real bug, not only a benchmark artifact: after a longer outage the leader could ignore a restarted follower for up to two minutes. **Fix:** `transport/grpc.go` caps the backoff (50 ms base, x1.6, 1 s max).
2. **Disk writes in the vote path.** The candidate's term write took about 11 ms (pre-vote round trip under 1 ms). Each voter called `SetHardState` twice, once in `becomeFollower` for the new term and once for the vote, about 20 ms. **Fix:** `HandleRequestVote` now writes term and vote together, once. Both are still on disk before the reply. The vote round dropped from about 21 to 11 ms (3 nodes) and from 41 to 20 ms (5 nodes; there the candidate needs the second-fastest of three voters, and all nodes share one SSD, so their flushes queue).
3. **Ticker lateness** Q averaged 5.2 ms, as the model says.
4. **Slow detection in the benchmark.** The bench polled nodes one at a time, and `State()` waits for the node's mutex, which a voter holds during its fsync. That added 7 to 18 ms. **Fix:** one polling goroutine per node. The bench also now waits until every node follows the leader with the same log before each kill, so the model's precondition (all k survivors eligible) is checked, not assumed.
5. **Split votes are rare.** Two survivors tie only if the second fires within about one pre-vote round trip (1 to 4 ms) of the first, roughly 2w/T, or 1 to 3% for k = 2. In 200 traced rounds after the fixes, 1 needed a second term.

**Predicted vs measured.** "Before" predictions use k = n - 2 and the old disk and detection times from the first traces. "After" predictions use k = n - 1 and D from a separate traced run of 100 rounds (medians 24 ms for 3 nodes, 34 ms for 5); the measurements are a different, untraced run of 100 rounds. Times are leader death to new leader, in ms.

| | nodes | predicted mean / median | measured mean / median | rounds |
|---|---|---|---|---|
| naive model | 3 | 375 / 363 | | |
| naive model | 5 | 335 / 323 | | |
| before (old code) | 3 | 495 / 495 | 539 / 521 | 20 |
| before (old code) | 5 | 445 / 432 | 477 / 475 | 20 |
| after | 3 | 430 / 418 | 443 / 430 | 100 |
| after | 5 | 399 / 387 | 399 / 388 | 100 |

After the fixes the model fits. Kolmogorov-Smirnov tests of the 100 measured elections against the model CDF (min of k uniforms, plus Q, plus the empirical D distribution): D = 0.093, p = 0.33 for 3 nodes and D = 0.087, p = 0.41 for 5. The timer part alone, the first timeout in each traced round against min of k uniforms plus Q, gives D = 0.099, p = 0.26 (3 nodes) and D = 0.047, p = 0.97 (5 nodes). So the data give no reason to reject the model. One caveat: for 3 nodes the measured mean is 8 to 13 ms above the model in both runs, about 1 to 2 standard errors (the standard deviation of a min of 2 uniforms on [300, 600] is 71 ms). I did not find a cause and it may be noise.

The old 20-round results sit about 2 standard errors above the "before" prediction. A fresh 30-round traced run of the old code gave means of 515 and 441 ms, much closer, so I think the original files were partly an unlucky draw (two rounds near 870 ms for 3 nodes), but 20 rounds cannot settle it.

Client-visible failover adds a median of 26 to 35 ms on top of the election: the client sleeps between sweeps (5 ms doubling to 40 ms), and the first write under the new leader needs its own fsync round. I did not model this part.

Overall: 3 nodes went from 521 to 430 ms (election median) and 538 to 472 ms (client-visible), and 5 nodes from 475 to 388 ms and 512 to 434 ms. Raw data: `docs/bench/failover_{3,5}_before.json` (old), `failover_{3,5}.json` (20 rounds) and `failover_{3,5}_100.json` (100 rounds).

### Throughput: Little's law

The load benchmark is a closed loop: C = 64 clients, each with one request outstanding and no think time. Little's law says the number in the system equals throughput times mean time in the system, so throughput should be C / mean latency. The bench only printed percentiles, and with a right-skewed latency distribution the median is not the mean (64 / 20.4 ms p50 = 3,137 ops/s, but 2,942 were measured). So I added mean latency to the output and reran three configurations (`docs/bench/littles_law.jsonl`):

| nodes | reads | measured ops/s | mean latency | 64 / mean | measured / predicted |
|---|---|---|---|---|---|
| 3 | 0% | 2,751 | 23.18 ms | 2,761 | 0.997 |
| 3 | 50% | 3,773 | 16.89 ms | 3,790 | 0.996 |
| 5 | 50% | 3,360 | 18.91 ms | 3,384 | 0.993 |

They agree to within 0.7%. The small shortfall is client-side time between requests (picking a key, setting up the context) and the last requests still in flight at the deadline. These runs came out 5 to 15% below the README table. Running the old and new code alternately on the same configuration gave 3,967 and 4,130 ops/s (old) and 4,180 and 4,385 (new), so the changes here did not slow anything down. The spread is run-to-run noise on a laptop, and the README numbers should be read as plus or minus about 10%.

### The linearizability checker, against brute force

`linearizability/brute_test.go` has a second checker written straight from the definition. It tries every subset of the unknown-outcome ops (each one may have taken effect or not) and every order of the chosen ops that respects real time (a before b whenever a returned before b was called; an unknown op never returned, so it can go anywhere after its call). It runs each order on a fresh sequential map with get, put, delete and CAS. It checks the whole history at once across keys, so it also tests the checker's per-key split (locality). It shares no code with the real checker, not even the step function.

Histories have 1 to 7 ops on 1 or 2 keys, a 12-tick clock (so ties and overlaps are common), and about 20% unknown outcomes. Three generators, 20,000 histories each:

| generator | linearizable | not linearizable | unknown ops |
|---|---|---|---|
| random intervals and results | 7,223 | 12,777 | 16,133 |
| simulated atomic map (random linearization points) | 20,000 | 0 | 15,999 |
| simulated, then one result or interval mutated | 14,446 | 5,554 | 14,867 |

The checker agreed with the brute force on all 60,000, and every simulated history passed. No disagreement was found, so there was no bug to fix. Many mutations happen to stay linearizable (for example a read changed to a value that a concurrent write could have produced), which is why only 28% of mutated histories fail. To check that the test has teeth, I broke the checker four ways: returns sorted before calls at equal times, unknown CAS results treated as known, unknown ops not given an infinite return time, and a memo key that ignores the register value. The test caught each within the first 25 histories. With memoization turned off entirely it still agreed, as it should. The test takes under half a second, so it runs in `-short` mode too (3,000 per generator).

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

- Leader leases for reads without a heartbeat round, at the cost of trusting clocks.
- Run the chaos suite under a deterministic simulator so any failure can be replayed exactly.
