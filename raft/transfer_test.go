package raft_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bever209/quorum/raft"
)

// The harness uses a 150 ms election timeout, so an ordinary election
// cannot finish sooner than 150 ms after the last heartbeat. A transfer
// needs a few message round trips. Tests that check "this was a transfer,
// not an election" assert the new leader appeared within this bound.
const electionTimeout = 150 * time.Millisecond

// waitLeader polls every millisecond until one of `among` is leader in a
// term above `after`, and returns it with the time since start.
func (c *cluster) waitLeader(start time.Time, after uint64, among ...string) (string, time.Duration) {
	c.t.Helper()
	for time.Since(start) < 5*time.Second {
		for _, id := range among {
			if n := c.node(id); n != nil {
				if term, ok := n.State(); ok && term > after {
					return id, time.Since(start)
				}
			}
		}
		time.Sleep(time.Millisecond)
	}
	c.t.Fatalf("no new leader among %v", among)
	return "", 0
}

func transferElections(n *raft.Node) uint64 { return n.Status().TransferElections }

// TestTransferToFollower: the leader hands over to a chosen follower. The
// follower wins well inside one election timeout, which an ordinary
// election could not do. With 5 nodes the target needs two votes besides
// its own and the old leader's, from voters that heard from the old leader
// a few ms earlier, so it only wins because its RequestVote carries the
// transfer flag that lifts leader stickiness.
func TestTransferToFollower(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("a"), 5)
	l := c.leader()
	term, _ := c.node(l).State()
	target := others(c.ids, l)[0]
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := c.node(l).TransferLeadership(ctx, target)
	if err != nil || got != target {
		t.Fatalf("transfer to %s: got %s, %v", target, got, err)
	}
	nl, took := c.waitLeader(start, term, c.ids...)
	if nl != target {
		t.Fatalf("leader is %s, want %s", nl, target)
	}
	if took >= electionTimeout {
		t.Fatalf("transfer took %v, not faster than an election timeout (%v)", took, electionTimeout)
	}
	if n := transferElections(c.node(target)); n != 1 {
		t.Fatalf("target started %d transfer elections, want 1", n)
	}
	t.Logf("transfer %s -> %s took %v", l, target, took)
	c.one([]byte("b"), 5)
	if _, still := c.node(l).State(); still {
		t.Fatal("old leader still claims leadership")
	}
	// Transferring to the current leader is a no-op.
	if _, err := c.node(target).TransferLeadership(ctx, target); err != nil {
		t.Fatalf("transfer to self: %v", err)
	}
}

// TestTransferAutoTarget: with no target, the leader picks the most
// caught-up live voter, never a partitioned one or a learner. Naming a
// learner or a stranger is refused.
func TestTransferAutoTarget(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("a"), 5)
	l := c.leader()
	c.addNode("n6")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(l).AddLearner(ctx, "n6", ""); err != nil {
		t.Fatalf("add learner: %v", err)
	}
	cut := others(c.initial, l)[0]
	c.net.Partition([]string{cut}, others(c.ids, cut))
	for i := 0; i < 20; i++ {
		c.one([]byte(fmt.Sprintf("x%d", i)), 5) // 3 voters and the learner
	}
	if _, err := c.node(l).TransferLeadership(ctx, "n6"); !errors.Is(err, raft.ErrNotVoter) {
		t.Fatalf("transfer to a learner: got %v, want ErrNotVoter", err)
	}
	if _, err := c.node(l).TransferLeadership(ctx, "n9"); !errors.Is(err, raft.ErrNotVoter) {
		t.Fatalf("transfer to a non-member: got %v, want ErrNotVoter", err)
	}
	term, _ := c.node(l).State()
	start := time.Now()
	got, err := c.node(l).TransferLeadership(ctx, "")
	if err != nil {
		t.Fatalf("automatic transfer: %v", err)
	}
	if got == cut || got == l || got == "n6" {
		t.Fatalf("automatic transfer chose %s (leader %s, partitioned %s, learner n6)", got, l, cut)
	}
	nl, took := c.waitLeader(start, term, c.ids...)
	if nl != got {
		t.Fatalf("leader is %s, transfer chose %s", nl, got)
	}
	t.Logf("automatic transfer %s -> %s took %v", l, got, took)
}

// TestTransferWaitsForCatchUp: the target is 1,500 entries behind (three
// full AppendEntries batches). The leader must bring it fully up to date
// before sending TimeoutNow; otherwise the target's election fails the
// up-to-date check, the old leader has already stepped down for the new
// term, and some other server wins after an election timeout.
func TestTransferWaitsForCatchUp(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	l := c.leader()
	target := others(c.ids, l)[0]
	c.net.Partition([]string{target}, others(c.ids, target))
	var last uint64
	for i := 0; i < 1500; i++ {
		idx, _, err := c.node(l).Propose([]byte(fmt.Sprintf("p%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		last = idx
	}
	for c.countApplied(last, []byte("p1499")) < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	term, _ := c.node(l).State()
	c.net.Heal()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.node(l).TransferLeadership(ctx, target); err != nil {
		t.Fatalf("transfer to lagging %s: %v", target, err)
	}
	nl, took := c.waitLeader(start, term, c.ids...)
	if nl != target {
		t.Fatalf("leader is %s, want the lagging target %s", nl, target)
	}
	if took >= electionTimeout {
		t.Fatalf("transfer took %v", took)
	}
	c.one([]byte("b"), 3)
	if got := c.countApplied(last, []byte("p1499")); got != 3 {
		t.Fatalf("entry %d applied on %d nodes, want 3", last, got)
	}
	t.Logf("transfer to a target 1500 entries behind took %v", took)
}

// TestTransferTimesOut: the target is unreachable, so the transfer cannot
// finish. Meanwhile proposals are refused with ErrTransferring (which is
// also ErrNotLeader, so clients retry). After one election timeout the
// leader gives up, keeps its term and accepts proposals again.
func TestTransferTimesOut(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	l := c.leader()
	term, _ := c.node(l).State()
	target := others(c.ids, l)[0]
	c.net.Partition([]string{target}, others(c.ids, target))
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := c.node(l).TransferLeadership(ctx, target)
		done <- err
	}()
	for c.node(l).TransferTarget() != target {
		time.Sleep(time.Millisecond)
	}
	_, _, err := c.node(l).Propose([]byte("during"))
	if !errors.Is(err, raft.ErrTransferring) || !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("Propose during transfer: %v, want ErrTransferring wrapping ErrNotLeader", err)
	}
	if err := c.node(l).RemoveServer(context.Background(), target); !errors.Is(err, raft.ErrTransferring) {
		t.Fatalf("config change during transfer: %v, want ErrTransferring", err)
	}
	if err := <-done; !errors.Is(err, raft.ErrTransferTimeout) {
		t.Fatalf("transfer: %v, want ErrTransferTimeout", err)
	}
	if took := time.Since(start); took < electionTimeout {
		t.Fatalf("transfer gave up after %v, before one election timeout", took)
	}
	nt, still := c.node(l).State()
	if !still || nt != term {
		t.Fatalf("old leader after abort: leader=%v term %d -> %d", still, term, nt)
	}
	// The harness retries proposals until they apply, like a client would.
	c.one([]byte("after"), 2)
	if nl := c.leader(others(c.ids, target)...); nl != l {
		t.Fatalf("leader changed to %s", nl)
	}
	c.net.Heal()
	c.one([]byte("healed"), 3)
}

// TestRemoveLeaderTransfers: a leader that removes itself hands over to a
// voter of the new configuration as soon as the change commits, so the
// cluster has a new leader well inside one election timeout instead of
// waiting for one to expire.
func TestRemoveLeaderTransfers(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	l := c.leader()
	term, _ := c.node(l).State()
	rest := others(c.ids, l)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(l).RemoveServer(ctx, l); err != nil {
		t.Fatalf("leader removing itself: %v", err)
	}
	if _, still := c.node(l).State(); still {
		t.Fatal("RemoveServer returned while the removed leader still leads")
	}
	nl, took := c.waitLeader(start, term, rest...)
	if took >= electionTimeout {
		t.Fatalf("new leader after %v, no faster than an election timeout", took)
	}
	if n := transferElections(c.node(nl)); n != 1 {
		t.Fatalf("new leader %s has %d transfer elections, want 1", nl, n)
	}
	c.waitConfig(rest, rest, nil)
	c.one([]byte("b"), 2)
	t.Logf("removal of leader %s: %s leads after %v", l, nl, took)
}

// TestStickinessStillBlocksDisruption: the transfer flag must not weaken
// protection against ordinary disruptive elections. A removed server gets
// no heartbeats; here it is forced to run real elections, skipping
// pre-vote. The voters heard from the leader recently, so they ignore its
// higher term and the leader is not deposed.
func TestStickinessStillBlocksDisruption(t *testing.T) {
	c := newCluster(t, 4)
	c.one([]byte("a"), 4)
	l := c.leader()
	victim := others(c.ids, l)[0]
	c.removeServer(victim)
	rest := others(c.ids, victim)
	c.waitConfig(rest, rest, nil)
	l = c.leader(rest...)
	term, _ := c.node(l).State()
	for i := 0; i < 5; i++ {
		c.node(victim).ForceElection()
		time.Sleep(100 * time.Millisecond)
	}
	for _, id := range rest {
		if nt, _ := c.node(id).State(); nt != term {
			t.Fatalf("%s moved from term %d to %d because of a removed server", id, term, nt)
		}
	}
	if nl := c.leader(rest...); nl != l {
		t.Fatalf("leader changed from %s to %s", l, nl)
	}
	c.one([]byte("b"), 3)
}

// TestTransferFlagOnlyBypassesStickiness checks the vote rule directly on a
// follower that has just heard from the leader: an unflagged request for a
// newer term is ignored (term unchanged); a flagged one is granted; and a
// flagged one from a candidate whose log is behind is still refused.
func TestTransferFlagOnlyBypassesStickiness(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	l := c.leader()
	f, cand := others(c.ids, l)[0], others(c.ids, l)[1]
	c.one([]byte("b"), 3) // f has just heard from the leader
	st := c.node(f).Status()
	args := raft.RequestVoteArgs{Term: st.Term + 1, CandidateID: cand, LastLogIndex: st.LastLogIndex, LastLogTerm: st.Term}

	r := c.node(f).HandleRequestVote(&args)
	if r.VoteGranted || r.Term != st.Term {
		t.Fatalf("unflagged vote while leader alive: granted=%v term %d (was %d)", r.VoteGranted, r.Term, st.Term)
	}
	stale := args
	stale.Transfer = true
	stale.LastLogIndex--
	r = c.node(f).HandleRequestVote(&stale)
	if r.VoteGranted {
		t.Fatal("flagged vote granted to a candidate whose log is behind")
	}
	ok := args
	ok.Transfer = true
	ok.Term = r.Term + 1
	r = c.node(f).HandleRequestVote(&ok)
	if !r.VoteGranted || r.Term != ok.Term {
		t.Fatalf("flagged vote with an up-to-date log: granted=%v term %d", r.VoteGranted, r.Term)
	}
}
