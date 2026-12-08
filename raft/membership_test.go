package raft_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bever209/quorum/raft"
)

// change runs op on the leader (chosen among `among`, or all nodes) until it
// succeeds, retrying through leader changes and transient refusals.
func (c *cluster) change(desc string, among []string, op func(ctx context.Context, n *raft.Node) error) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		l := c.leader(among...)
		n := c.node(l)
		if n == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := op(ctx, n)
		cancel()
		if err == nil {
			return
		}
		last = err
		switch {
		case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrNoTermCommit), errors.Is(err, raft.ErrConfigPending),
			errors.Is(err, raft.ErrTimeout), errors.Is(err, raft.ErrChangeLost), errors.Is(err, raft.ErrStopped):
			time.Sleep(50 * time.Millisecond)
		default:
			c.t.Fatalf("%s: %v", desc, err)
		}
	}
	c.t.Fatalf("%s never succeeded (last error: %v)", desc, last)
}

func (c *cluster) addServer(id string, among ...string) {
	c.t.Helper()
	c.change("add "+id, among, func(ctx context.Context, n *raft.Node) error { return n.AddServer(ctx, id, "") })
}

func (c *cluster) removeServer(id string, among ...string) {
	c.t.Helper()
	c.change("remove "+id, among, func(ctx context.Context, n *raft.Node) error { return n.RemoveServer(ctx, id) })
}

func sorted(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// waitConfig waits until every running node in `on` reports exactly `voters`
// (and `learners`) as its committed configuration.
func (c *cluster) waitConfig(on, voters, learners []string) {
	c.t.Helper()
	want := fmt.Sprintf("%v/%v", sorted(voters), sorted(learners))
	deadline := time.Now().Add(10 * time.Second)
	var bad string
	for time.Now().Before(deadline) {
		bad = ""
		for _, id := range on {
			n := c.node(id)
			if n == nil {
				continue
			}
			m, idx, committed := n.Membership()
			got := fmt.Sprintf("%v/%v", sorted(m.Voters), sorted(m.Learners))
			if got != want || !committed {
				bad = fmt.Sprintf("%s has %s @%d committed=%v, want %s", id, got, idx, committed, want)
				break
			}
		}
		if bad == "" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("config did not converge: %s", bad)
}

func elections(n *raft.Node) uint64 {
	e, _, _, _, _ := n.Counters()
	return e
}

// TestAddServerCatchesUpAndBecomesVoter: a new node joins as a learner,
// receives the existing log, is promoted, and from then on is a voter that
// the cluster's quorum depends on.
func TestAddServerCatchesUpAndBecomesVoter(t *testing.T) {
	c := newCluster(t, 3)
	var first uint64
	for i := 0; i < 50; i++ {
		idx := c.one([]byte(fmt.Sprintf("before-%d", i)), 3)
		if i == 0 {
			first = idx
		}
	}
	c.addNode("n4")
	time.Sleep(400 * time.Millisecond)
	if e := elections(c.node("n4")); e != 0 {
		t.Fatalf("joining node started %d elections before being added", e)
	}
	c.addServer("n4")
	all := []string{"n1", "n2", "n3", "n4"}
	c.waitConfig(all, all, nil)
	idx := c.one([]byte("after-add"), 4)
	for i := first; i < idx; i++ {
		c.mu.Lock()
		_, onNew := c.applied["n4"][i]
		_, onOld := c.applied["n1"][i]
		c.mu.Unlock()
		if onOld && !onNew {
			t.Fatalf("new node is missing index %d", i)
		}
	}
	// With four voters the quorum is three: losing n4 and one more node
	// must stop commits, and bringing n4 back must restore them.
	l := c.leader()
	f := others(c.initial, l)[0]
	c.crash("n4")
	c.crash(f)
	if pidx, _, err := c.node(l).Propose([]byte("needs-n4")); err == nil {
		time.Sleep(500 * time.Millisecond)
		if got := c.countApplied(pidx, []byte("needs-n4")); got > 0 {
			t.Fatalf("committed with 2 of 4 voters (%d applied)", got)
		}
	}
	c.start("n4")
	c.one([]byte("n4-back"), 3)
}

// TestLearnerDoesNotCountTowardCommit: a leader plus a caught-up learner
// are not a majority of three voters.
func TestLearnerDoesNotCountTowardCommit(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("warmup"), 3)
	c.addNode("n4")
	c.change("add learner n4", nil, func(ctx context.Context, n *raft.Node) error { return n.AddLearner(ctx, "n4", "") })
	c.waitConfig(c.ids, c.initial, []string{"n4"})
	c.one([]byte("learner-receives"), 4) // the learner applies committed entries
	l := c.leader()
	for _, f := range others(c.initial, l) {
		c.crash(f)
	}
	idx, _, err := c.node(l).Propose([]byte("must-not-commit"))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	// Make sure the learner really holds the entry, so the test would
	// catch a leader that counted it.
	deadline := time.Now().Add(time.Second)
	for c.node("n4").Status().LastLogIndex < idx {
		if time.Now().After(deadline) {
			t.Fatal("learner never received the entry")
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	if st := c.node(l).Status(); st.CommitIndex >= idx {
		t.Fatalf("leader committed index %d with only itself and a learner", idx)
	}
	if got := c.countApplied(idx, []byte("must-not-commit")); got > 0 {
		t.Fatalf("entry applied on %d nodes without a voter majority", got)
	}
	if e := elections(c.node("n4")); e != 0 {
		t.Fatalf("learner started %d elections", e)
	}
}

// TestRemoveFollower: the removed follower never learns it was removed (the
// leader stops replicating to it at once), so it keeps timing out. Pre-vote
// must stop it from disrupting the remaining cluster.
func TestRemoveFollower(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("a"), 5)
	l := c.leader()
	f := others(c.ids, l)[0]
	c.removeServer(f)
	rest := others(c.ids, f)
	c.waitConfig(rest, rest, nil)
	termBefore, _ := c.node(l).State()
	fElections := elections(c.node(f))
	time.Sleep(1500 * time.Millisecond) // many election timeouts for f
	if term, still := c.node(l).State(); !still || term != termBefore {
		t.Fatalf("removed follower disrupted the leader: term %d -> %d, still leader=%v", termBefore, term, still)
	}
	if e := elections(c.node(f)); e != fElections {
		t.Fatalf("removed follower ran %d real elections", e-fElections)
	}
	c.one([]byte("b"), 4)
	// Four voters: one more failure is still tolerated.
	c.crash(others(rest, l)[0])
	c.one([]byte("c"), 3)
}

// TestRemoveLeader: the leader removes itself, keeps leading until the entry
// commits, then steps down and never campaigns again.
func TestRemoveLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	l := c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(l).RemoveServer(ctx, l); err != nil {
		t.Fatalf("leader removing itself: %v", err)
	}
	if _, still := c.node(l).State(); still {
		t.Fatal("removed leader did not step down after the change committed")
	}
	rest := others(c.ids, l)
	l2 := c.leader(rest...)
	c.waitConfig(rest, rest, nil)
	if m, _, _ := c.node(l).Membership(); m.IsMember(l) {
		t.Fatalf("old leader still sees itself in %v", m.Voters)
	}
	e := elections(c.node(l))
	c.one([]byte("b"), 2)
	time.Sleep(time.Second)
	if elections(c.node(l)) != e {
		t.Fatal("removed leader started an election")
	}
	if l3 := c.leader(); l3 != l2 {
		t.Fatalf("leadership moved from %s to %s without failures", l2, l3)
	}
}

// TestRemoveLeaderNeedsNewMajority: while its own removal is uncommitted the
// leader does not count itself. With one of the two remaining voters down,
// the change must wait.
func TestRemoveLeaderNeedsNewMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	l := c.leader()
	rest := others(c.ids, l)
	c.crash(rest[0])
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	err := c.node(l).RemoveServer(ctx, l)
	cancel()
	if err == nil {
		t.Fatal("removal committed with only the removed leader and one new voter")
	}
	st := c.node(l).Status()
	if !st.ConfigPending || strings.Join(st.Voters, ",") != strings.Join(sorted(rest), ",") {
		t.Fatalf("expected pending config %v on old leader, got voters=%v pending=%v (err=%v)", rest, st.Voters, st.ConfigPending, err)
	}
	c.start(rest[0])
	c.waitConfig(rest, rest, nil)
	c.one([]byte("b"), 2)
	if _, isLeader := c.node(l).State(); isLeader {
		t.Fatal("removed node is leading")
	}
}

// TestGrowThreeToFiveAndShrinkToThree adds two servers one at a time, then
// removes two (the first being the leader), with commands in between.
func TestGrowThreeToFiveAndShrinkToThree(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 20; i++ {
		c.one([]byte(fmt.Sprintf("x%d", i)), 3)
	}
	for _, id := range []string{"n4", "n5"} {
		c.addNode(id)
		c.addServer(id)
		c.one([]byte("added-"+id), len(c.ids))
	}
	c.waitConfig(c.ids, c.ids, nil)

	l := c.leader()
	c.removeServer(l)
	members := others(c.ids, l)
	c.waitConfig(members, members, nil)
	c.one([]byte("removed-leader"), 4)

	l2 := c.leader(members...)
	f := others(members, l2)[0]
	c.removeServer(f, members...)
	members = others(members, f)
	c.waitConfig(members, members, nil)
	c.one([]byte("three-again"), 3)

	// Three voters: one failure tolerated, two are not.
	c.crash(others(members, l2)[0])
	c.one([]byte("two-of-three"), 2)
}

// TestConfigChangeRejectedWhilePending: with slow links the learner entry
// of an AddServer stays uncommitted for a while; a second change attempted
// in that window must be refused, and the first must still complete.
func TestConfigChangeRejectedWhilePending(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("warmup"), 3)
	c.addNode("n4")
	c.net.SetUnreliable(0, 60*time.Millisecond, 60*time.Millisecond)
	l := c.leader()
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		done <- c.node(l).AddServer(ctx, "n4", "")
	}()
	deadline := time.Now().Add(2 * time.Second)
	for !c.node(l).Status().ConfigPending {
		if time.Now().After(deadline) {
			t.Fatal("never saw the pending config entry")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.node(l).RemoveServer(ctx, others(c.initial, l)[0]); !errors.Is(err, raft.ErrConfigPending) {
		t.Fatalf("remove during pending add: err=%v, want ErrConfigPending", err)
	}
	c.addNode("n5")
	if err := c.node(l).AddServer(ctx, "n5", ""); !errors.Is(err, raft.ErrConfigPending) {
		t.Fatalf("second add during pending add: err=%v, want ErrConfigPending", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("first add: %v", err)
	}
	c.net.SetUnreliable(0, 0, 0)
	four := []string{"n1", "n2", "n3", "n4"}
	c.waitConfig(four, four, nil)
}

// TestConfigChangeDuringPartition: a leader cut off in a minority appends a
// removal it cannot commit. The majority elects a new leader and adds a
// server. After healing, the old leader's uncommitted entry is overwritten
// and its config reverts to the committed one.
func TestConfigChangeDuringPartition(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("a"), 5)
	c.addNode("n6")
	l := c.leader()
	f := others(c.initial, l)[0]
	minority := []string{l, f}
	majority := append(others(c.initial, l, f), "n6")
	c.net.Partition(minority, majority)
	victim := majority[0]
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	err := c.node(l).RemoveServer(ctx, victim)
	cancel()
	if err == nil {
		t.Fatal("minority leader committed a configuration change")
	}
	if st := c.node(l).Status(); st.ConfigPending && st.ConfigIndex > 0 {
		t.Logf("minority leader holds an uncommitted config entry @%d", st.ConfigIndex)
	}
	c.addServer("n6", majority...)
	all := append(append([]string(nil), c.initial...), "n6")
	c.waitConfig(majority, all, nil)
	c.net.Heal()
	c.waitConfig(all, all, nil)
	c.one([]byte("healed"), 6)
}

// TestRestartRestoresConfig: after a grow and a shrink, a full-cluster
// restart must come back with the new configuration, both when it is read
// from log entries and when it was folded into a snapshot.
func TestRestartRestoresConfig(t *testing.T) {
	for _, snapEvery := range []int{0, 10} {
		t.Run(fmt.Sprintf("snapEvery=%d", snapEvery), func(t *testing.T) {
			c := newCluster(t, 3)
			c.snapEvery = snapEvery
			c.one([]byte("a"), 3)
			c.addNode("n4")
			c.addServer("n4")
			c.removeServer("n1")
			members := []string{"n2", "n3", "n4"}
			c.waitConfig(members, members, nil)
			for i := 0; i < 30; i++ {
				c.one([]byte(fmt.Sprintf("p%d", i)), 3)
			}
			if snapEvery > 0 {
				for _, id := range members {
					if st := c.node(id).Status(); st.SnapshotIndex < st.ConfigIndex || st.SnapshotIndex == 0 {
						t.Fatalf("%s: config @%d not covered by snapshot @%d", id, st.ConfigIndex, st.SnapshotIndex)
					}
				}
			}
			for _, id := range c.ids {
				c.crash(id)
			}
			for _, id := range c.ids {
				c.start(id)
			}
			c.waitConfig(members, members, nil)
			c.one([]byte("after-restart"), 3)
			if _, isLeader := c.node("n1").State(); isLeader {
				t.Fatal("removed node n1 became leader after restart")
			}
		})
	}
}
