package raft_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	term, _ := c.node(l).State()
	time.Sleep(500 * time.Millisecond)
	// With no failures the leader and term should be stable.
	if l2 := c.leader(); l2 != l {
		t.Fatalf("leader changed from %s to %s without failures", l, l2)
	}
	if term2, _ := c.node(l).State(); term2 != term {
		t.Fatalf("term changed from %d to %d without failures", term, term2)
	}
}

func TestReElectionAfterLeaderPartition(t *testing.T) {
	c := newCluster(t, 3)
	l1 := c.leader()
	rest := others(c.ids, l1)
	c.net.Partition([]string{l1}, rest)
	l2 := c.leader(rest...)
	if l2 == l1 {
		t.Fatal("isolated leader still leads the majority")
	}
	// Old leader must step down (check-quorum) instead of lingering.
	time.Sleep(800 * time.Millisecond)
	if _, isLeader := c.node(l1).State(); isLeader {
		t.Fatal("isolated leader did not step down")
	}
	c.net.Heal()
	c.one([]byte("after-heal"), 3)
}

func TestPreVotePreventsDisruption(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	termBefore, _ := c.node(l).State()
	f := others(c.ids, l)[0]
	// Isolate a follower long enough to time out many times, then heal.
	c.net.Partition([]string{f}, others(c.ids, f))
	time.Sleep(1500 * time.Millisecond)
	c.net.Heal()
	time.Sleep(500 * time.Millisecond)
	termAfter, still := c.node(l).State()
	if !still || termAfter != termBefore {
		t.Fatalf("rejoining follower disrupted the leader: term %d -> %d, still leader=%v", termBefore, termAfter, still)
	}
}

func TestNoQuorumNoCommit(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("warmup"), 5)
	l := c.leader()
	minority := []string{l, others(c.ids, l)[0]}
	c.net.Partition(minority, others(c.ids, minority...))
	idx, _, err := c.node(l).Propose([]byte("doomed"))
	if err == nil {
		time.Sleep(600 * time.Millisecond)
		if got := c.countApplied(idx, []byte("doomed")); got > 0 {
			t.Fatalf("entry committed without a majority (%d nodes applied)", got)
		}
	}
	c.net.Heal()
	c.one([]byte("recovered"), 5)
}

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 5)
	for i := 0; i < 50; i++ {
		c.one([]byte(fmt.Sprintf("cmd-%d", i)), 5)
	}
}

func TestFollowerCrashAndCatchUp(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("a"), 3)
	f := others(c.ids, c.leader())[0]
	c.crash(f)
	for i := 0; i < 30; i++ {
		c.one([]byte(fmt.Sprintf("while-down-%d", i)), 2)
	}
	c.start(f)
	c.one([]byte("after-restart"), 3)
}

func TestLeaderCrashRestartPersistence(t *testing.T) {
	c := newCluster(t, 5)
	for round := 0; round < 5; round++ {
		c.one([]byte(fmt.Sprintf("r%d", round)), 5)
		l := c.leader()
		c.restart(l)
	}
	// Crash everyone and bring them back: committed state must survive.
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.one([]byte("after-full-restart"), 5)
}

// TestDivergentLogs builds conflicting uncommitted suffixes on a deposed
// leader and checks they are overwritten (the "Figure 7" scenario).
func TestDivergentLogs(t *testing.T) {
	c := newCluster(t, 5)
	c.one([]byte("base"), 5)
	l1 := c.leader()
	f1 := others(c.ids, l1)[0]
	c.net.Partition([]string{l1, f1}, others(c.ids, l1, f1))
	for i := 0; i < 20; i++ {
		c.node(l1).Propose([]byte(fmt.Sprintf("lost-%d", i)))
	}
	maj := others(c.ids, l1, f1)
	c.leader(maj...)
	for i := 0; i < 20; i++ {
		c.one([]byte(fmt.Sprintf("kept-%d", i)), 3)
	}
	c.net.Heal()
	c.one([]byte("final"), 5)
	// The harness's per-index agreement check fails the test if any node
	// applied a "lost-*" entry at an index where others applied "kept-*".
}

// TestUnreliableChurn: random partitions, crashes, 10% message loss and
// random delays, with commands committing throughout.
func TestUnreliableChurn(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	c := newCluster(t, 5)
	c.net.SetUnreliable(0.1, 0, 20*time.Millisecond)
	rng := rand.New(rand.NewSource(42))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(200+rng.Intn(400)) * time.Millisecond):
			}
			switch rng.Intn(3) {
			case 0: // random partition with a majority side
				perm := rng.Perm(5)
				var a, b []string
				for i, p := range perm {
					if i < 3 {
						a = append(a, c.ids[p])
					} else {
						b = append(b, c.ids[p])
					}
				}
				c.net.Partition(a, b)
			case 1:
				c.net.Heal()
			case 2:
				id := c.ids[rng.Intn(5)]
				c.restart(id)
			}
		}
	}()
	for i := 0; i < 40; i++ {
		c.one([]byte(fmt.Sprintf("churn-%d", i)), 3)
	}
	close(stop)
	wg.Wait()
	c.net.SetUnreliable(0, 0, 0)
	c.net.Heal()
	for _, id := range c.ids {
		if c.node(id) == nil {
			c.start(id)
		}
	}
	c.one([]byte("settled"), 5)
}

func TestSnapshotsCompactAndCatchUp(t *testing.T) {
	c := newCluster(t, 3)
	c.snapEvery = 10
	c.one([]byte("start"), 3)
	f := others(c.ids, c.leader())[0]
	c.crash(f)
	for i := 0; i < 100; i++ {
		c.one([]byte(fmt.Sprintf("s%d", i)), 2)
	}
	l := c.leader()
	if n := c.node(l).LogSize(); n > 30 {
		t.Fatalf("leader log not compacted: %d entries after snapshot", n)
	}
	// The crashed follower is far behind the leader's snapshot, so it must
	// be brought up to date with InstallSnapshot.
	c.start(f)
	c.one([]byte("after-snapshot"), 3)
	_, _, _, _, snaps := c.node(l).Counters()
	if snaps == 0 {
		t.Fatal("expected leader to send InstallSnapshot")
	}
}

func TestReadIndexRequiresQuorum(t *testing.T) {
	c := newCluster(t, 3)
	c.one([]byte("x"), 3)
	l := c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	if _, err := c.node(l).ReadIndex(ctx); err != nil {
		t.Fatalf("ReadIndex on healthy leader: %v", err)
	}
	cancel()
	c.net.Partition([]string{l}, others(c.ids, l))
	ctx, cancel = context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	if _, err := c.node(l).ReadIndex(ctx); err == nil {
		t.Fatal("isolated leader served a ReadIndex; reads would be stale")
	}
}
