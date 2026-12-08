package e2e

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bever209/quorum/client"
	"github.com/bever209/quorum/raft"
	"github.com/bever209/quorum/server"
)

func (c *cluster) others(except string) []string {
	var out []string
	for id := range c.peers {
		if id != except {
			out = append(out, id)
		}
	}
	return out
}

// TestTransferOverGRPC: leadership is handed around with the Admin RPC
// (what quorumctl transfer uses) while clients keep writing. Every write
// must succeed through the client's retries and be readable afterwards.
func TestTransferOverGRPC(t *testing.T) {
	c := newCluster(t, 3)
	cl, err := client.New(c.peers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.Put(ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	acked := map[string]string{}
	var errs []error
	for w := 0; w < 4; w++ {
		wcl, err := client.New(c.peers)
		if err != nil {
			t.Fatal(err)
		}
		defer wcl.Close()
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k, v := fmt.Sprintf("w%d-%d", w, i), fmt.Sprint(i)
				pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
				err := wcl.Put(pctx, k, v)
				pcancel()
				mu.Lock()
				if err != nil {
					errs = append(errs, err)
				} else {
					acked[k] = v
				}
				mu.Unlock()
			}
		}(w)
	}

	for i := 0; i < 4; i++ {
		time.Sleep(150 * time.Millisecond)
		l := c.leader()
		want := ""
		if i%2 == 1 {
			want = c.others(l)[0] // explicit target
		}
		got, err := cl.TransferLeadership(ctx, want)
		if err != nil {
			t.Fatalf("transfer %d from %s to %q: %v", i, l, want, err)
		}
		if want != "" && got != want {
			t.Fatalf("transfer chose %s, asked for %s", got, want)
		}
		waitFor(t, func() bool { _, ok := c.srv(got).Node.State(); return ok })
		t.Logf("transfer %d: %s -> %s", i, l, got)
	}
	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("%d writes failed during transfers, first: %v", len(errs), errs[0])
	}
	for k, v := range acked {
		got, found, err := cl.Get(ctx, k)
		if err != nil || !found || got != v {
			t.Fatalf("acknowledged %s=%s, read %q found=%v err=%v", k, v, got, found, err)
		}
	}
	t.Logf("%d writes acknowledged across 4 transfers, all readable", len(acked))
}

// TestProposalsDuringTransferAreRetried: the transfer target is down, so
// the transfer holds the leader in its no-proposals state for a full
// election timeout and then gives up. A client write sent in that window is
// refused with not_leader, retried by the client, and succeeds on the same
// leader once the transfer is aborted.
func TestProposalsDuringTransferAreRetried(t *testing.T) {
	c := newCluster(t, 3)
	cl, err := client.New(c.peers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.Put(ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	l := c.leader()
	target := c.others(l)[0]
	c.stop(target)
	ln := c.srv(l).Node
	term, _ := ln.State()
	done := make(chan error, 1)
	start := time.Now()
	go func() { _, err := ln.TransferLeadership(ctx, target); done <- err }()
	for ln.TransferTarget() != target {
		time.Sleep(time.Millisecond)
	}
	if _, _, err := ln.Propose([]byte("x")); !errors.Is(err, raft.ErrTransferring) {
		t.Fatalf("Propose during transfer: %v", err)
	}
	if err := cl.Put(ctx, "during", "2"); err != nil {
		t.Fatalf("write during transfer: %v", err)
	}
	took := time.Since(start)
	if err := <-done; !errors.Is(err, raft.ErrTransferTimeout) {
		t.Fatalf("transfer to a stopped node: %v, want timeout", err)
	}
	// The write could only succeed after the abort, one election timeout
	// (150 ms here) after the transfer started.
	if took < 140*time.Millisecond {
		t.Fatalf("write succeeded after %v, while the transfer should still have been running", took)
	}
	if nt, ok := ln.State(); !ok || nt != term {
		t.Fatalf("leader after abort: leader=%v term %d -> %d", ok, term, nt)
	}
	if v, _, err := cl.Get(ctx, "during"); err != nil || v != "2" {
		t.Fatalf("read back: %q %v", v, err)
	}
	t.Logf("write sent during the transfer succeeded after %v", took)
	c.start(target)
}

// TestGracefulStopTransfers: Stop(Graceful) on the leader hands leadership
// to another node before shutting down, so the new leader comes from a
// TimeoutNow election rather than an election timeout.
func TestGracefulStopTransfers(t *testing.T) {
	c := newCluster(t, 3)
	cl, err := client.New(c.peers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.Put(ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	l := c.leader()
	c.mu.Lock()
	s := c.srvs[l]
	delete(c.srvs, l)
	c.mu.Unlock()
	start := time.Now()
	s.Stop(server.Graceful(time.Second))
	stopped := time.Since(start)
	nl := c.leader()
	if got := c.srv(nl).Node.Status().TransferElections; got != 1 {
		t.Fatalf("new leader %s has %d transfer elections, want 1 (it was not a handoff)", nl, got)
	}
	if err := cl.Put(ctx, "b", "2"); err != nil {
		t.Fatal(err)
	}
	t.Logf("graceful stop of %s took %v; %s leads", l, stopped, nl)
}
