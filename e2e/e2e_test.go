// Package e2e tests real servers over gRPC with on-disk storage: the same
// code path as quorumd, just in one process.
package e2e

import (
	"context"
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bever209/quorum/client"
	"github.com/bever209/quorum/linearizability"
	"github.com/bever209/quorum/server"
)

func freePorts(t *testing.T, n int) []string {
	var out []string
	var ls []net.Listener
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

type cluster struct {
	t      *testing.T
	peers  map[string]string // bootstrap members
	joined map[string]string // nodes started with Join (id -> addr)
	dirs   map[string]string
	mu     sync.Mutex
	srvs   map[string]*server.Server
}

func newCluster(t *testing.T, n int) *cluster {
	ports := freePorts(t, n)
	c := &cluster{t: t, peers: map[string]string{}, joined: map[string]string{}, dirs: map[string]string{}, srvs: map[string]*server.Server{}}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i+1)
		c.peers[id] = ports[i]
		c.dirs[id] = t.TempDir()
	}
	for id := range c.peers {
		c.start(id)
	}
	t.Cleanup(func() {
		c.mu.Lock()
		var ids []string
		for id := range c.srvs {
			ids = append(ids, id)
		}
		c.mu.Unlock()
		for _, id := range ids {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) start(id string) {
	var s *server.Server
	var err error
	peers, join := c.peers, false
	if addr, ok := c.joined[id]; ok {
		peers, join = map[string]string{id: addr}, true
	}
	for i := 0; i < 50; i++ { // the port may linger briefly after a stop
		s, err = server.Start(server.Config{ID: id, Peers: peers, Join: join, DataDir: c.dirs[id],
			ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond, SnapshotEvery: 300})
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.srvs[id] = s
	c.mu.Unlock()
}

func (c *cluster) stop(id string) {
	c.mu.Lock()
	s := c.srvs[id]
	delete(c.srvs, id)
	c.mu.Unlock()
	if s != nil {
		s.Stop()
	}
}

func (c *cluster) leader() string {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for id, s := range c.srvs {
			if _, ok := s.Node.State(); ok {
				c.mu.Unlock()
				return id
			}
		}
		c.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return ""
}

// TestAcknowledgedWritesSurviveFailover: every write the client reports as
// successful must be readable after the leader is killed and the cluster
// fully restarted from disk.
func TestAcknowledgedWritesSurviveFailover(t *testing.T) {
	c := newCluster(t, 3)
	cl, err := client.New(c.peers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	acked := map[string]string{}
	for round := 0; round < 4; round++ {
		for i := 0; i < 25; i++ {
			k, v := fmt.Sprintf("r%d-k%d", round, i), fmt.Sprintf("v%d", i)
			if err := cl.Put(ctx, k, v); err == nil {
				acked[k] = v
			}
		}
		// Kill the leader and immediately write again, during the election.
		c.stop(c.leader())
		k := fmt.Sprintf("during-election-%d", round)
		if err := cl.Put(ctx, k, "x"); err == nil {
			acked[k] = "x"
		}
		for id := range c.peers {
			c.mu.Lock()
			_, up := c.srvs[id]
			c.mu.Unlock()
			if !up {
				c.start(id)
			}
		}
	}
	for id := range c.peers {
		c.stop(id)
	}
	for id := range c.peers {
		c.start(id)
	}
	for k, want := range acked {
		got, found, err := cl.Get(ctx, k)
		if err != nil || !found || got != want {
			t.Fatalf("acknowledged write %s=%s lost after restart (got %q found=%v err=%v)", k, want, got, found, err)
		}
	}
	t.Logf("%d acknowledged writes all present after 4 leader kills and a full-cluster restart", len(acked))
}

// TestLinearizableOverGRPC runs concurrent clients through the real client
// library while leaders are repeatedly stopped and restarted from disk.
func TestLinearizableOverGRPC(t *testing.T) {
	c := newCluster(t, 3)
	var mu sync.Mutex
	var hist []linearizability.Op
	epoch := time.Now()
	now := func() int64 { return int64(time.Since(epoch)) }
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		cl, err := client.New(c.peers)
		if err != nil {
			t.Fatal(err)
		}
		cl.AttemptTimeout = 400 * time.Millisecond
		wg.Add(1)
		go func(w int, cl *client.Client) {
			defer wg.Done()
			defer cl.Close()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("k%d", i%3)
				op := linearizability.Op{ClientID: w, Key: key, Call: now()}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				var err error
				if i%2 == 0 {
					op.Kind = linearizability.Get
					op.Value, op.Found, err = cl.Get(ctx, key)
				} else {
					op.Kind = linearizability.Put
					op.Value = fmt.Sprintf("w%d-%d", w, i)
					err = cl.Put(ctx, key, op.Value)
				}
				cancel()
				if err != nil {
					op.Unknown = true
				} else {
					op.Return = now()
				}
				mu.Lock()
				hist = append(hist, op)
				mu.Unlock()
			}
		}(w, cl)
	}
	for round := 0; round < 5; round++ {
		time.Sleep(700 * time.Millisecond)
		l := c.leader()
		c.stop(l)
		time.Sleep(300 * time.Millisecond)
		c.start(l)
	}
	close(stop)
	wg.Wait()
	res := linearizability.Check(hist, 60*time.Second)
	unknown := 0
	for _, op := range hist {
		if op.Unknown {
			unknown++
		}
	}
	t.Logf("%d ops over gRPC (%d unknown) through 5 leader restarts: linearizable=%v", len(hist), unknown, res.OK)
	if !res.OK {
		t.Fatalf("not linearizable on %s:\n%s", res.BadKey, res.Detail)
	}
}

// TestMembershipOverGRPC: start a 3-node cluster, start a fourth quorumd-like
// server in join mode, add it with the admin RPC, remove the leader, then
// restart everything from disk and check the configuration and data.
func TestMembershipOverGRPC(t *testing.T) {
	c := newCluster(t, 3)
	n4 := freePorts(t, 1)[0]
	c.joined["n4"] = n4
	c.dirs["n4"] = t.TempDir()
	c.start("n4")

	all := map[string]string{"n4": n4}
	for id, a := range c.peers {
		all[id] = a
	}
	cl, err := client.New(all)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for i := 0; i < 200; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	m, err := cl.AddServer(ctx, "n4", n4)
	if err != nil {
		t.Fatalf("add n4: %v", err)
	}
	if got := voters(m); got != "n1,n2,n3,n4" {
		t.Fatalf("voters after add = %s", got)
	}
	// n4 got the data and is a full member.
	waitFor(t, func() bool { v, ok := c.srv("n4").Store.StaleGet("k199"); return ok && v == "v" })

	old := c.leader()
	m, err = cl.RemoveServer(ctx, old)
	if err != nil {
		t.Fatalf("remove leader %s: %v", old, err)
	}
	if strings.Contains(voters(m), old) {
		t.Fatalf("removed leader still listed: %s", voters(m))
	}
	if err := cl.Put(ctx, "after-remove", "x"); err != nil {
		t.Fatal(err)
	}
	m, err = cl.Members(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if m.Leader == old || !m.Committed || len(m.Members) != 3 {
		t.Fatalf("members after removing %s: %+v", old, m)
	}

	// Restart every server from disk (the removed one too).
	c.mu.Lock()
	var ids []string
	for id := range c.srvs {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.stop(id)
	}
	for _, id := range ids {
		c.start(id)
	}
	m, err = cl.Members(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(voters(m), old) || len(m.Members) != 3 {
		t.Fatalf("config after full restart: %s", voters(m))
	}
	for _, k := range []string{"k0", "k199", "after-remove"} {
		if _, found, err := cl.Get(ctx, k); err != nil || !found {
			t.Fatalf("get %s after restart: found=%v err=%v", k, found, err)
		}
	}
	t.Logf("added n4 over gRPC, removed leader %s, config %s survived a full restart", old, voters(m))
}

func voters(m *client.Membership) string {
	var v []string
	for _, x := range m.Members {
		if x.Voter {
			v = append(v, x.ID)
		}
	}
	sort.Strings(v)
	return strings.Join(v, ",")
}

func (c *cluster) srv(id string) *server.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.srvs[id]
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
