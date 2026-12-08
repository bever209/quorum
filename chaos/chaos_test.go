// Package chaos runs the replicated KV store under injected faults and
// verifies the recorded client history is linearizable.
package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/bever209/quorum/kv"
	"github.com/bever209/quorum/linearizability"
	"github.com/bever209/quorum/memnet"
	"github.com/bever209/quorum/raft"
)

type replica struct {
	node  *raft.Node
	store *kv.Store
}

type cluster struct {
	t         *testing.T
	ids       []string
	net       *memnet.Network
	mu        sync.Mutex
	reps      map[string]*replica
	storages  map[string]*raft.MemoryStorage
	epoch     time.Time
	restartMu sync.Mutex
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, net: memnet.New(), reps: map[string]*replica{}, storages: map[string]*raft.MemoryStorage{}, epoch: time.Now()}
	for i := 0; i < n; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i+1))
	}
	for _, id := range c.ids {
		c.storages[id] = raft.NewMemoryStorage()
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.crash(id)
		}
	})
	return c
}

// startIfDown starts id unless it is already running.
func (c *cluster) startIfDown(id string) {
	c.restartMu.Lock()
	defer c.restartMu.Unlock()
	if c.rep(id) == nil {
		c.start(id)
	}
}

func (c *cluster) start(id string) {
	ch := make(chan raft.ApplyMsg, 256)
	node, err := raft.NewNode(raft.Config{ID: id, Peers: c.ids, ElectionTimeout: 150 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond, Storage: c.storages[id], Transport: c.net.Transport(id), ApplyCh: ch})
	if err != nil {
		c.t.Fatal(err)
	}
	store := kv.New(node, ch, 200) // snapshot every 200 entries
	c.mu.Lock()
	c.reps[id] = &replica{node, store}
	c.mu.Unlock()
	c.net.Register(id, node)
}

func (c *cluster) crash(id string) {
	c.net.Register(id, nil)
	c.mu.Lock()
	r := c.reps[id]
	delete(c.reps, id)
	c.mu.Unlock()
	if r != nil {
		r.node.Stop()
		r.store.Stop()
	}
}

func (c *cluster) rep(id string) *replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reps[id]
}

func (c *cluster) now() int64 { return int64(time.Since(c.epoch)) }

// worker is an in-process client with the same retry rules as package client.
type worker struct {
	c        *cluster
	id       int
	clientID string
	seq      uint64
	leader   string
	rng      *rand.Rand
	stale    bool // control experiment: read local state without ReadIndex
}

func (w *worker) order() []string {
	out := []string{}
	if w.leader != "" {
		out = append(out, w.leader)
	}
	for _, id := range w.c.ids {
		if id != w.leader {
			out = append(out, id)
		}
	}
	return out
}

func (w *worker) attempt(fn func(r *replica, ctx context.Context) error) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range w.order() {
			r := w.c.rep(id)
			if r == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			err := fn(r, ctx)
			cancel()
			if err == nil {
				w.leader = id
				return true
			}
			var nl *kv.NotLeaderError
			if errors.As(err, &nl) && nl.Leader != "" {
				w.leader = nl.Leader
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func (w *worker) run(stop <-chan struct{}, keys int, record func(linearizability.Op)) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		key := fmt.Sprintf("k%d", w.rng.Intn(keys))
		op := linearizability.Op{ClientID: w.id, Key: key, Call: w.c.now()}
		roll := w.rng.Intn(100)
		switch {
		case roll < 50:
			op.Kind = linearizability.Get
			ok := w.attempt(func(r *replica, ctx context.Context) error {
				if w.stale {
					// Bug under test: serve the read from whatever replica
					// answers first, without asking the leader.
					rs := w.c.ids
					rr := w.c.rep(rs[w.rng.Intn(len(rs))])
					if rr == nil {
						rr = r
					}
					op.Value, op.Found = rr.store.StaleGet(key)
					return nil
				}
				v, f, err := r.store.Get(ctx, key)
				op.Value, op.Found = v, f
				return err
			})
			op.Unknown = !ok
		default:
			w.seq++
			cmd := kv.Command{Key: key, ClientID: w.clientID, Seq: w.seq}
			switch {
			case roll < 80:
				op.Kind, cmd.Op = linearizability.Put, kv.OpPut
				op.Value = fmt.Sprintf("c%d-%d", w.id, w.seq)
				cmd.Value = op.Value
			case roll < 90:
				op.Kind, cmd.Op = linearizability.Delete, kv.OpDelete
			default:
				op.Kind, cmd.Op = linearizability.CAS, kv.OpCAS
				op.Value = fmt.Sprintf("c%d-%d", w.id, w.seq)
				cmd.Value = op.Value
				// Guess the expected value from a recent read; often wrong,
				// which exercises both CAS outcomes.
				if r := w.c.rep(w.order()[0]); r != nil {
					v, f := r.store.StaleGet(key)
					op.Expected, op.ExpMiss = v, !f
					cmd.Expected, cmd.ExpectMissing = v, !f
				}
			}
			var res kv.Result
			ok := w.attempt(func(r *replica, ctx context.Context) error {
				var err error
				res, err = r.store.Write(ctx, cmd)
				return err
			})
			op.Unknown = !ok
			op.OK = res.OK
		}
		if !op.Unknown {
			op.Return = w.c.now()
		}
		record(op)
	}
}

type scenario struct {
	name     string
	nodes    int
	clients  int
	keys     int
	duration time.Duration
	drop     float64
	maxDelay time.Duration
	nemesis  func(c *cluster, rng *rand.Rand, stop <-chan struct{})
	stale    bool
}

func runScenario(t *testing.T, sc scenario) linearizability.Result {
	c := newCluster(t, sc.nodes)
	c.net.SetUnreliable(sc.drop, 0, sc.maxDelay)
	var mu sync.Mutex
	var history []linearizability.Op
	record := func(op linearizability.Op) {
		mu.Lock()
		history = append(history, op)
		mu.Unlock()
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < sc.clients; i++ {
		wg.Add(1)
		w := &worker{c: c, id: i, clientID: fmt.Sprintf("client-%d", i), rng: rand.New(rand.NewSource(int64(i) + 1)), stale: sc.stale}
		go func() { defer wg.Done(); w.run(stop, sc.keys, record) }()
	}
	if sc.nemesis != nil {
		wg.Add(1)
		go func() { defer wg.Done(); sc.nemesis(c, rand.New(rand.NewSource(99)), stop) }()
	}
	time.Sleep(sc.duration)
	close(stop)
	wg.Wait()

	unknown := 0
	for _, op := range history {
		if op.Unknown {
			unknown++
		}
	}
	res := linearizability.Check(history, 60*time.Second)
	msgs, dropped := c.net.Stats()
	t.Logf("%s: %d ops (%d with unknown outcome) on %d keys, %d messages (%d dropped) -> linearizable=%v timedOut=%v",
		sc.name, len(history), unknown, res.Keys, msgs, dropped, res.OK, res.TimedOut)
	if res.TimedOut {
		t.Fatalf("%s: checker timed out", sc.name)
	}
	return res
}

func randomPartitions(c *cluster, rng *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			c.net.Heal()
			return
		case <-time.After(time.Duration(300+rng.Intn(700)) * time.Millisecond):
		}
		if rng.Intn(3) == 0 {
			c.net.Heal()
			continue
		}
		perm := rng.Perm(len(c.ids))
		cut := 1 + rng.Intn(len(c.ids)-1)
		var a, b []string
		for i, p := range perm {
			if i < cut {
				a = append(a, c.ids[p])
			} else {
				b = append(b, c.ids[p])
			}
		}
		c.net.Partition(a, b)
	}
}

func crashRestart(c *cluster, rng *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			for _, id := range c.ids {
				c.startIfDown(id)
			}
			return
		case <-time.After(time.Duration(300+rng.Intn(600)) * time.Millisecond):
		}
		id := c.ids[rng.Intn(len(c.ids))]
		downFor := time.Duration(100+rng.Intn(400)) * time.Millisecond
		c.restartMu.Lock()
		running := c.rep(id) != nil
		if running {
			c.crash(id)
		}
		c.restartMu.Unlock()
		if running {
			go func() {
				time.Sleep(downFor)
				select {
				case <-stop:
				default:
					c.startIfDown(id)
				}
			}()
		}
	}
}

func everything(c *cluster, rng *rand.Rand, stop <-chan struct{}) {
	done := make(chan struct{})
	prng := rand.New(rand.NewSource(rng.Int63())) // seeded before the goroutine starts
	go func() { randomPartitions(c, prng, stop); close(done) }()
	crashRestart(c, rng, stop)
	<-done
}

func dur(short, long time.Duration) time.Duration {
	if testing.Short() {
		return short
	}
	return long
}

func TestLinearizableHealthy(t *testing.T) {
	r := runScenario(t, scenario{name: "healthy", nodes: 3, clients: 8, keys: 5, duration: dur(2*time.Second, 5*time.Second)})
	if !r.OK {
		t.Fatalf("not linearizable on key %s:\n%s", r.BadKey, r.Detail)
	}
}

func TestLinearizablePartitions(t *testing.T) {
	r := runScenario(t, scenario{name: "partitions", nodes: 5, clients: 8, keys: 5, duration: dur(3*time.Second, 10*time.Second), nemesis: randomPartitions})
	if !r.OK {
		t.Fatalf("not linearizable on key %s:\n%s", r.BadKey, r.Detail)
	}
}

func TestLinearizableCrashes(t *testing.T) {
	r := runScenario(t, scenario{name: "crash-restart", nodes: 5, clients: 8, keys: 5, duration: dur(3*time.Second, 10*time.Second), nemesis: crashRestart})
	if !r.OK {
		t.Fatalf("not linearizable on key %s:\n%s", r.BadKey, r.Detail)
	}
}

func TestLinearizableEverything(t *testing.T) {
	r := runScenario(t, scenario{name: "partitions+crashes+10%-loss+delay", nodes: 5, clients: 10, keys: 5,
		duration: dur(3*time.Second, 15*time.Second), drop: 0.1, maxDelay: 25 * time.Millisecond, nemesis: everything})
	if !r.OK {
		t.Fatalf("not linearizable on key %s:\n%s", r.BadKey, r.Detail)
	}
}

// TestCheckerCatchesStaleReads is the control experiment: serve reads from
// any replica's local state instead of going through ReadIndex on the
// leader. Partitioned or lagging followers return old data, and the checker
// must notice. (Leader-only local reads are much harder to catch here because
// check-quorum makes an isolated leader step down before a new one is elected.)
func TestCheckerCatchesStaleReads(t *testing.T) {
	caught := false
	for attempt := 0; attempt < 5 && !caught; attempt++ {
		r := runScenario(t, scenario{name: "stale-reads (control)", nodes: 5, clients: 10, keys: 3,
			duration: 4 * time.Second, maxDelay: 5 * time.Millisecond, nemesis: randomPartitions, stale: true})
		caught = !r.OK
	}
	if !caught {
		t.Fatal("checker never flagged reads served without ReadIndex")
	}
}
