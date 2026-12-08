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
	ids       []string // every node, including spares that start outside the config
	initial   []string // bootstrap voters
	joined    map[string]bool
	net       *memnet.Network
	mu        sync.Mutex
	reps      map[string]*replica
	storages  map[string]*raft.MemoryStorage
	epoch     time.Time
	restartMu sync.Mutex

	confMu    sync.Mutex
	adds      int // successful membership changes
	removes   int
	transfers int            // leadership transfers that completed
	tried     int            // leadership transfers attempted
	refused   map[string]int // failed attempts by error
}

// newCluster starts n voters plus `spares` nodes in join mode, which are
// outside the configuration until a membership change adds them.
func newCluster(t *testing.T, n, spares int) *cluster {
	c := &cluster{t: t, net: memnet.New(), reps: map[string]*replica{}, storages: map[string]*raft.MemoryStorage{},
		epoch: time.Now(), joined: map[string]bool{}, refused: map[string]int{}}
	for i := 0; i < n+spares; i++ {
		id := fmt.Sprintf("n%d", i+1)
		c.ids = append(c.ids, id)
		if i < n {
			c.initial = append(c.initial, id)
		} else {
			c.joined[id] = true
		}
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
	node, err := raft.NewNode(raft.Config{ID: id, Peers: c.initial, Join: c.joined[id], ElectionTimeout: 150 * time.Millisecond,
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
	spares   int // extra nodes that start outside the configuration
	// after, if set, runs once the clients have stopped (before checking).
	after func(c *cluster)
}

func runScenario(t *testing.T, sc scenario) linearizability.Result {
	c := newCluster(t, sc.nodes, sc.spares)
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
	if sc.after != nil {
		sc.after(c)
	}

	unknown := 0
	for _, op := range history {
		if op.Unknown {
			unknown++
		}
	}
	// The fault-free membership run records about 400,000 ops, and with
	// -race checking them takes 50 to 56 s, too close to a 60 s budget.
	checkStart := time.Now()
	res := linearizability.Check(history, 180*time.Second)
	checkTook := time.Since(checkStart)
	msgs, dropped := c.net.Stats()
	t.Logf("%s: %d ops (%d with unknown outcome) on %d keys, %d messages (%d dropped) -> linearizable=%v timedOut=%v (checked in %v)",
		sc.name, len(history), unknown, res.Keys, msgs, dropped, res.OK, res.TimedOut, checkTook.Round(time.Millisecond))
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

// leaderRep returns the replica that is leader in the highest term, if any.
func (c *cluster) leaderRep() *replica {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best *replica
	var top uint64
	for _, r := range c.reps {
		if term, ok := r.node.State(); ok && term >= top {
			best, top = r, term
		}
	}
	return best
}

// membershipChanges keeps changing the configuration through the leader:
// it adds a non-voter (spare or previously removed node) or removes a
// random voter, which may be the leader itself. Voters stay between 3 and 5.
// About one step in three is a leadership transfer instead, to a random
// voter or (with no target) to the one the leader picks. The first step is
// always a transfer, so even a short run tries one.
func membershipChanges(c *cluster, rng *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(150+rng.Intn(350)) * time.Millisecond):
		}
		r := c.leaderRep()
		if r == nil {
			continue
		}
		m, _, _ := r.node.Membership()
		var outside []string
		for _, id := range c.ids {
			if !m.IsVoter(id) {
				outside = append(outside, id)
			}
		}
		add := len(m.Voters) < 5 && len(outside) > 0 && (len(m.Voters) <= 3 || rng.Intn(2) == 0)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var err error
		var what string
		c.confMu.Lock()
		first := c.tried == 0
		c.confMu.Unlock()
		if first || rng.Intn(3) == 0 {
			target := ""
			if rng.Intn(2) == 0 {
				target = m.Voters[rng.Intn(len(m.Voters))]
			}
			var got string
			got, err = r.node.TransferLeadership(ctx, target)
			cancel()
			c.confMu.Lock()
			c.tried++
			if err != nil {
				c.refused["transfer: "+err.Error()]++
			} else {
				c.transfers++
			}
			c.confMu.Unlock()
			if err == nil {
				c.t.Logf("transfer to %q (chose %s) ok", target, got)
			}
			continue
		}
		if add {
			id := outside[rng.Intn(len(outside))]
			what = "add " + id
			err = r.node.AddServer(ctx, id, "")
		} else if len(m.Voters) > 3 {
			id := m.Voters[rng.Intn(len(m.Voters))]
			what = "remove " + id
			err = r.node.RemoveServer(ctx, id)
		}
		cancel()
		if what == "" {
			continue
		}
		c.confMu.Lock()
		switch {
		case err != nil:
			c.refused[err.Error()]++
		case add:
			c.adds++
		default:
			c.removes++
		}
		c.confMu.Unlock()
		if err == nil {
			c.t.Logf("membership: %s ok", what)
		}
	}
}

// checkConfigConverges heals everything and waits until all running nodes
// that are members agree on one committed configuration of 3 to 5 voters.
func checkConfigConverges(c *cluster) {
	c.net.SetUnreliable(0, 0, 0)
	c.net.Heal()
	for _, id := range c.ids {
		c.startIfDown(id)
	}
	deadline := time.Now().Add(15 * time.Second)
	var why string
	for time.Now().Before(deadline) {
		why = ""
		r := c.leaderRep()
		if r == nil {
			why = "no leader"
			time.Sleep(50 * time.Millisecond)
			continue
		}
		want, _, _ := r.node.Membership()
		if n := len(want.Voters); n < 3 || n > 5 {
			c.t.Fatalf("leader's config has %d voters: %v", n, want.Voters)
		}
		for _, id := range want.Voters {
			rr := c.rep(id)
			if rr == nil {
				why = id + " down"
				break
			}
			m, idx, committed := rr.node.Membership()
			if fmt.Sprint(m.Voters) != fmt.Sprint(want.Voters) || !committed {
				why = fmt.Sprintf("%s has %v @%d committed=%v, leader has %v", id, m.Voters, idx, committed, want.Voters)
				break
			}
		}
		if why == "" {
			c.confMu.Lock()
			c.t.Logf("final config %v (learners %v); %d adds, %d removes, %d transfers succeeded; refused: %v",
				want.Voters, want.Learners, c.adds, c.removes, c.transfers, c.refused)
			c.confMu.Unlock()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("configuration did not converge: %s", why)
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

// TestLinearizableMembershipChanges: the cluster grows and shrinks between
// 3 and 5 voters (from a pool of 6 nodes, removing the leader too) and
// leadership is transferred at random, while clients run and the network
// partitions and nodes crash and restart.
func TestLinearizableMembershipChanges(t *testing.T) {
	totalTransfers := 0
	defer func() {
		if !t.Failed() && totalTransfers == 0 {
			t.Fatal("no leadership transfer succeeded in any variant")
		}
	}()
	for _, sc := range []scenario{
		{name: "membership+partitions+crashes", nodes: 3, spares: 3, clients: 8, keys: 5,
			duration: dur(4*time.Second, 15*time.Second)},
		{name: "membership+partitions+crashes+10%-loss+delay", nodes: 3, spares: 3, clients: 8, keys: 5,
			duration: dur(3*time.Second, 15*time.Second), drop: 0.1, maxDelay: 25 * time.Millisecond},
	} {
		var changes, transfers, tried int
		sc.nemesis = func(c *cluster, rng *rand.Rand, stop <-chan struct{}) {
			done := make(chan struct{})
			mrng := rand.New(rand.NewSource(rng.Int63()))
			go func() { membershipChanges(c, mrng, stop); close(done) }()
			everything(c, rng, stop)
			<-done
		}
		sc.after = func(c *cluster) {
			checkConfigConverges(c)
			c.confMu.Lock()
			changes = c.adds + c.removes
			transfers = c.transfers
			tried = c.tried
			c.confMu.Unlock()
		}
		r := runScenario(t, sc)
		if !r.OK {
			t.Fatalf("%s: not linearizable on key %s:\n%s", sc.name, r.BadKey, r.Detail)
		}
		if changes == 0 {
			t.Fatalf("%s: no membership change succeeded, so the scenario tested nothing", sc.name)
		}
		if tried == 0 {
			t.Fatalf("%s: no leadership transfer was attempted", sc.name)
		}
		// Under loss and crashes a short run may see every transfer fail
		// (time out, or the leader crash), so successes are counted over
		// both variants.
		totalTransfers += transfers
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
