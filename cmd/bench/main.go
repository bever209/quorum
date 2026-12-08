// bench measures a real Quorum cluster: N servers over loopback gRPC with
// fsync'd on-disk logs, C concurrent clients.
//
//	go run ./cmd/bench -nodes 3 -clients 64 -duration 10s -reads 0.5
//	go run ./cmd/bench -failover 10
//	go run ./cmd/bench -handoff transfer -rounds 50   # or kill, remove
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bever209/quorum/client"
	"github.com/bever209/quorum/server"
)

type cluster struct {
	peers  map[string]string
	dirs   map[string]string
	srvs   map[string]*server.Server
	noSync bool
	mu     sync.Mutex
}

func newCluster(n int, noSync bool) *cluster {
	c := &cluster{peers: map[string]string{}, dirs: map[string]string{}, srvs: map[string]*server.Server{}, noSync: noSync}
	for i := 0; i < n; i++ {
		l, _ := net.Listen("tcp", "127.0.0.1:0")
		id := fmt.Sprintf("n%d", i+1)
		c.peers[id] = l.Addr().String()
		l.Close()
		d, _ := os.MkdirTemp("", "quorum-bench-"+id)
		c.dirs[id] = d
	}
	for id := range c.peers {
		c.start(id)
	}
	return c
}

func (c *cluster) start(id string) {
	for i := 0; ; i++ {
		s, err := server.Start(server.Config{ID: id, Peers: c.peers, DataDir: c.dirs[id], NoSync: c.noSync,
			ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 50 * time.Millisecond, SnapshotEvery: 20000})
		if err == nil {
			c.mu.Lock()
			c.srvs[id] = s
			c.mu.Unlock()
			return
		}
		if i > 100 {
			panic(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *cluster) leader() string {
	for {
		for id, s := range c.srvs {
			if _, ok := s.Node.State(); ok {
				return id
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

var electionMs []float64

// leaderAmong returns once a live node is leader. Each node is polled by
// its own goroutine: State takes the node's mutex, which a voter holds while
// it fsyncs its vote, so polling the nodes one after another let a busy
// voter delay noticing the new leader by up to one fsync per node.
func (c *cluster) leaderAmong() {
	srvs := c.snapshotSrvs()
	done := make(chan struct{})
	var once sync.Once
	for _, s := range srvs {
		go func(s *server.Server) {
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, ok := s.Node.State(); ok {
					once.Do(func() { close(done) })
					return
				}
				time.Sleep(time.Millisecond)
			}
		}(s)
	}
	<-done
}

// waitCaughtUp blocks until every node follows leader l and holds the same
// last log index and commit index. The failover model assumes every
// survivor is an eligible candidate; a node restarted in the previous round
// that has not caught up yet could not win an election.
func (c *cluster) waitCaughtUp(l string) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		ls := c.srvs[l].Node.Status()
		ok := true
		for _, s := range c.srvs {
			st := s.Node.Status()
			if st.Leader != l || st.LastLogIndex != ls.LastLogIndex || st.CommitIndex != ls.CommitIndex {
				ok = false
				break
			}
		}
		c.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	panic("cluster did not catch up within 10s")
}

func (c *cluster) snapshotSrvs() []*server.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*server.Server, 0, len(c.srvs))
	for _, s := range c.srvs {
		out = append(out, s)
	}
	return out
}

func (c *cluster) close() {
	for id, s := range c.srvs {
		s.Stop()
		os.RemoveAll(c.dirs[id])
	}
}

type stats struct {
	mu     sync.Mutex
	writes []time.Duration
	reads  []time.Duration
}

func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return d[int(float64(len(d)-1)*p)]
}

type result struct {
	Nodes        int     `json:"nodes"`
	Clients      int     `json:"clients"`
	ReadFraction float64 `json:"read_fraction"`
	DurationSec  float64 `json:"duration_s"`
	Fsync        bool    `json:"fsync"`
	OpsPerSec    float64 `json:"ops_per_sec"`
	WritesPerSec float64 `json:"writes_per_sec"`
	ReadsPerSec  float64 `json:"reads_per_sec"`
	WriteP50ms   float64 `json:"write_p50_ms"`
	WriteP99ms   float64 `json:"write_p99_ms"`
	ReadP50ms    float64 `json:"read_p50_ms"`
	ReadP99ms    float64 `json:"read_p99_ms"`
	// Mean latency over all successful ops, for the Little's law check:
	// with C closed-loop clients and no think time, ops/s = C / mean.
	MeanMs      float64 `json:"mean_ms"`
	WriteMeanMs float64 `json:"write_mean_ms"`
	ReadMeanMs  float64 `json:"read_mean_ms"`
	Errors      int64   `json:"errors"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func mean(ds ...[]time.Duration) float64 {
	var sum time.Duration
	n := 0
	for _, d := range ds {
		for _, x := range d {
			sum += x
		}
		n += len(d)
	}
	if n == 0 {
		return 0
	}
	return ms(sum) / float64(n)
}

func load(nodes, clients int, dur time.Duration, readFrac float64, valueSize int, noSync bool) result {
	c := newCluster(nodes, noSync)
	defer c.close()
	c.leader()
	val := make([]byte, valueSize)
	for i := range val {
		val[i] = 'a' + byte(i%26)
	}
	st := &stats{}
	var errs atomic.Int64
	var wg sync.WaitGroup
	deadline := time.Now().Add(dur)
	start := time.Now()
	for w := 0; w < clients; w++ {
		cl, err := client.New(c.peers)
		if err != nil {
			panic(err)
		}
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			defer cl.Close()
			rng := rand.New(rand.NewSource(int64(w)))
			var wl, rl []time.Duration
			for time.Now().Before(deadline) {
				key := fmt.Sprintf("key-%d", rng.Intn(10000))
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				t0 := time.Now()
				var err error
				isRead := rng.Float64() < readFrac
				if isRead {
					_, _, err = cl.Get(ctx, key)
				} else {
					err = cl.Put(ctx, key, string(val))
				}
				lat := time.Since(t0)
				cancel()
				if err != nil {
					errs.Add(1)
					continue
				}
				if isRead {
					rl = append(rl, lat)
				} else {
					wl = append(wl, lat)
				}
			}
			st.mu.Lock()
			st.writes = append(st.writes, wl...)
			st.reads = append(st.reads, rl...)
			st.mu.Unlock()
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	r := result{Nodes: nodes, Clients: clients, ReadFraction: readFrac, DurationSec: el, Fsync: !noSync,
		WritesPerSec: float64(len(st.writes)) / el, ReadsPerSec: float64(len(st.reads)) / el,
		WriteP50ms: ms(pct(st.writes, .5)), WriteP99ms: ms(pct(st.writes, .99)),
		ReadP50ms: ms(pct(st.reads, .5)), ReadP99ms: ms(pct(st.reads, .99)), Errors: errs.Load(),
		MeanMs: mean(st.writes, st.reads), WriteMeanMs: mean(st.writes), ReadMeanMs: mean(st.reads)}
	r.OpsPerSec = r.WritesPerSec + r.ReadsPerSec
	return r
}

// failover kills the leader under a steady write load and measures how long
// until a write succeeds again.
func failover(rounds, nodes int) []float64 {
	c := newCluster(nodes, false)
	defer c.close()
	cl, err := client.New(c.peers)
	if err != nil {
		panic(err)
	}
	defer cl.Close()
	cl.AttemptTimeout = 100 * time.Millisecond
	var out []float64
	electionMs = nil
	for r := 0; r < rounds; r++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		l := c.leader()
		c.waitCaughtUp(l)
		// A write right before the kill means every follower heard from
		// the leader within about a millisecond of its death, so the
		// heartbeat age at the kill is close to zero (see DESIGN.md).
		cl.Put(ctx, "warm", "x")
		l = c.leader()
		c.mu.Lock()
		dead := c.srvs[l]
		delete(c.srvs, l)
		c.mu.Unlock()
		dead.Stop()
		t0 := time.Now()
		elected := make(chan time.Duration, 1)
		go func() { c.leaderAmong(); elected <- time.Since(t0) }()
		if err := cl.Put(ctx, fmt.Sprintf("after-%d", r), "y"); err != nil {
			panic(err)
		}
		out = append(out, ms(time.Since(t0)))
		electionMs = append(electionMs, ms(<-elected))
		cancel()
		c.start(l)
		time.Sleep(500 * time.Millisecond)
	}
	return out
}

// leaderExcept returns once a live node other than old is leader.
func (c *cluster) leaderExcept(old string) string {
	for {
		c.mu.Lock()
		for id, s := range c.srvs {
			if id == old {
				continue
			}
			if _, ok := s.Node.State(); ok {
				c.mu.Unlock()
				return id
			}
		}
		c.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
}

type handoffRound struct {
	GapMs    float64 `json:"gap_ms"`    // longest gap between write completions
	LeaderMs float64 `json:"leader_ms"` // action to a new leader elected
}

// handoff measures client-visible unavailability when leadership moves:
//
//	kill     the leader is stopped abruptly (no handoff), as in -failover
//	transfer the leader hands over with TransferLeadership (graceful stop)
//	remove   the leader removes itself from the configuration
//
// One client writes back to back the whole time. The unavailability of a
// round is the longest gap between two consecutive successful writes,
// counting from the last write before the action. In normal operation that
// gap is one write latency, which is reported as the baseline.
func handoff(mode string, rounds, nodes int) (out []handoffRound, baseline []float64) {
	c := newCluster(nodes, false)
	defer c.close()
	admin, err := client.New(c.peers)
	if err != nil {
		panic(err)
	}
	defer admin.Close()
	for r := 0; r < rounds; r++ {
		l := c.leader()
		c.waitCaughtUp(l)
		cl, err := client.New(c.peers)
		if err != nil {
			panic(err)
		}
		cl.AttemptTimeout = 100 * time.Millisecond
		var mu sync.Mutex
		var done []time.Time
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := cl.Put(ctx, fmt.Sprintf("r%d-%d", r, i), "v")
				cancel()
				if err == nil {
					mu.Lock()
					done = append(done, time.Now())
					mu.Unlock()
				}
			}
		}()
		time.Sleep(200 * time.Millisecond)

		c.mu.Lock()
		ls := c.srvs[l]
		c.mu.Unlock()
		t0 := time.Now()
		switch mode {
		case "kill":
			c.mu.Lock()
			delete(c.srvs, l)
			c.mu.Unlock()
			ls.Stop()
		case "transfer":
			go ls.Node.TransferLeadership(context.Background(), "")
		case "remove":
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := ls.Node.RemoveServer(ctx, l); err != nil {
					fmt.Fprintln(os.Stderr, "remove:", err)
				}
			}()
		default:
			panic("unknown -handoff mode " + mode)
		}
		c.leaderExcept(l)
		elected := time.Now()
		// Wait for a write acknowledged after the new leader took over.
		for deadline := time.Now().Add(10 * time.Second); ; {
			mu.Lock()
			ok := len(done) > 0 && done[len(done)-1].After(elected)
			mu.Unlock()
			if ok {
				break
			}
			if time.Now().After(deadline) {
				panic("no write succeeded after the handoff")
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		close(stop)
		wg.Wait()
		cl.Close()

		var gap time.Duration
		for i := 1; i < len(done); i++ {
			d := done[i].Sub(done[i-1])
			if done[i].After(t0) {
				if d > gap {
					gap = d
				}
			} else {
				baseline = append(baseline, ms(d))
			}
		}
		out = append(out, handoffRound{GapMs: ms(gap), LeaderMs: ms(elected.Sub(t0))})

		switch mode {
		case "kill":
			c.start(l)
		case "remove":
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			if _, err := admin.AddServer(ctx, l, c.peers[l]); err != nil {
				panic(fmt.Sprintf("re-adding %s: %v", l, err))
			}
			cancel()
		}
		time.Sleep(500 * time.Millisecond)
	}
	return out, baseline
}

func quantile(xs []float64, q float64) float64 {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	if len(s) == 0 {
		return 0
	}
	return s[int(float64(len(s)-1)*q+0.5)]
}

func main() {
	nodes := flag.Int("nodes", 3, "cluster size")
	clients := flag.Int("clients", 32, "concurrent clients")
	dur := flag.Duration("duration", 10*time.Second, "load duration")
	reads := flag.Float64("reads", 0.5, "fraction of reads")
	size := flag.Int("value-size", 128, "value bytes")
	noSync := flag.Bool("nosync", false, "skip fsync (not durable)")
	fo := flag.Int("failover", 0, "measure leader failover this many times instead of load")
	asJSON := flag.Bool("json", false, "print JSON")
	ho := flag.String("handoff", "", "measure client-visible unavailability when leadership moves: kill, transfer or remove")
	rounds := flag.Int("rounds", 50, "rounds for -handoff")
	flag.Parse()

	if *ho != "" {
		rs, base := handoff(*ho, *rounds, *nodes)
		var gaps, leaders []float64
		for _, r := range rs {
			gaps = append(gaps, r.GapMs)
			leaders = append(leaders, r.LeaderMs)
		}
		out := map[string]any{"mode": *ho, "nodes": *nodes, "rounds": *rounds,
			"election_timeout_ms": 300, "heartbeat_ms": 50,
			"gap_ms": gaps, "leader_ms": leaders,
			"gap_median_ms": quantile(gaps, .5), "gap_p95_ms": quantile(gaps, .95), "gap_max_ms": quantile(gaps, 1),
			"leader_median_ms": quantile(leaders, .5), "leader_p95_ms": quantile(leaders, .95),
			"baseline_gap_median_ms": quantile(base, .5), "baseline_gap_p95_ms": quantile(base, .95)}
		b, _ := json.MarshalIndent(out, "", "  ")
		fmt.Println(string(b))
		return
	}

	if *fo > 0 {
		times := failover(*fo, *nodes)
		s := append([]float64(nil), times...)
		sort.Float64s(s)
		sum := 0.0
		for _, t := range s {
			sum += t
		}
		e := append([]float64(nil), electionMs...)
		sort.Float64s(e)
		esum := 0.0
		for _, t := range e {
			esum += t
		}
		out := map[string]any{"nodes": *nodes, "rounds": *fo, "failover_ms": times,
			"election_ms": electionMs, "election_median_ms": e[len(e)/2], "election_mean_ms": esum / float64(len(e)),
			"median_ms": s[len(s)/2], "mean_ms": sum / float64(len(s)), "max_ms": s[len(s)-1]}
		b, _ := json.MarshalIndent(out, "", "  ")
		fmt.Println(string(b))
		return
	}
	r := load(*nodes, *clients, *dur, *reads, *size, *noSync)
	if *asJSON {
		b, _ := json.Marshal(r)
		fmt.Println(string(b))
		return
	}
	fmt.Printf("nodes=%d clients=%d reads=%.0f%% fsync=%v\n", r.Nodes, r.Clients, 100*r.ReadFraction, r.Fsync)
	fmt.Printf("  throughput: %.0f ops/s (%.0f writes/s, %.0f reads/s), errors=%d\n", r.OpsPerSec, r.WritesPerSec, r.ReadsPerSec, r.Errors)
	fmt.Printf("  write p50 %.2fms p99 %.2fms | read p50 %.2fms p99 %.2fms\n", r.WriteP50ms, r.WriteP99ms, r.ReadP50ms, r.ReadP99ms)
	fmt.Printf("  mean %.2fms; Little's law: clients / mean = %.0f ops/s\n", r.MeanMs, float64(r.Clients)/(r.MeanMs/1000))
}
