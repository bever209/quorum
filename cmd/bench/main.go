// bench measures a real Quorum cluster: N servers over loopback gRPC with
// fsync'd on-disk logs, C concurrent clients.
//
//	go run ./cmd/bench -nodes 3 -clients 64 -duration 10s -reads 0.5
//	go run ./cmd/bench -failover 10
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

// leaderAmong polls until a live node is leader (srvs is only mutated by the
// failover loop between rounds).
func (c *cluster) leaderAmong() {
	for {
		for _, s := range c.snapshotSrvs() {
			if _, ok := s.Node.State(); ok {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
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
	Errors       int64   `json:"errors"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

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
		ReadP50ms: ms(pct(st.reads, .5)), ReadP99ms: ms(pct(st.reads, .99)), Errors: errs.Load()}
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
		cl.Put(ctx, "warm", "x")
		l := c.leader()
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

func main() {
	nodes := flag.Int("nodes", 3, "cluster size")
	clients := flag.Int("clients", 32, "concurrent clients")
	dur := flag.Duration("duration", 10*time.Second, "load duration")
	reads := flag.Float64("reads", 0.5, "fraction of reads")
	size := flag.Int("value-size", 128, "value bytes")
	noSync := flag.Bool("nosync", false, "skip fsync (not durable)")
	fo := flag.Int("failover", 0, "measure leader failover this many times instead of load")
	asJSON := flag.Bool("json", false, "print JSON")
	flag.Parse()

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
		out := map[string]any{"nodes": *nodes, "rounds": *fo, "failover_ms": times,
			"election_ms": electionMs, "election_median_ms": e[len(e)/2],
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
}
