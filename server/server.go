// Package server runs one Quorum node: Raft + KV store behind gRPC, plus an
// HTTP endpoint with /status, /metrics (Prometheus) and a small JSON KV API
// used by the dashboard.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"

	"github.com/bever209/quorum/api"
	"github.com/bever209/quorum/kv"
	"github.com/bever209/quorum/raft"
	"github.com/bever209/quorum/transport"
)

type Config struct {
	ID       string
	Peers    map[string]string // id -> raft/kv gRPC address (includes self)
	HTTPAddr string            // status/metrics/REST; "" disables
	// Listen is the gRPC bind address if it differs from the advertised
	// address in Peers (for example inside a container).
	Listen  string
	DataDir string // "" = in-memory storage
	// Join starts this node outside the configuration: it waits for the
	// leader to add it (quorumctl add) instead of bootstrapping a cluster.
	// Peers must still contain this node's own address.
	Join bool

	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	SnapshotEvery     uint64
	NoSync            bool // benchmarks only
	Logf              func(string, ...any)
}

type Server struct {
	cfg     Config
	Node    *raft.Node
	Store   *kv.Store
	grpc    *grpc.Server
	http    *http.Server
	storage raft.Storage
	trans   *transport.GRPC
	reg     *prometheus.Registry
	lis     net.Listener

	writeLatency *prometheus.HistogramVec
	readLatency  prometheus.Histogram
	stopOnce     sync.Once
}

func Start(cfg Config) (*Server, error) {
	var storage raft.Storage
	if cfg.DataDir == "" {
		storage = raft.NewMemoryStorage()
	} else {
		fs, err := raft.NewFileStorage(cfg.DataDir)
		if err != nil {
			return nil, err
		}
		fs.NoSync = cfg.NoSync
		storage = fs
	}
	ids := make([]string, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	bind := cfg.Peers[cfg.ID]
	if cfg.Listen != "" {
		bind = cfg.Listen
	}
	lis, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	applyCh := make(chan raft.ApplyMsg, 1024)
	trans := transport.NewGRPC(cfg.Peers)
	node, err := raft.NewNode(raft.Config{
		ID: cfg.ID, Peers: ids, PeerAddrs: cfg.Peers, Join: cfg.Join,
		ElectionTimeout: cfg.ElectionTimeout, HeartbeatInterval: cfg.HeartbeatInterval,
		Storage: storage, Transport: trans, ApplyCh: applyCh, Logf: cfg.Logf,
	})
	if err != nil {
		lis.Close()
		return nil, err
	}
	s := &Server{cfg: cfg, Node: node, storage: storage, lis: lis, trans: trans}
	s.Store = kv.New(node, applyCh, cfg.SnapshotEvery)
	s.setupMetrics()

	s.grpc = grpc.NewServer(grpc.MaxRecvMsgSize(256<<20), grpc.MaxSendMsgSize(256<<20))
	api.RegisterRaftServer(s.grpc, &transport.RaftServer{Node: node})
	api.RegisterKVServer(s.grpc, &kvService{s: s})
	api.RegisterAdminServer(s.grpc, &adminService{s: s})
	go s.grpc.Serve(lis)

	if cfg.HTTPAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{}))
		mux.HandleFunc("/status", s.handleStatus)
		mux.HandleFunc("/kv/", s.handleKV)
		s.http = &http.Server{Addr: cfg.HTTPAddr, Handler: cors(mux)}
		hl, err := net.Listen("tcp", cfg.HTTPAddr)
		if err != nil {
			s.Stop()
			return nil, err
		}
		go s.http.Serve(hl)
	}
	return s, nil
}

// StopOption changes how Stop shuts the server down.
type StopOption func(*stopOpts)

type stopOpts struct {
	graceful bool
	timeout  time.Duration
}

// Graceful makes Stop hand leadership to another voter first, if this node
// is the leader, so the cluster does not wait out an election timeout. It
// waits up to timeout for the transfer and for the new leader to make
// contact; after that it stops anyway.
func Graceful(timeout time.Duration) StopOption {
	return func(o *stopOpts) { o.graceful, o.timeout = true, timeout }
}

// Stop shuts the server down. With Graceful, a leader transfers leadership
// before stopping.
func (s *Server) Stop(opts ...StopOption) {
	var o stopOpts
	for _, f := range opts {
		f(&o)
	}
	if o.graceful {
		s.handOff(o.timeout)
	}
	s.stopOnce.Do(func() {
		if s.http != nil {
			s.http.Close()
		}
		s.grpc.Stop()
		s.Node.Stop()
		s.Store.Stop()
		s.storage.Close()
		s.trans.Close()
	})
}

// handOff transfers leadership away from this node if it leads, then keeps
// serving Raft RPCs until it hears from the new leader, so the votes and
// replies the new leader needs are not cut off by the shutdown.
func (s *Server) handOff(timeout time.Duration) {
	if _, leader := s.Node.State(); !leader {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	target, err := s.Node.TransferLeadership(ctx, "")
	if s.cfg.Logf != nil {
		s.cfg.Logf("%s: leadership transfer to %s before shutdown: err=%v", s.cfg.ID, target, err)
	}
	if err != nil {
		return
	}
	for ctx.Err() == nil {
		if l := s.Node.Leader(); l != "" && l != s.cfg.ID {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func (s *Server) setupMetrics() {
	s.reg = prometheus.NewRegistry()
	labels := prometheus.Labels{"node": s.cfg.ID}
	gauge := func(name, help string, f func() float64) {
		s.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help, ConstLabels: labels}, f))
	}
	counter := func(name, help string, f func() float64) {
		s.reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help, ConstLabels: labels}, f))
	}
	gauge("quorum_raft_term", "Current Raft term.", func() float64 { return float64(s.Node.Status().Term) })
	gauge("quorum_raft_is_leader", "1 if this node is the leader.", func() float64 {
		if _, l := s.Node.State(); l {
			return 1
		}
		return 0
	})
	gauge("quorum_raft_commit_index", "Highest committed log index.", func() float64 { return float64(s.Node.Status().CommitIndex) })
	gauge("quorum_raft_applied_index", "Highest applied log index.", func() float64 { return float64(s.Store.Applied()) })
	gauge("quorum_raft_log_entries", "Entries held after the last snapshot.", func() float64 { return float64(s.Node.LogSize()) })
	gauge("quorum_kv_keys", "Number of keys in the store.", func() float64 { return float64(s.Store.Len()) })
	counter("quorum_raft_elections_total", "Elections started by this node.", func() float64 { e, _, _, _, _ := s.Node.Counters(); return float64(e) })
	counter("quorum_raft_leader_changes_total", "Leader changes observed.", func() float64 { _, l, _, _, _ := s.Node.Counters(); return float64(l) })
	counter("quorum_raft_proposals_total", "Commands proposed while leader.", func() float64 { _, _, p, _, _ := s.Node.Counters(); return float64(p) })
	counter("quorum_raft_append_rpcs_total", "AppendEntries RPCs sent.", func() float64 { _, _, _, a, _ := s.Node.Counters(); return float64(a) })
	counter("quorum_raft_snapshots_sent_total", "InstallSnapshot RPCs sent.", func() float64 { _, _, _, _, x := s.Node.Counters(); return float64(x) })
	s.writeLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "quorum_kv_write_seconds", Help: "Write latency on the leader (propose to apply).",
		ConstLabels: labels, Buckets: prometheus.ExponentialBuckets(0.0002, 2, 14),
	}, []string{"op"})
	s.readLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "quorum_kv_read_seconds", Help: "Linearizable read latency (ReadIndex).",
		ConstLabels: labels, Buckets: prometheus.ExponentialBuckets(0.0002, 2, 14),
	})
	s.reg.MustRegister(s.writeLatency, s.readLatency, prometheus.NewGoCollector())
}

// ---------------------------------------------------------------------------
// gRPC KV service
// ---------------------------------------------------------------------------

type kvService struct {
	api.UnimplementedKVServer
	s *Server
}

func leaderHint(err error) (string, bool) {
	var nl *kv.NotLeaderError
	if errors.As(err, &nl) {
		return nl.Leader, true
	}
	return "", false
}

func (k *kvService) write(ctx context.Context, cmd kv.Command, op string) (*api.WriteResponse, error) {
	start := time.Now()
	res, err := k.s.Store.Write(ctx, cmd)
	if hint, ok := leaderHint(err); ok {
		return &api.WriteResponse{LeaderHint: hint, NotLeader: true}, nil
	}
	if err != nil {
		return nil, err
	}
	k.s.writeLatency.WithLabelValues(op).Observe(time.Since(start).Seconds())
	return &api.WriteResponse{Ok: res.OK, Previous: res.Previous, PreviousFound: res.PreviousFound, Index: res.Index}, nil
}

func clientInfo(c *api.ClientInfo) (string, uint64) {
	if c == nil {
		return "", 0
	}
	return c.ClientId, c.Seq
}

func (k *kvService) Put(ctx context.Context, r *api.PutRequest) (*api.WriteResponse, error) {
	id, seq := clientInfo(r.Client)
	return k.write(ctx, kv.Command{Op: kv.OpPut, Key: r.Key, Value: r.Value, ClientID: id, Seq: seq}, "put")
}

func (k *kvService) Delete(ctx context.Context, r *api.DeleteRequest) (*api.WriteResponse, error) {
	id, seq := clientInfo(r.Client)
	return k.write(ctx, kv.Command{Op: kv.OpDelete, Key: r.Key, ClientID: id, Seq: seq}, "delete")
}

func (k *kvService) CompareAndSwap(ctx context.Context, r *api.CASRequest) (*api.WriteResponse, error) {
	id, seq := clientInfo(r.Client)
	return k.write(ctx, kv.Command{Op: kv.OpCAS, Key: r.Key, Expected: r.Expected, ExpectMissing: r.ExpectMissing, Value: r.Value, ClientID: id, Seq: seq}, "cas")
}

func (k *kvService) Get(ctx context.Context, r *api.GetRequest) (*api.GetResponse, error) {
	start := time.Now()
	v, found, err := k.s.Store.Get(ctx, r.Key)
	if hint, ok := leaderHint(err); ok {
		return &api.GetResponse{LeaderHint: hint, NotLeader: true}, nil
	}
	if err != nil {
		return nil, err
	}
	k.s.readLatency.Observe(time.Since(start).Seconds())
	return &api.GetResponse{Found: found, Value: v}, nil
}

func (k *kvService) Status(context.Context, *api.StatusRequest) (*api.StatusResponse, error) {
	b, _ := json.Marshal(k.s.Node.Status())
	return &api.StatusResponse{Json: string(b)}, nil
}

// ---------------------------------------------------------------------------
// gRPC Admin service (membership changes)
// ---------------------------------------------------------------------------

type adminService struct {
	api.UnimplementedAdminServer
	s *Server
}

func (a *adminService) notLeader() (*api.MembershipResponse, bool) {
	if _, ok := a.s.Node.State(); ok {
		return nil, false
	}
	return &api.MembershipResponse{NotLeader: true, LeaderHint: a.s.Node.Leader()}, true
}

func (a *adminService) reply(err error) (*api.MembershipResponse, error) {
	if errors.Is(err, raft.ErrNotLeader) {
		return &api.MembershipResponse{NotLeader: true, LeaderHint: a.s.Node.Leader()}, nil
	}
	m, idx, committed := a.s.Node.Membership()
	r := &api.MembershipResponse{LeaderId: a.s.Node.Leader(), ConfigIndex: idx, Committed: committed}
	addr := func(id string) string {
		if v := m.Addrs[id]; v != "" {
			return v
		}
		return a.s.trans.Addr(id)
	}
	for _, v := range m.Voters {
		r.Members = append(r.Members, &api.Member{Id: v, Addr: addr(v), Voter: true})
	}
	for _, l := range m.Learners {
		r.Members = append(r.Members, &api.Member{Id: l, Addr: addr(l)})
	}
	if err != nil {
		r.Error = err.Error()
	}
	return r, nil
}

func (a *adminService) AddServer(ctx context.Context, r *api.AddServerRequest) (*api.MembershipResponse, error) {
	if resp, ok := a.notLeader(); ok {
		return resp, nil
	}
	if r.Id == "" || r.Addr == "" {
		return a.reply(errors.New("add needs an id and an address"))
	}
	return a.reply(a.s.Node.AddServer(ctx, r.Id, r.Addr))
}

func (a *adminService) RemoveServer(ctx context.Context, r *api.RemoveServerRequest) (*api.MembershipResponse, error) {
	if resp, ok := a.notLeader(); ok {
		return resp, nil
	}
	return a.reply(a.s.Node.RemoveServer(ctx, r.Id))
}

func (a *adminService) TransferLeadership(ctx context.Context, r *api.TransferRequest) (*api.TransferResponse, error) {
	if _, ok := a.s.Node.State(); !ok {
		return &api.TransferResponse{NotLeader: true, LeaderHint: a.s.Node.Leader()}, nil
	}
	target, err := a.s.Node.TransferLeadership(ctx, r.Id)
	if errors.Is(err, raft.ErrNotLeader) && !errors.Is(err, raft.ErrTransferring) {
		return &api.TransferResponse{NotLeader: true, LeaderHint: a.s.Node.Leader()}, nil
	}
	resp := &api.TransferResponse{Target: target}
	if err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

func (a *adminService) Members(context.Context, *api.MembersRequest) (*api.MembershipResponse, error) {
	if resp, ok := a.notLeader(); ok {
		return resp, nil
	}
	return a.reply(nil)
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

func cors(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			return
		}
		h.ServeHTTP(w, r)
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	st := s.Node.Status()
	out := struct {
		raft.Status
		Keys int `json:"keys"`
	}{st, s.Store.Len()}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

// handleKV: GET/PUT/DELETE /kv/{key}. Writes use a per-request client id
// (no dedup needed for the dashboard's one-shot requests).
func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	w.Header().Set("Content-Type", "application/json")
	reply := func(status int, v any) {
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(v)
	}
	switch r.Method {
	case http.MethodGet:
		v, found, err := s.Store.Get(ctx, key)
		if hint, ok := leaderHint(err); ok {
			reply(http.StatusMisdirectedRequest, map[string]string{"error": "not leader", "leader": hint})
			return
		}
		if err != nil {
			reply(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		reply(http.StatusOK, map[string]any{"key": key, "value": v, "found": found})
	case http.MethodPut, http.MethodDelete:
		var body struct {
			Value string `json:"value"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		cmd := kv.Command{Op: kv.OpPut, Key: key, Value: body.Value}
		if r.Method == http.MethodDelete {
			cmd.Op = kv.OpDelete
		}
		res, err := s.Store.Write(ctx, cmd)
		if hint, ok := leaderHint(err); ok {
			reply(http.StatusMisdirectedRequest, map[string]string{"error": "not leader", "leader": hint})
			return
		}
		if err != nil {
			reply(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		reply(http.StatusOK, map[string]any{"key": key, "index": res.Index})
	default:
		http.Error(w, fmt.Sprintf("method %s not allowed", r.Method), http.StatusMethodNotAllowed)
	}
}
