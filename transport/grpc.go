// Package transport carries Raft RPCs over gRPC.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/bever209/quorum/api"
	"github.com/bever209/quorum/raft"
)

// GRPC is a raft.Transport that dials peers by address. Addresses of servers
// added at runtime arrive through SetPeerAddrs (raft.PeerAddrSetter).
type GRPC struct {
	mu    sync.Mutex
	addrs map[string]string // node id -> host:port
	conns map[string]*peerConn
}

type peerConn struct {
	addr string
	conn *grpc.ClientConn
	rc   api.RaftClient
}

var errNoAddr = errors.New("transport: no address for peer")

// connectParams caps gRPC's reconnect backoff. The default (1 s base, x1.6,
// up to 120 s) means that after a peer has been down for a while, the leader
// may not try to reach it again for up to two minutes after it restarts. The
// failover benchmark showed the short version of this: a node restarted
// about 0.5 s after it was killed was still not receiving heartbeats a
// second later, so it could not win the next election. Raft retries every
// heartbeat anyway, so a short, capped backoff costs almost nothing.
var connectParams = grpc.ConnectParams{
	Backoff: backoff.Config{
		BaseDelay:  50 * time.Millisecond,
		Multiplier: 1.6,
		Jitter:     0.2,
		MaxDelay:   time.Second,
	},
	MinConnectTimeout: 2 * time.Second,
}

func NewGRPC(addrs map[string]string) *GRPC {
	cp := map[string]string{}
	for k, v := range addrs {
		cp[k] = v
	}
	return &GRPC{addrs: cp, conns: map[string]*peerConn{}}
}

// SetPeerAddrs records addresses from a cluster configuration. A peer whose
// address changed is redialed on next use. Unknown ids are added; ids not in
// the map are kept, since a removed server may still need to be reached
// while the removal is uncommitted.
func (g *GRPC) SetPeerAddrs(addrs map[string]string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, a := range addrs {
		if a == "" || g.addrs[id] == a {
			continue
		}
		g.addrs[id] = a
		if pc, ok := g.conns[id]; ok {
			pc.conn.Close()
			delete(g.conns, id)
		}
	}
}

// Addr returns the address currently used for id.
func (g *GRPC) Addr(id string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.addrs[id]
}

// Close closes every peer connection.
func (g *GRPC) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, pc := range g.conns {
		pc.conn.Close()
		delete(g.conns, id)
	}
}

func (g *GRPC) client(id string) (api.RaftClient, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.conns[id]; ok {
		return c.rc, nil
	}
	addr := g.addrs[id]
	if addr == "" {
		return nil, errNoAddr
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(connectParams),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20), grpc.MaxCallSendMsgSize(256<<20)))
	if err != nil {
		return nil, err
	}
	c := api.NewRaftClient(conn)
	g.conns[id] = &peerConn{addr: addr, conn: conn, rc: c}
	return c, nil
}

func (g *GRPC) RequestVote(ctx context.Context, to string, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	c, err := g.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.RequestVote(ctx, &api.RequestVoteRequest{Term: a.Term, CandidateId: a.CandidateID, LastLogIndex: a.LastLogIndex, LastLogTerm: a.LastLogTerm, PreVote: a.PreVote, Transfer: a.Transfer})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: r.Term, VoteGranted: r.VoteGranted}, nil
}

func (g *GRPC) AppendEntries(ctx context.Context, to string, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	c, err := g.client(to)
	if err != nil {
		return nil, err
	}
	req := &api.AppendEntriesRequest{Term: a.Term, LeaderId: a.LeaderID, PrevLogIndex: a.PrevLogIndex, PrevLogTerm: a.PrevLogTerm, LeaderCommit: a.LeaderCommit, ReadCtx: a.ReadCtx}
	req.Entries = make([]*api.Entry, len(a.Entries))
	for i, e := range a.Entries {
		req.Entries[i] = &api.Entry{Index: e.Index, Term: e.Term, Type: uint32(e.Type), Data: e.Data}
	}
	r, err := c.AppendEntries(ctx, req)
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{Term: r.Term, Success: r.Success, ConflictTerm: r.ConflictTerm, ConflictIndex: r.ConflictIndex, LastIndex: r.LastIndex, ReadCtx: r.ReadCtx}, nil
}

func (g *GRPC) InstallSnapshot(ctx context.Context, to string, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	c, err := g.client(to)
	if err != nil {
		return nil, err
	}
	req := &api.InstallSnapshotRequest{Term: a.Term, LeaderId: a.LeaderID, LastIndex: a.Snapshot.LastIndex, LastTerm: a.Snapshot.LastTerm, Data: a.Snapshot.Data}
	if !a.Snapshot.Config.Empty() {
		req.Config, _ = json.Marshal(a.Snapshot.Config)
	}
	r, err := c.InstallSnapshot(ctx, req)
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: r.Term}, nil
}

func (g *GRPC) TimeoutNow(ctx context.Context, to string, a *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	c, err := g.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.TimeoutNow(ctx, &api.TimeoutNowRequest{Term: a.Term, LeaderId: a.LeaderID})
	if err != nil {
		return nil, err
	}
	return &raft.TimeoutNowReply{Term: r.Term}, nil
}

// RaftServer exposes a node's RPC handlers over gRPC.
type RaftServer struct {
	api.UnimplementedRaftServer
	Node *raft.Node
}

func (s *RaftServer) RequestVote(_ context.Context, r *api.RequestVoteRequest) (*api.RequestVoteResponse, error) {
	rep := s.Node.HandleRequestVote(&raft.RequestVoteArgs{Term: r.Term, CandidateID: r.CandidateId, LastLogIndex: r.LastLogIndex, LastLogTerm: r.LastLogTerm, PreVote: r.PreVote, Transfer: r.Transfer})
	return &api.RequestVoteResponse{Term: rep.Term, VoteGranted: rep.VoteGranted}, nil
}

func (s *RaftServer) AppendEntries(_ context.Context, r *api.AppendEntriesRequest) (*api.AppendEntriesResponse, error) {
	args := &raft.AppendEntriesArgs{Term: r.Term, LeaderID: r.LeaderId, PrevLogIndex: r.PrevLogIndex, PrevLogTerm: r.PrevLogTerm, LeaderCommit: r.LeaderCommit, ReadCtx: r.ReadCtx}
	args.Entries = make([]raft.Entry, len(r.Entries))
	for i, e := range r.Entries {
		args.Entries[i] = raft.Entry{Index: e.Index, Term: e.Term, Type: raft.EntryType(e.Type), Data: e.Data}
	}
	rep := s.Node.HandleAppendEntries(args)
	return &api.AppendEntriesResponse{Term: rep.Term, Success: rep.Success, ConflictTerm: rep.ConflictTerm, ConflictIndex: rep.ConflictIndex, LastIndex: rep.LastIndex, ReadCtx: rep.ReadCtx}, nil
}

func (s *RaftServer) InstallSnapshot(_ context.Context, r *api.InstallSnapshotRequest) (*api.InstallSnapshotResponse, error) {
	snap := raft.Snapshot{LastIndex: r.LastIndex, LastTerm: r.LastTerm, Data: r.Data}
	if len(r.Config) > 0 {
		if err := json.Unmarshal(r.Config, &snap.Config); err != nil {
			return nil, err
		}
	}
	rep := s.Node.HandleInstallSnapshot(&raft.InstallSnapshotArgs{Term: r.Term, LeaderID: r.LeaderId, Snapshot: snap})
	return &api.InstallSnapshotResponse{Term: rep.Term}, nil
}

func (s *RaftServer) TimeoutNow(_ context.Context, r *api.TimeoutNowRequest) (*api.TimeoutNowResponse, error) {
	rep := s.Node.HandleTimeoutNow(&raft.TimeoutNowArgs{Term: r.Term, LeaderID: r.LeaderId})
	return &api.TimeoutNowResponse{Term: rep.Term}, nil
}
