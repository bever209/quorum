// Package transport carries Raft RPCs over gRPC.
package transport

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/bever209/quorum/api"
	"github.com/bever209/quorum/raft"
)

// GRPC is a raft.Transport that dials peers by address.
type GRPC struct {
	mu    sync.Mutex
	addrs map[string]string // node id -> host:port
	conns map[string]api.RaftClient
}

func NewGRPC(addrs map[string]string) *GRPC {
	return &GRPC{addrs: addrs, conns: map[string]api.RaftClient{}}
}

func (g *GRPC) client(id string) (api.RaftClient, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.conns[id]; ok {
		return c, nil
	}
	conn, err := grpc.NewClient(g.addrs[id],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20), grpc.MaxCallSendMsgSize(256<<20)))
	if err != nil {
		return nil, err
	}
	c := api.NewRaftClient(conn)
	g.conns[id] = c
	return c, nil
}

func (g *GRPC) RequestVote(ctx context.Context, to string, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	c, err := g.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.RequestVote(ctx, &api.RequestVoteRequest{Term: a.Term, CandidateId: a.CandidateID, LastLogIndex: a.LastLogIndex, LastLogTerm: a.LastLogTerm, PreVote: a.PreVote})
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
	r, err := c.InstallSnapshot(ctx, &api.InstallSnapshotRequest{Term: a.Term, LeaderId: a.LeaderID, LastIndex: a.Snapshot.LastIndex, LastTerm: a.Snapshot.LastTerm, Data: a.Snapshot.Data})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: r.Term}, nil
}

// RaftServer exposes a node's RPC handlers over gRPC.
type RaftServer struct {
	api.UnimplementedRaftServer
	Node *raft.Node
}

func (s *RaftServer) RequestVote(_ context.Context, r *api.RequestVoteRequest) (*api.RequestVoteResponse, error) {
	rep := s.Node.HandleRequestVote(&raft.RequestVoteArgs{Term: r.Term, CandidateID: r.CandidateId, LastLogIndex: r.LastLogIndex, LastLogTerm: r.LastLogTerm, PreVote: r.PreVote})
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
	rep := s.Node.HandleInstallSnapshot(&raft.InstallSnapshotArgs{Term: r.Term, LeaderID: r.LeaderId, Snapshot: raft.Snapshot{LastIndex: r.LastIndex, LastTerm: r.LastTerm, Data: r.Data}})
	return &api.InstallSnapshotResponse{Term: rep.Term}, nil
}
