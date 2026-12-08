// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout, 2014):
// leader election with pre-vote, log replication with fast conflict backtracking,
// durable state, log compaction with snapshots, and linearizable reads via ReadIndex.
package raft

import (
	"errors"
	"time"
)

// Role is the current role of a node.
type Role int

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// EntryType distinguishes client commands from internal entries.
type EntryType uint8

const (
	EntryCommand EntryType = iota
	// EntryNoop is appended by every new leader so it can commit entries from
	// earlier terms (Raft §5.4.2) and serve ReadIndex requests.
	EntryNoop
)

// Entry is one record in the replicated log.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// HardState is the state that must be persisted before responding to RPCs.
type HardState struct {
	Term     uint64
	VotedFor string
}

// Snapshot is a compacted prefix of the log plus the state machine image.
type Snapshot struct {
	LastIndex uint64
	LastTerm  uint64
	Data      []byte
}

// ApplyMsg is delivered to the state machine in log order.
type ApplyMsg struct {
	// Exactly one of Command or Snapshot is set.
	CommandValid bool
	Index        uint64
	Term         uint64
	Type         EntryType
	Command      []byte

	SnapshotValid bool
	Snapshot      Snapshot
}

// RequestVoteArgs is used for both pre-votes and real votes.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
	// ReadCtx lets a leader confirm it is still leader for a ReadIndex round.
	ReadCtx uint64
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
	// Fast backtracking (Raft thesis §5.3 optimization): on rejection the
	// follower reports the conflicting term and the first index it holds for
	// that term, or its log length if the entry is missing entirely.
	ConflictTerm  uint64
	ConflictIndex uint64
	LastIndex     uint64
	ReadCtx       uint64
}

type InstallSnapshotArgs struct {
	Term     uint64
	LeaderID string
	Snapshot Snapshot
}

type InstallSnapshotReply struct {
	Term uint64
}

// Status is a point-in-time view of a node, used by /status and metrics.
type Status struct {
	ID            string            `json:"id"`
	Role          string            `json:"role"`
	Term          uint64            `json:"term"`
	Leader        string            `json:"leader"`
	VotedFor      string            `json:"voted_for"`
	CommitIndex   uint64            `json:"commit_index"`
	AppliedIndex  uint64            `json:"applied_index"`
	LastLogIndex  uint64            `json:"last_log_index"`
	SnapshotIndex uint64            `json:"snapshot_index"`
	Peers         []string          `json:"peers"`
	MatchIndex    map[string]uint64 `json:"match_index,omitempty"`
	Elections     uint64            `json:"elections_started"`
	LeaderChanges uint64            `json:"leader_changes"`
}

var (
	ErrNotLeader = errors.New("raft: not the leader")
	ErrStopped   = errors.New("raft: node stopped")
	ErrTimeout   = errors.New("raft: timed out")
)

// Config configures a Node.
type Config struct {
	ID    string
	Peers []string // all cluster members, including ID

	ElectionTimeout   time.Duration // base; actual timeout is random in [base, 2*base)
	HeartbeatInterval time.Duration
	MaxEntriesPerMsg  int

	Storage   Storage
	Transport Transport

	// ApplyCh receives committed entries and installed snapshots in order.
	ApplyCh chan<- ApplyMsg

	// Logf is optional debug logging.
	Logf func(format string, args ...any)
}

func (c *Config) setDefaults() {
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = 300 * time.Millisecond
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.MaxEntriesPerMsg == 0 {
		c.MaxEntriesPerMsg = 512
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}
