package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

// deadTransport fails every RPC, so a node built on it stays isolated and a
// test can drive its state by hand.
type deadTransport struct{}

var errDead = errors.New("dead")

func (deadTransport) RequestVote(context.Context, string, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errDead
}
func (deadTransport) AppendEntries(context.Context, string, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errDead
}
func (deadTransport) InstallSnapshot(context.Context, string, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, errDead
}
func (deadTransport) TimeoutNow(context.Context, string, *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return nil, errDead
}

func isolatedNode(t *testing.T, storage Storage) *Node {
	t.Helper()
	n, err := NewNode(Config{ID: "n1", Peers: []string{"n1", "n2", "n3"}, ElectionTimeout: time.Hour,
		Storage: storage, Transport: deadTransport{}, ApplyCh: make(chan ApplyMsg, 64)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n
}

// TestConfigChangeRules checks the two leader-side safety rules directly: no
// change before the leader has committed an entry in its term, and at most
// one uncommitted configuration entry.
func TestConfigChangeRules(t *testing.T) {
	n := isolatedNode(t, NewMemoryStorage())
	n.mu.Lock()
	defer n.mu.Unlock()
	n.term = 1
	n.becomeLeader() // appends a no-op that cannot commit (peers are dead)
	add := Membership{Voters: []string{"n1", "n2", "n3"}, Learners: []string{"n4"}}
	if _, _, err := n.proposeConf(add.Clone()); err != ErrNoTermCommit {
		t.Fatalf("change before a current-term commit: err=%v, want ErrNoTermCommit", err)
	}
	// Pretend the no-op committed.
	n.commitIndex = n.lastIndex()
	idx, _, err := n.proposeConf(add.Clone())
	if err != nil {
		t.Fatalf("first change: %v", err)
	}
	if !n.conf.IsLearner("n4") || n.confIndex != idx {
		t.Fatalf("leader did not switch to the new config on append: %+v @%d", n.conf, n.confIndex)
	}
	if _, _, err := n.proposeConf(Membership{Voters: []string{"n1", "n2"}}); err != ErrConfigPending {
		t.Fatalf("second change while first pending: err=%v, want ErrConfigPending", err)
	}
	n.commitIndex = idx
	if _, _, err := n.proposeConf(Membership{Voters: []string{"n1", "n2", "n3"}}); err != nil {
		t.Fatalf("change after the first committed: %v", err)
	}
}

// TestConfigRevertsOnTruncation: a follower uses a config entry as soon as
// it is appended, and goes back to the previous config if a new leader
// overwrites that entry.
func TestConfigRevertsOnTruncation(t *testing.T) {
	n := isolatedNode(t, NewMemoryStorage())
	grow := Membership{Voters: []string{"n1", "n2", "n3", "n4"}}
	r := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "n2", Entries: []Entry{
		{Index: 1, Term: 1, Type: EntryNoop},
		{Index: 2, Term: 1, Type: EntryConfig, Data: encodeMembership(grow)},
	}})
	if !r.Success {
		t.Fatal("append rejected")
	}
	if m, idx, committed := n.Membership(); !m.IsVoter("n4") || idx != 2 || committed {
		t.Fatalf("uncommitted config not in effect: %+v idx=%d committed=%v", m, idx, committed)
	}
	if n.quorum() != 3 {
		t.Fatalf("quorum with 4 voters = %d, want 3", n.quorum())
	}
	// A leader of term 2 that never had entry 2 overwrites it.
	r = n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "n3", PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{
		{Index: 2, Term: 2, Type: EntryNoop},
	}})
	if !r.Success {
		t.Fatal("append rejected")
	}
	if m, idx, _ := n.Membership(); m.IsMember("n4") || len(m.Voters) != 3 || idx != 0 {
		t.Fatalf("config did not revert after truncation: %+v idx=%d", m, idx)
	}
}

// TestSnapshotRecordsConfig: a snapshot carries the config as of its index
// (not the latest one), and a restarted node reads it back.
func TestSnapshotRecordsConfig(t *testing.T) {
	st := NewMemoryStorage()
	n := isolatedNode(t, st)
	c4 := Membership{Voters: []string{"n1", "n2", "n3", "n4"}}
	c5 := Membership{Voters: []string{"n1", "n2", "n3", "n4", "n5"}}
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "n2", LeaderCommit: 3, Entries: []Entry{
		{Index: 1, Term: 1, Type: EntryNoop},
		{Index: 2, Term: 1, Type: EntryConfig, Data: encodeMembership(c4)},
		{Index: 3, Term: 1, Type: EntryCommand, Data: []byte("x")},
		{Index: 4, Term: 1, Type: EntryConfig, Data: encodeMembership(c5)},
	}})
	deadline := time.Now().Add(2 * time.Second)
	for {
		n.mu.Lock()
		applied := n.lastApplied
		n.mu.Unlock()
		if applied >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("entries not applied")
		}
		time.Sleep(5 * time.Millisecond)
	}
	n.Snapshot(3, []byte("state@3"))
	_, snap, rest, _ := st.Load()
	if snap.LastIndex != 3 || !sameMembers(snap.Config, c4) {
		t.Fatalf("snapshot config = %+v @%d, want %v", snap.Config, snap.LastIndex, c4.Voters)
	}
	if len(rest) != 1 || rest[0].Type != EntryConfig {
		t.Fatalf("log after snapshot = %+v", rest)
	}
	n.Stop()

	// Restart: the latest config (entry 4, uncommitted) is still in effect.
	n2 := isolatedNode(t, st)
	if m, idx, _ := n2.Membership(); !sameMembers(m, c5) || idx != 4 {
		t.Fatalf("after restart config = %+v @%d, want %v @4", m, idx, c5.Voters)
	}
	// If entry 4 is truncated the node falls back to the snapshot's config.
	n2.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "n3", PrevLogIndex: 3, PrevLogTerm: 1, Entries: []Entry{
		{Index: 4, Term: 2, Type: EntryNoop},
	}})
	if m, idx, _ := n2.Membership(); !sameMembers(m, c4) || idx != 3 {
		t.Fatalf("after truncation config = %+v @%d, want snapshot's %v", m, idx, c4.Voters)
	}
}

func TestFileStorageSnapshotConfig(t *testing.T) {
	dir := t.TempDir()
	fs, _, _, _ := reopen(t, dir)
	cfg := Membership{Voters: []string{"a", "b", "c"}, Learners: []string{"d"}, Addrs: map[string]string{"d": "127.0.0.1:9"}}
	fs.Append(entries(1, 10, 1))
	fs.SaveSnapshot(Snapshot{LastIndex: 10, LastTerm: 1, Config: cfg, Data: []byte("s")}, nil)
	fs.Close()
	fs, _, snap, _ := reopen(t, dir)
	defer fs.Close()
	if !sameMembers(snap.Config, cfg) || snap.Config.Addrs["d"] != "127.0.0.1:9" {
		t.Fatalf("snapshot config after reopen = %+v", snap.Config)
	}
}

// TestJoiningNodeDoesNotCampaign: a node started with Join has no config,
// so it never starts an election on its own.
func TestJoiningNodeDoesNotCampaign(t *testing.T) {
	n, err := NewNode(Config{ID: "n9", Join: true, ElectionTimeout: 20 * time.Millisecond,
		Storage: NewMemoryStorage(), Transport: deadTransport{}, ApplyCh: make(chan ApplyMsg, 8)})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	time.Sleep(300 * time.Millisecond)
	if e, _, _, _, _ := n.Counters(); e != 0 {
		t.Fatalf("joining node started %d elections", e)
	}
	if term, _ := n.State(); term != 0 {
		t.Fatalf("joining node bumped its term to %d", term)
	}
}
