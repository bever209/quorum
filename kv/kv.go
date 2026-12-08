// Package kv is a linearizable key-value store replicated with Raft.
//
// Writes go through the Raft log. Each carries (client id, sequence number)
// and the store remembers the last result per client, so a client that
// retries after a timeout or leader change never applies a write twice.
// Reads use ReadIndex: no log entry, just a leadership check with a majority.
package kv

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/bever209/quorum/raft"
)

type OpType string

const (
	OpPut    OpType = "put"
	OpDelete OpType = "del"
	OpCAS    OpType = "cas"
)

// Command is the payload stored in Raft log entries.
type Command struct {
	Op            OpType `json:"op"`
	Key           string `json:"k"`
	Value         string `json:"v,omitempty"`
	Expected      string `json:"e,omitempty"`
	ExpectMissing bool   `json:"m,omitempty"`
	ClientID      string `json:"c"`
	Seq           uint64 `json:"s"`
}

// Result is the outcome of a write.
type Result struct {
	OK            bool   `json:"ok"`
	Previous      string `json:"p,omitempty"`
	PreviousFound bool   `json:"pf,omitempty"`
	Index         uint64 `json:"i"`
}

type session struct {
	Seq    uint64 `json:"s"`
	Result Result `json:"r"`
}

type state struct {
	Data     map[string]string   `json:"data"`
	Sessions map[string]*session `json:"sessions"`
}

var ErrNotLeader = errors.New("kv: not the leader")

// NotLeaderError carries a hint about who the leader is.
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string { return "kv: not the leader (leader: " + e.Leader + ")" }
func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

type waiter struct {
	term uint64
	ch   chan Result
}

// Store is the state machine plus the glue to its Raft node.
type Store struct {
	node *raft.Node

	mu        sync.Mutex
	st        state
	applied   uint64
	appliedCh chan struct{} // closed and replaced whenever applied advances
	waiters   map[uint64]*waiter

	snapshotEvery uint64
	lastSnapshot  uint64

	stopCh chan struct{}
	done   chan struct{}

	// OnApply, if set, is called after each command (metrics hook).
	OnApply func(index uint64, cmd Command)
}

// New creates a Store and consumes applyCh. snapshotEvery (entries) controls
// log compaction; 0 disables it.
func New(node *raft.Node, applyCh <-chan raft.ApplyMsg, snapshotEvery uint64) *Store {
	s := &Store{
		node:          node,
		st:            state{Data: map[string]string{}, Sessions: map[string]*session{}},
		appliedCh:     make(chan struct{}),
		waiters:       map[uint64]*waiter{},
		snapshotEvery: snapshotEvery,
		stopCh:        make(chan struct{}),
		done:          make(chan struct{}),
	}
	go s.run(applyCh)
	return s
}

func (s *Store) Stop() {
	close(s.stopCh)
	<-s.done
}

func (s *Store) run(applyCh <-chan raft.ApplyMsg) {
	defer close(s.done)
	for {
		select {
		case <-s.stopCh:
			return
		case m := <-applyCh:
			s.apply(m)
		}
	}
}

func (s *Store) apply(m raft.ApplyMsg) {
	s.mu.Lock()
	if m.SnapshotValid {
		if m.Snapshot.LastIndex > s.applied {
			var st state
			if err := json.Unmarshal(m.Snapshot.Data, &st); err == nil {
				if st.Data == nil {
					st.Data = map[string]string{}
				}
				if st.Sessions == nil {
					st.Sessions = map[string]*session{}
				}
				s.st = st
				s.applied = m.Snapshot.LastIndex
				s.lastSnapshot = m.Snapshot.LastIndex
				s.advance()
			}
		}
		s.mu.Unlock()
		return
	}
	if m.Index <= s.applied {
		s.mu.Unlock()
		return
	}
	var res Result
	var cmd Command
	if m.Type == raft.EntryCommand {
		if err := json.Unmarshal(m.Command, &cmd); err == nil {
			res = s.execute(cmd, m.Index)
		}
	}
	s.applied = m.Index
	if w, ok := s.waiters[m.Index]; ok {
		delete(s.waiters, m.Index)
		if w.term == m.Term {
			w.ch <- res
		}
		close(w.ch) // a different term means our entry was overwritten
	}
	s.advance()
	var snap []byte
	if s.snapshotEvery > 0 && s.applied-s.lastSnapshot >= s.snapshotEvery {
		snap, _ = json.Marshal(s.st)
		s.lastSnapshot = s.applied
	}
	idx := s.applied
	hook := s.OnApply
	s.mu.Unlock()
	if snap != nil {
		s.node.Snapshot(idx, snap)
	}
	if hook != nil && m.Type == raft.EntryCommand {
		hook(m.Index, cmd)
	}
}

func (s *Store) advance() {
	close(s.appliedCh)
	s.appliedCh = make(chan struct{})
}

// execute applies cmd exactly once per (client, seq).
func (s *Store) execute(cmd Command, index uint64) Result {
	if sess, ok := s.st.Sessions[cmd.ClientID]; ok && cmd.ClientID != "" && cmd.Seq <= sess.Seq {
		return sess.Result // duplicate of an already-applied request
	}
	prev, found := s.st.Data[cmd.Key]
	res := Result{OK: true, Previous: prev, PreviousFound: found, Index: index}
	switch cmd.Op {
	case OpPut:
		s.st.Data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.st.Data, cmd.Key)
	case OpCAS:
		match := (cmd.ExpectMissing && !found) || (!cmd.ExpectMissing && found && prev == cmd.Expected)
		if match {
			s.st.Data[cmd.Key] = cmd.Value
		} else {
			res.OK = false
		}
	}
	if cmd.ClientID != "" {
		s.st.Sessions[cmd.ClientID] = &session{Seq: cmd.Seq, Result: res}
	}
	return res
}

// notLeader builds the redirect. During a leadership transfer the leader
// still names itself as leader, so point clients at the transfer target,
// which is about to take over.
func (s *Store) notLeader() error {
	if t := s.node.TransferTarget(); t != "" {
		return &NotLeaderError{Leader: t}
	}
	return &NotLeaderError{Leader: s.node.Leader()}
}

// Write proposes cmd and waits until it is applied.
func (s *Store) Write(ctx context.Context, cmd Command) (Result, error) {
	data, _ := json.Marshal(cmd)
	// Register the waiter before proposing so a fast apply can't be missed.
	s.mu.Lock()
	idx, term, err := s.node.Propose(data)
	if err != nil {
		s.mu.Unlock()
		if errors.Is(err, raft.ErrNotLeader) {
			return Result{}, s.notLeader()
		}
		return Result{}, err
	}
	w := &waiter{term: term, ch: make(chan Result, 1)}
	s.waiters[idx] = w
	s.mu.Unlock()

	select {
	case res, ok := <-w.ch:
		if !ok {
			return Result{}, s.notLeader()
		}
		return res, nil
	case <-ctx.Done():
		s.mu.Lock()
		if s.waiters[idx] == w {
			delete(s.waiters, idx)
		}
		s.mu.Unlock()
		return Result{}, ctx.Err()
	}
}

// Get performs a linearizable read.
func (s *Store) Get(ctx context.Context, key string) (string, bool, error) {
	idx, err := s.node.ReadIndex(ctx)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return "", false, s.notLeader()
		}
		return "", false, err
	}
	if err := s.WaitApplied(ctx, idx); err != nil {
		return "", false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.st.Data[key]
	return v, ok, nil
}

// WaitApplied blocks until the state machine has applied idx.
func (s *Store) WaitApplied(ctx context.Context, idx uint64) error {
	for {
		s.mu.Lock()
		if s.applied >= idx {
			s.mu.Unlock()
			return nil
		}
		ch := s.appliedCh
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// StaleGet reads local state without coordination (may be stale).
func (s *Store) StaleGet(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.st.Data[key]
	return v, ok
}

func (s *Store) Applied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.st.Data)
}

func (s *Store) Node() *raft.Node { return s.node }
