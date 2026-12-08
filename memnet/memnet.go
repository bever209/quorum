// Package memnet is an in-process network for testing Raft under faults:
// partitions, message loss, random delay (which also reorders messages),
// and node crashes. It deep-copies every message so nodes never share memory.
package memnet

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/bever209/quorum/raft"
)

var ErrUnreachable = errors.New("memnet: unreachable")

// Handler is implemented by *raft.Node.
type Handler interface {
	HandleRequestVote(*raft.RequestVoteArgs) *raft.RequestVoteReply
	HandleAppendEntries(*raft.AppendEntriesArgs) *raft.AppendEntriesReply
	HandleInstallSnapshot(*raft.InstallSnapshotArgs) *raft.InstallSnapshotReply
	HandleTimeoutNow(*raft.TimeoutNowArgs) *raft.TimeoutNowReply
}

type Network struct {
	mu       sync.Mutex
	handlers map[string]Handler
	group    map[string]int // nodes talk only within the same group
	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration
	rng      *rand.Rand
	msgs     int64
	dropped  int64
}

func New() *Network {
	return &Network{handlers: map[string]Handler{}, group: map[string]int{}, rng: rand.New(rand.NewSource(1))}
}

// Register attaches (or, with nil, detaches = crashes) a node.
func (n *Network) Register(id string, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if h == nil {
		delete(n.handlers, id)
		return
	}
	n.handlers[id] = h
}

// Partition splits nodes into groups; nodes not listed are isolated alone.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[string]int{}
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i + 1
		}
	}
}

// Heal reconnects everyone.
func (n *Network) Heal() {
	n.mu.Lock()
	n.group = map[string]int{}
	n.mu.Unlock()
}

// SetUnreliable configures message loss and delay for every link.
func (n *Network) SetUnreliable(dropRate float64, minDelay, maxDelay time.Duration) {
	n.mu.Lock()
	n.dropRate, n.minDelay, n.maxDelay = dropRate, minDelay, maxDelay
	n.mu.Unlock()
}

func (n *Network) Stats() (msgs, dropped int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.msgs, n.dropped
}

func (n *Network) connected(a, b string) bool {
	ga, gb := n.group[a], n.group[b]
	if len(n.group) == 0 {
		return true
	}
	return ga != 0 && ga == gb
}

// route returns the destination handler, or nil if the message is lost.
func (n *Network) route(ctx context.Context, from, to string) (Handler, error) {
	n.mu.Lock()
	n.msgs++
	h := n.handlers[to]
	ok := h != nil && n.handlers[from] != nil && n.connected(from, to)
	drop := n.dropRate > 0 && n.rng.Float64() < n.dropRate
	var delay time.Duration
	if n.maxDelay > 0 {
		delay = n.minDelay + time.Duration(n.rng.Int63n(int64(n.maxDelay-n.minDelay)+1))
	}
	if drop {
		n.dropped++
	}
	n.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if !ok || drop {
		// A lost message looks like a timeout to the sender.
		if !ok {
			select {
			case <-time.After(5 * time.Millisecond):
			case <-ctx.Done():
			}
		}
		return nil, ErrUnreachable
	}
	return h, nil
}

// replyLost decides whether the reply leg is dropped (and the link still up).
func (n *Network) replyLost(from, to string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.handlers[from] == nil || !n.connected(from, to) {
		return true
	}
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		n.dropped++
		return true
	}
	return false
}

// Transport returns the raft.Transport used by node `from`.
func (n *Network) Transport(from string) raft.Transport { return &transport{net: n, from: from} }

type transport struct {
	net  *Network
	from string
}

func (t *transport) RequestVote(ctx context.Context, to string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	h, err := t.net.route(ctx, t.from, to)
	if err != nil {
		return nil, err
	}
	a := *args
	r := h.HandleRequestVote(&a)
	if t.net.replyLost(t.from, to) {
		return nil, ErrUnreachable
	}
	out := *r
	return &out, nil
}

func (t *transport) AppendEntries(ctx context.Context, to string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	h, err := t.net.route(ctx, t.from, to)
	if err != nil {
		return nil, err
	}
	a := *args
	a.Entries = make([]raft.Entry, len(args.Entries))
	for i, e := range args.Entries {
		a.Entries[i] = e
		a.Entries[i].Data = append([]byte(nil), e.Data...)
	}
	r := h.HandleAppendEntries(&a)
	if t.net.replyLost(t.from, to) {
		return nil, ErrUnreachable
	}
	out := *r
	return &out, nil
}

func (t *transport) InstallSnapshot(ctx context.Context, to string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	h, err := t.net.route(ctx, t.from, to)
	if err != nil {
		return nil, err
	}
	a := *args
	a.Snapshot.Data = append([]byte(nil), args.Snapshot.Data...)
	a.Snapshot.Config = args.Snapshot.Config.Clone()
	r := h.HandleInstallSnapshot(&a)
	if t.net.replyLost(t.from, to) {
		return nil, ErrUnreachable
	}
	out := *r
	return &out, nil
}

func (t *transport) TimeoutNow(ctx context.Context, to string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	h, err := t.net.route(ctx, t.from, to)
	if err != nil {
		return nil, err
	}
	a := *args
	r := h.HandleTimeoutNow(&a)
	if t.net.replyLost(t.from, to) {
		return nil, ErrUnreachable
	}
	out := *r
	return &out, nil
}
