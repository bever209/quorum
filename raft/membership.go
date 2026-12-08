package raft

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"
)

// Membership is a cluster configuration (Raft dissertation chapter 4).
// Voters count toward elections and commit quorums. Learners receive the log
// but never vote and never count toward any quorum; a new server is a
// learner until it has caught up with the leader.
type Membership struct {
	Voters   []string          `json:"voters"`
	Learners []string          `json:"learners,omitempty"`
	Addrs    map[string]string `json:"addrs,omitempty"` // id -> address, for transports that dial
}

// Clone returns a deep copy, so a stored Membership is never mutated.
func (m Membership) Clone() Membership {
	out := Membership{
		Voters:   append([]string(nil), m.Voters...),
		Learners: append([]string(nil), m.Learners...),
	}
	if m.Addrs != nil {
		out.Addrs = make(map[string]string, len(m.Addrs))
		for k, v := range m.Addrs {
			out.Addrs[k] = v
		}
	}
	return out
}

func (m Membership) IsVoter(id string) bool   { return contains(m.Voters, id) }
func (m Membership) IsLearner(id string) bool { return contains(m.Learners, id) }
func (m Membership) IsMember(id string) bool  { return m.IsVoter(id) || m.IsLearner(id) }

// Empty reports whether this is the zero configuration (no voters).
func (m Membership) Empty() bool { return len(m.Voters) == 0 }

func contains(s []string, x string) bool {
	for _, v := range s {
		if v == x {
			return true
		}
	}
	return false
}

func without(s []string, x string) []string {
	out := make([]string, 0, len(s))
	for _, v := range s {
		if v != x {
			out = append(out, v)
		}
	}
	return out
}

func encodeMembership(m Membership) []byte {
	b, _ := json.Marshal(m)
	return b
}

func decodeMembership(b []byte) (Membership, error) {
	var m Membership
	err := json.Unmarshal(b, &m)
	return m, err
}

var (
	// ErrConfigPending: the leader already has an uncommitted configuration
	// entry. Only one change may be in flight at a time.
	ErrConfigPending = errors.New("raft: a configuration change is already in progress")
	// ErrNoTermCommit: a new leader must commit an entry in its own term
	// before it may start a configuration change (dissertation 4.1 bug fix).
	ErrNoTermCommit = errors.New("raft: leader has not committed an entry in its term yet")
	// ErrCatchUpTimeout: a new server did not catch up in time; the add was
	// aborted and the learner removed.
	ErrCatchUpTimeout = errors.New("raft: new server did not catch up in time")
	// ErrLastVoter: removing the only voter would leave no cluster.
	ErrLastVoter = errors.New("raft: cannot remove the last voter")
	// ErrChangeLost: the configuration entry was overwritten by a new leader.
	ErrChangeLost = errors.New("raft: configuration entry was lost in a leader change")
)

// ---------------------------------------------------------------------------
// configuration tracking (caller holds mu)
// ---------------------------------------------------------------------------

// confAt returns the configuration in effect after index i (the latest
// config entry at or before i, else the snapshot's). i must be >= snapIndex.
func (n *Node) confAt(i uint64) (Membership, uint64) {
	if i > n.lastIndex() {
		i = n.lastIndex()
	}
	for j := i; j > n.snapIndex(); j-- {
		e := &n.log[j-n.snapIndex()]
		if e.Type == EntryConfig {
			if m, err := decodeMembership(e.Data); err == nil {
				return m, j
			}
		}
	}
	return n.snapConf, n.snapIndex()
}

// refreshConf recomputes the current configuration from the log. Each server
// uses the latest configuration in its log, committed or not (dissertation
// 4.1), so this runs after every append that carries a config entry and
// after every truncation or snapshot install that may have removed one.
func (n *Node) refreshConf() {
	m, idx := n.confAt(n.lastIndex())
	n.setConf(m, idx)
}

// setConf installs m as the current configuration and starts or stops
// replicators to match.
func (n *Node) setConf(m Membership, idx uint64) {
	changed := idx != n.confIndex || !sameMembers(m, n.conf)
	n.conf = m
	n.confIndex = idx
	if !changed && n.voterPeers != nil {
		return
	}
	n.selfVoter = m.IsVoter(n.id)
	vp := make([]string, 0, len(m.Voters))
	for _, v := range m.Voters {
		if v != n.id {
			vp = append(vp, v)
		}
	}
	n.voterPeers = vp
	if setter, ok := n.cfg.Transport.(PeerAddrSetter); ok && len(m.Addrs) > 0 {
		setter.SetPeerAddrs(m.Addrs)
	}
	n.syncReplicators()
	if changed {
		n.cfg.Logf("%s: config @%d voters=%v learners=%v", n.id, idx, m.Voters, m.Learners)
	}
}

func sameMembers(a, b Membership) bool {
	eq := func(x, y []string) bool {
		if len(x) != len(y) {
			return false
		}
		for i := range x {
			if x[i] != y[i] {
				return false
			}
		}
		return true
	}
	return eq(a.Voters, b.Voters) && eq(a.Learners, b.Learners)
}

// syncReplicators runs one replicator goroutine per voter or learner other
// than ourselves. A server dropped from the configuration stops receiving
// entries immediately, as in the dissertation.
func (n *Node) syncReplicators() {
	want := map[string]bool{}
	for _, p := range n.conf.Voters {
		want[p] = true
	}
	for _, p := range n.conf.Learners {
		want[p] = true
	}
	delete(want, n.id)
	for p, r := range n.repls {
		if !want[p] {
			close(r.stop)
			delete(n.repls, p)
			delete(n.nextIndex, p)
			delete(n.matchIndex, p)
		}
	}
	for p := range want {
		if _, ok := n.repls[p]; ok {
			continue
		}
		r := &repl{wake: make(chan struct{}, 1), stop: make(chan struct{})}
		n.repls[p] = r
		n.nextIndex[p] = n.lastIndex() + 1
		n.matchIndex[p] = 0
		if n.stopped {
			continue
		}
		n.wg.Add(1)
		go n.replicator(p, r)
		if n.role == Leader {
			select {
			case r.wake <- struct{}{}:
			default:
			}
		}
	}
}

// quorum is the number of voters that make a majority of the current config.
func (n *Node) quorum() int { return len(n.conf.Voters)/2 + 1 }

// PeerAddrSetter is implemented by transports that dial peers by address.
// The node calls it whenever a configuration names new addresses.
type PeerAddrSetter interface {
	SetPeerAddrs(addrs map[string]string)
}

// ---------------------------------------------------------------------------
// leader-side changes
// ---------------------------------------------------------------------------

// proposeConf appends a configuration entry (caller holds mu). It enforces
// the two safety rules for single-server changes: at most one uncommitted
// configuration entry, and the leader has committed an entry in its term.
func (n *Node) proposeConf(m Membership) (uint64, uint64, error) {
	if n.stopped {
		return 0, 0, ErrStopped
	}
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if n.transfer != nil {
		return 0, 0, ErrTransferring
	}
	if t, _ := n.termAt(n.commitIndex); t != n.term {
		return 0, 0, ErrNoTermCommit
	}
	if n.confIndex > n.commitIndex {
		return 0, 0, ErrConfigPending
	}
	sort.Strings(m.Voters)
	sort.Strings(m.Learners)
	idx := n.appendLocal(Entry{Type: EntryConfig, Data: encodeMembership(m)})
	n.setConf(m, idx)
	n.signalReplicators()
	n.maybeAdvanceCommit()
	return idx, n.term, nil
}

// waitCommitted blocks until the entry (idx, term) is committed, or reports
// that it was overwritten.
func (n *Node) waitCommitted(ctx context.Context, idx, term uint64) error {
	for {
		n.mu.Lock()
		stopped := n.stopped
		var err error
		done := false
		if t, ok := n.termAt(idx); ok {
			if t != term {
				err, done = ErrChangeLost, true
			} else if n.commitIndex >= idx {
				done = true
			}
		} else if idx <= n.snapIndex() {
			// Compacted, so committed. If the snapshot's last entry is from
			// our term, log matching says our entry is in it.
			if n.log[0].Term != term {
				err = ErrChangeLost
			}
			done = true
		}
		n.mu.Unlock()
		if done {
			return err
		}
		if stopped {
			return ErrStopped
		}
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// AddServer adds id to the cluster. It first commits a configuration with
// id as a learner, waits until the learner has caught up (see
// Config.LearnerMaxLag and LearnerRounds), then commits a configuration
// that promotes it to voter. If the learner does not catch up within
// LearnerTimeout the add is aborted and the learner removed. Adding an
// existing voter is a no-op. Must be called on the leader.
func (n *Node) AddServer(ctx context.Context, id, addr string) error {
	n.mu.Lock()
	voter := n.conf.IsVoter(id)
	n.mu.Unlock()
	if voter {
		return nil
	}
	if err := n.AddLearner(ctx, id, addr); err != nil {
		return err
	}

	// Catch-up: the learner must be within LearnerMaxLag entries of our
	// last index on LearnerRounds consecutive checks, one heartbeat apart.
	deadline := time.Now().Add(n.cfg.LearnerTimeout)
	good := 0
	for good < n.cfg.LearnerRounds {
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-n.stopCh:
			return ErrStopped
		case <-time.After(n.cfg.HeartbeatInterval):
		}
		n.mu.Lock()
		if n.role != Leader {
			n.mu.Unlock()
			return ErrNotLeader
		}
		if !n.conf.IsLearner(id) {
			n.mu.Unlock()
			return ErrChangeLost
		}
		match := n.matchIndex[id]
		if match > 0 && match+uint64(n.cfg.LearnerMaxLag) >= n.lastIndex() {
			good++
		} else {
			good = 0
		}
		if time.Now().After(deadline) {
			m := n.conf.Clone()
			m.Learners = without(m.Learners, id)
			n.proposeConf(m) // best effort; a stale learner is harmless
			n.mu.Unlock()
			return ErrCatchUpTimeout
		}
		n.mu.Unlock()
	}

	n.mu.Lock()
	m := n.conf.Clone()
	if !m.IsLearner(id) {
		n.mu.Unlock()
		return ErrChangeLost
	}
	m.Learners = without(m.Learners, id)
	m.Voters = append(m.Voters, id)
	idx, term, err := n.proposeConf(m)
	n.mu.Unlock()
	if err != nil {
		return err
	}
	return n.waitCommitted(ctx, idx, term)
}

// AddLearner commits a configuration that adds id as a non-voting learner.
// The leader replicates to it, but it never counts toward a quorum and never
// campaigns. It is the first step of AddServer. Adding an existing member is
// a no-op.
func (n *Node) AddLearner(ctx context.Context, id, addr string) error {
	n.mu.Lock()
	if n.conf.IsMember(id) {
		n.mu.Unlock()
		return nil
	}
	m := n.conf.Clone()
	m.Learners = append(m.Learners, id)
	if addr != "" {
		if m.Addrs == nil {
			m.Addrs = map[string]string{}
		}
		m.Addrs[id] = addr
	}
	idx, term, err := n.proposeConf(m)
	n.mu.Unlock()
	if err != nil {
		return err
	}
	return n.waitCommitted(ctx, idx, term)
}

// RemoveServer removes a voter or learner. The leader may remove itself: it
// keeps leading (without counting itself toward majorities) until the entry
// commits, then transfers leadership to a voter of the new configuration
// (see transfer.go) and steps down. In that case RemoveServer returns once
// this node is no longer the leader, which takes at most about one
// election timeout. Removing a non-member is a no-op. Must be called on the
// leader.
func (n *Node) RemoveServer(ctx context.Context, id string) error {
	n.mu.Lock()
	if !n.conf.IsMember(id) {
		n.mu.Unlock()
		return nil
	}
	m := n.conf.Clone()
	if m.IsVoter(id) && len(m.Voters) == 1 {
		n.mu.Unlock()
		return ErrLastVoter
	}
	m.Voters = without(m.Voters, id)
	m.Learners = without(m.Learners, id)
	delete(m.Addrs, id)
	idx, term, err := n.proposeConf(m)
	n.mu.Unlock()
	if err != nil {
		return err
	}
	if err := n.waitCommitted(ctx, idx, term); err != nil || id != n.id {
		return err
	}
	// We removed ourselves: wait for the handoff (or the step-down after a
	// failed one) so the caller sees a cluster that has moved on.
	for {
		if _, leader := n.State(); !leader {
			return nil
		}
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-n.stopCh:
			return ErrStopped
		case <-time.After(time.Millisecond):
		}
	}
}

// Membership returns the node's current configuration (the latest in its
// log), the index of the entry that set it, and whether that entry is known
// to be committed.
func (n *Node) Membership() (m Membership, index uint64, committed bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.conf.Clone(), n.confIndex, n.confIndex <= n.commitIndex
}
