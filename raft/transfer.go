package raft

import (
	"context"
	"time"
)

// Leadership transfer (Raft dissertation 3.10).
//
// The leader stops accepting proposals, brings the target's log up to its
// own last index, and sends it TimeoutNow. The target starts an election at
// once, skipping pre-vote, and marks its RequestVote with Transfer so that
// voters who just heard from the leader do not ignore it (leader stickiness,
// see HandleRequestVote). If the target has not taken over within one
// election timeout, the leader gives up and resumes normal operation.
//
// The election is an ordinary one in a higher term. The flag only lifts the
// liveness heuristics (pre-vote and stickiness); a voter still grants at most
// one vote per term and only to a candidate whose log is at least as up to
// date as its own. See docs/DESIGN.md for the safety argument.

// transfer is the state of one leadership transfer on the leader.
type transfer struct {
	target   string
	deadline time.Time
	sent     bool // TimeoutNow is in flight or was delivered
	// removing is set when the leader removed itself from the
	// configuration. It steps down when the transfer ends, either way.
	removing bool
	done     chan struct{}
	err      error // valid once done is closed
}

// TransferLeadership hands leadership to target, or, if target is empty, to
// the voter whose log is most caught up, and returns the server it chose.
// The error is nil once this node has
// stepped down because a newer term started (normally the target's), and
// ErrTransferTimeout if the target did not take over within one election
// timeout, in which case this node is still the leader and accepts
// proposals again. While the transfer runs, Propose returns ErrTransferring.
// Only voters can be targets. If ctx ends first, the transfer keeps running
// until it completes or times out.
func (n *Node) TransferLeadership(ctx context.Context, target string) (string, error) {
	n.mu.Lock()
	if target == n.id && n.role == Leader && n.selfVoter && n.transfer == nil {
		n.mu.Unlock()
		return target, nil
	}
	t, err := n.beginTransfer(target, false)
	n.mu.Unlock()
	if err != nil {
		return target, err
	}
	select {
	case <-t.done:
		return t.target, t.err
	case <-ctx.Done():
		return t.target, ErrTimeout
	case <-n.stopCh:
		return t.target, ErrStopped
	}
}

// TransferTarget returns the target of the transfer in progress, or "".
func (n *Node) TransferTarget() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.transfer == nil {
		return ""
	}
	return n.transfer.target
}

// beginTransfer starts a transfer (caller holds mu). An empty target means
// "pick the most caught-up voter". A second call for the same target, or
// with no target, joins the transfer already in progress.
func (n *Node) beginTransfer(target string, removing bool) (*transfer, error) {
	if n.stopped {
		return nil, ErrStopped
	}
	if n.role != Leader {
		return nil, ErrNotLeader
	}
	if t := n.transfer; t != nil {
		if target == "" || target == t.target {
			return t, nil
		}
		return nil, ErrTransferBusy
	}
	if target == "" {
		target = n.pickTransferTarget()
		if target == "" {
			return nil, ErrNoTarget
		}
	}
	if target == n.id || !n.conf.IsVoter(target) {
		return nil, ErrNotVoter
	}
	t := &transfer{
		target:   target,
		deadline: time.Now().Add(n.cfg.ElectionTimeout),
		removing: removing,
		done:     make(chan struct{}),
	}
	n.transfer = t
	n.cfg.Logf("%s: transferring leadership to %s (term %d)", n.id, target, n.term)
	if r := n.repls[target]; r != nil {
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
	n.maybeSendTimeoutNow(target)
	return t, nil
}

// pickTransferTarget returns the voter with the highest matchIndex,
// preferring peers that answered within the last election timeout and
// breaking ties by the most recent reply.
func (n *Node) pickTransferTarget() string {
	best, bestLive := "", false
	for _, p := range n.voterPeers {
		live := time.Since(n.lastAck[p]) < n.cfg.ElectionTimeout
		better := best == "" || (live && !bestLive)
		if !better && live == bestLive {
			mp, mb := n.matchIndex[p], n.matchIndex[best]
			better = mp > mb || (mp == mb && n.lastAck[p].After(n.lastAck[best]))
		}
		if better {
			best, bestLive = p, live
		}
	}
	return best
}

// maybeSendTimeoutNow sends TimeoutNow once the target holds every entry
// in the leader's log (caller holds mu). Proposals are refused during the
// transfer, so the leader's last index only moves if it was mid-change.
func (n *Node) maybeSendTimeoutNow(peer string) {
	t := n.transfer
	if t == nil || t.target != peer || t.sent || n.role != Leader || n.matchIndex[peer] < n.lastIndex() {
		return
	}
	t.sent = true
	args := &TimeoutNowArgs{Term: n.term, LeaderID: n.id}
	go n.sendTimeoutNow(t, peer, args)
}

func (n *Node) sendTimeoutNow(t *transfer, peer string, args *TimeoutNowArgs) {
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
	reply, err := n.cfg.Transport.TimeoutNow(ctx, peer, args)
	cancel()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.transfer != t {
		return
	}
	if err != nil {
		t.sent = false // try again after the next successful append
		return
	}
	if reply.Term > n.term {
		// The target has started its election.
		n.becomeFollower(reply.Term, "")
		n.resetElectionTimer()
	}
}

// checkTransferDeadline aborts a transfer that has run for one election
// timeout (caller holds mu, from the ticker). The dissertation's reasoning:
// by then the target should have won, so something went wrong, and the
// leader should go back to serving clients.
func (n *Node) checkTransferDeadline() {
	t := n.transfer
	if t == nil || time.Now().Before(t.deadline) {
		return
	}
	n.cfg.Logf("%s: transfer to %s timed out", n.id, t.target)
	n.finishTransfer(ErrTransferTimeout)
	if t.removing {
		// Outside the configuration there is nothing to resume.
		n.becomeFollower(n.term, "")
	}
}

// finishTransfer clears the transfer and wakes its waiters (caller holds mu).
func (n *Node) finishTransfer(err error) {
	t := n.transfer
	if t == nil {
		return
	}
	n.transfer = nil
	t.err = err
	close(t.done)
}

// HandleTimeoutNow is the receiver side of TimeoutNow: start an election
// right away, without pre-vote, flagged as a transfer.
func (n *Node) HandleTimeoutNow(args *TimeoutNowArgs) *TimeoutNowReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term < n.term || n.stopped {
		return &TimeoutNowReply{Term: n.term}
	}
	if args.Term > n.term {
		n.becomeFollower(args.Term, args.LeaderID)
	}
	if n.role == Leader || !n.selfVoter {
		return &TimeoutNowReply{Term: n.term}
	}
	n.cfg.Logf("%s: TimeoutNow from %s", n.id, args.LeaderID)
	n.transferVotes.Add(1)
	n.startElection(true)
	return &TimeoutNowReply{Term: n.term}
}

// leaderAlive reports whether this server believes a leader of its current
// term is alive: it is that leader, or it heard from it within the minimum
// election timeout (caller holds mu).
func (n *Node) leaderAlive() bool {
	if n.role == Leader {
		return true
	}
	return n.leader != "" && !n.lastLeaderContact.IsZero() && time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeout
}
