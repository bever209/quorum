package raft

import (
	"context"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Transport sends Raft RPCs to other nodes. Implementations: gRPC
// (transport/grpc.go) and an in-memory network with fault injection (tests).
type Transport interface {
	RequestVote(ctx context.Context, to string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, to string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
	TimeoutNow(ctx context.Context, to string, args *TimeoutNowArgs) (*TimeoutNowReply, error)
}

// Node is a single Raft server.
type Node struct {
	mu  sync.Mutex
	cfg Config
	id  string

	// Cluster configuration (see membership.go). conf is the latest config
	// in the log, committed or not; confIndex is the index of the entry that
	// set it (snapIndex if it came from the snapshot). snapConf is the
	// config as of the snapshot. voterPeers is conf.Voters minus ourselves.
	conf       Membership
	confIndex  uint64
	snapConf   Membership
	selfVoter  bool
	voterPeers []string

	role     Role
	term     uint64
	votedFor string
	leader   string

	// log[0] is a sentinel holding the last index/term covered by the
	// snapshot, so log indices are always offset by log[0].Index.
	log      []Entry
	snapshot Snapshot

	commitIndex uint64
	lastApplied uint64

	// Group commit: the leader appends to its in-memory log and a persister
	// goroutine fsyncs batches. persistedIndex is the last index known to be
	// durable locally; the leader only counts itself toward a commit quorum
	// up to that index. logGen is bumped by every other storage write so a
	// persister batch that raced with a truncation is discarded, never
	// written after newer data.
	persistedIndex uint64
	logGen         atomic.Uint64
	persistMu      sync.Mutex
	persistCh      chan struct{}

	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	electionDeadline  time.Time
	lastLeaderContact time.Time
	lastAck           map[string]time.Time // leader: last reply from each peer in this term
	leaderSince       time.Time

	repls       map[string]*repl
	applyCond   *sync.Cond
	pendingSnap *Snapshot

	stopCh  chan struct{}
	stopped bool
	wg      sync.WaitGroup
	rng     *rand.Rand

	readSeq uint64

	// transfer is non-nil on a leader that is handing leadership over
	// (transfer.go). While it is set the leader accepts no new proposals.
	transfer *transfer

	// counters (atomic) for metrics
	elections     atomic.Uint64
	leaderChanges atomic.Uint64
	proposals     atomic.Uint64
	appendsSent   atomic.Uint64
	snapshotsSent atomic.Uint64
	transferVotes atomic.Uint64 // elections started by TimeoutNow
}

// NewNode loads persisted state and starts the node's background loops.
func NewNode(cfg Config) (*Node, error) {
	cfg.setDefaults()
	hs, snap, entries, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:        cfg,
		id:         cfg.ID,
		term:       hs.Term,
		votedFor:   hs.VotedFor,
		snapshot:   snap,
		nextIndex:  map[string]uint64{},
		matchIndex: map[string]uint64{},
		lastAck:    map[string]time.Time{},
		repls:      map[string]*repl{},
		stopCh:     make(chan struct{}),
		persistCh:  make(chan struct{}, 1),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(cfg.ID))*7919)),
	}
	n.log = append([]Entry{{Index: snap.LastIndex, Term: snap.LastTerm}}, entries...)
	n.persistedIndex = n.lastIndex()
	n.commitIndex = snap.LastIndex
	n.lastApplied = snap.LastIndex
	if snap.LastIndex > 0 {
		s := snap
		n.pendingSnap = &s
		n.lastApplied = 0 // the snapshot is re-delivered to the state machine first
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.resetElectionTimer()

	// The configuration comes from the log, else the snapshot, else the
	// bootstrap peer list (empty when joining an existing cluster).
	if !snap.Config.Empty() {
		n.snapConf = snap.Config.Clone()
	} else if !cfg.Join {
		n.snapConf = Membership{Voters: append([]string(nil), cfg.Peers...)}
		sort.Strings(n.snapConf.Voters)
		if len(cfg.PeerAddrs) > 0 {
			n.snapConf.Addrs = map[string]string{}
			for _, id := range cfg.Peers {
				if a, ok := cfg.PeerAddrs[id]; ok {
					n.snapConf.Addrs[id] = a
				}
			}
		}
	}
	n.snapshot.Config = n.snapConf
	n.mu.Lock()
	n.refreshConf()
	n.mu.Unlock()

	n.wg.Add(3)
	go n.ticker()
	go n.applier()
	go n.persister()
	return n, nil
}

// Stop halts all goroutines. Persisted state is untouched, so a new Node
// built on the same Storage resumes where this one left off.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// ---------------------------------------------------------------------------
// log helpers (caller holds mu)
// ---------------------------------------------------------------------------

func (n *Node) snapIndex() uint64 { return n.log[0].Index }
func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }
func (n *Node) lastTerm() uint64  { return n.log[len(n.log)-1].Term }

func (n *Node) termAt(i uint64) (uint64, bool) {
	if i < n.snapIndex() || i > n.lastIndex() {
		return 0, false
	}
	return n.log[i-n.snapIndex()].Term, true
}

func (n *Node) entriesFrom(i uint64, max int) []Entry {
	if i > n.lastIndex() {
		return nil
	}
	start := i - n.snapIndex()
	end := uint64(len(n.log))
	if max > 0 && end-start > uint64(max) {
		end = start + uint64(max)
	}
	return cloneEntries(n.log[start:end])
}

func (n *Node) persistHardState() {
	if err := n.cfg.Storage.SetHardState(HardState{Term: n.term, VotedFor: n.votedFor}); err != nil {
		panic("raft: cannot persist hard state: " + err.Error())
	}
}

func (n *Node) resetElectionTimer() {
	base := n.cfg.ElectionTimeout
	n.electionDeadline = time.Now().Add(base + time.Duration(n.rng.Int63n(int64(base))))
}

func (n *Node) becomeFollower(term uint64, leader string) {
	if n.transfer != nil {
		// Leaving the leader role ends any transfer. A newer term means
		// some server (normally the target) took over.
		var err error
		if term <= n.term {
			err = ErrTransferAborted
		}
		n.finishTransfer(err)
	}
	if term > n.term {
		n.term = term
		n.votedFor = ""
		n.persistHardState()
	}
	if n.role != Follower {
		n.cfg.Logf("%s: -> follower (term %d)", n.id, n.term)
	}
	n.role = Follower
	if leader != "" && leader != n.leader {
		n.leaderChanges.Add(1)
	}
	n.leader = leader
}

// ---------------------------------------------------------------------------
// elections
// ---------------------------------------------------------------------------

func (n *Node) ticker() {
	defer n.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		n.mu.Lock()
		if n.role != Leader && time.Now().After(n.electionDeadline) {
			if n.selfVoter {
				n.startPreVote()
			} else {
				// Learners and servers outside the configuration never
				// campaign, so a removed server cannot disrupt the cluster.
				n.resetElectionTimer()
				if n.role != Follower {
					n.becomeFollower(n.term, "")
				}
			}
		} else if n.role == Leader {
			n.checkQuorum()
			n.checkTransferDeadline()
		}
		n.mu.Unlock()
	}
}

// startPreVote runs the pre-vote phase (Raft thesis §9.6): a node that was
// partitioned away asks whether it *could* win before bumping its term, so
// rejoining the cluster does not force a needless election.
func (n *Node) startPreVote() {
	n.resetElectionTimer()
	if len(n.voterPeers) == 0 {
		n.startElection(false)
		return
	}
	n.role = PreCandidate
	n.leader = ""
	args := &RequestVoteArgs{Term: n.term + 1, CandidateID: n.id, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(), PreVote: true}
	startTerm := n.term
	granted := map[string]bool{n.id: true}
	for _, p := range n.voterPeers {
		go func(p string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
			defer cancel()
			reply, err := n.cfg.Transport.RequestVote(ctx, p, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.role != PreCandidate || n.term != startTerm {
				return
			}
			if reply.Term > n.term {
				n.becomeFollower(reply.Term, "")
				return
			}
			if reply.VoteGranted {
				granted[p] = true
				if n.countVotes(granted) >= n.quorum() {
					n.startElection(false)
				}
			}
		}(p)
	}
}

// startElection runs a real election in a new term. transfer is true when
// a leader asked for it with TimeoutNow; it skips pre-vote and marks the
// RequestVote so voters do not apply leader stickiness.
func (n *Node) startElection(transfer bool) {
	n.role = Candidate
	n.term++
	n.votedFor = n.id
	n.leader = ""
	n.persistHardState()
	n.resetElectionTimer()
	n.elections.Add(1)
	n.cfg.Logf("%s: starting election for term %d", n.id, n.term)
	if n.countVotes(map[string]bool{n.id: true}) >= n.quorum() {
		n.becomeLeader()
		return
	}
	args := &RequestVoteArgs{Term: n.term, CandidateID: n.id, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(), Transfer: transfer}
	term := n.term
	granted := map[string]bool{n.id: true}
	for _, p := range n.voterPeers {
		go func(p string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
			defer cancel()
			reply, err := n.cfg.Transport.RequestVote(ctx, p, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.term {
				n.becomeFollower(reply.Term, "")
				return
			}
			if n.role != Candidate || n.term != term {
				return
			}
			if reply.VoteGranted {
				granted[p] = true
				if n.countVotes(granted) >= n.quorum() {
					n.becomeLeader()
				}
			}
		}(p)
	}
}

// countVotes counts the grants that come from voters of the current
// configuration (which may have changed while the election ran).
func (n *Node) countVotes(granted map[string]bool) int {
	c := 0
	for _, v := range n.conf.Voters {
		if granted[v] {
			c++
		}
	}
	return c
}

// checkQuorum makes a leader that has lost contact with a majority step
// down, so clients on its side of a partition fail fast and retry elsewhere.
func (n *Node) checkQuorum() {
	if time.Since(n.leaderSince) < 2*n.cfg.ElectionTimeout {
		return
	}
	live := 0
	if n.selfVoter {
		live = 1
	}
	for _, p := range n.voterPeers {
		if time.Since(n.lastAck[p]) < 2*n.cfg.ElectionTimeout {
			live++
		}
	}
	if live < n.quorum() {
		n.cfg.Logf("%s: lost quorum, stepping down", n.id)
		n.becomeFollower(n.term, "")
		n.resetElectionTimer()
	}
}

func (n *Node) becomeLeader() {
	n.cfg.Logf("%s: became leader for term %d", n.id, n.term)
	n.role = Leader
	n.leader = n.id
	n.leaderSince = time.Now()
	n.leaderChanges.Add(1)
	for p := range n.repls {
		n.nextIndex[p] = n.lastIndex() + 1
		n.matchIndex[p] = 0
	}
	// Commit a no-op so entries from earlier terms become committable and
	// ReadIndex has a current-term commit to anchor on.
	n.appendLocal(Entry{Type: EntryNoop})
	n.signalReplicators()
	n.maybeAdvanceCommit()
}

// HandleRequestVote is the receiver side of RequestVote.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	upToDate := args.LastLogTerm > n.lastTerm() ||
		(args.LastLogTerm == n.lastTerm() && args.LastLogIndex >= n.lastIndex())

	if args.PreVote {
		// Grant a pre-vote only if we have not heard from a live leader
		// recently; this is what stops a rejoining node from disrupting.
		heardRecently := !n.lastLeaderContact.IsZero() && time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeout
		granted := args.Term > n.term && upToDate && !heardRecently && n.role != Leader
		return &RequestVoteReply{Term: n.term, VoteGranted: granted}
	}

	if args.Term < n.term {
		return &RequestVoteReply{Term: n.term}
	}
	// Leader stickiness (dissertation 4.2.3): a server that believes a
	// leader is alive ignores a vote request for a newer term, without
	// adopting that term. This stops a server that skipped or slipped past
	// pre-vote (or a removed server) from deposing a healthy leader. A
	// transfer's election is the one legitimate reason to disrupt a live
	// leader, so it bypasses this check. It does not bypass anything below:
	// the term, votedFor and log up-to-date rules still apply.
	if args.Term > n.term && !args.Transfer && n.leaderAlive() {
		return &RequestVoteReply{Term: n.term}
	}
	// The new term and the vote are written with one SetHardState instead
	// of two (each one is a file fsync plus a directory fsync). Both are on
	// disk before the reply leaves, which is all Raft needs.
	dirty := false
	if args.Term > n.term {
		n.finishTransfer(nil) // a newer term started: leadership has moved on
		n.term = args.Term
		n.votedFor = ""
		dirty = true
		n.becomeFollower(n.term, "")
	}
	granted := (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate
	if granted {
		dirty = dirty || n.votedFor != args.CandidateID
		n.votedFor = args.CandidateID
		n.resetElectionTimer()
	}
	if dirty {
		n.persistHardState()
	}
	return &RequestVoteReply{Term: n.term, VoteGranted: granted}
}

// ---------------------------------------------------------------------------
// replication (leader side)
// ---------------------------------------------------------------------------

func (n *Node) signalReplicators() {
	for _, r := range n.repls {
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
}

// appendLocal appends to the leader's in-memory log; the persister makes it
// durable in a batch with other concurrent proposals.
func (n *Node) appendLocal(e Entry) uint64 {
	e.Index = n.lastIndex() + 1
	e.Term = n.term
	n.log = append(n.log, e)
	select {
	case n.persistCh <- struct{}{}:
	default:
	}
	return e.Index
}

// persister fsyncs batches of leader-appended entries (group commit).
func (n *Node) persister() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.persistCh:
		}
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		start := n.persistedIndex + 1
		if start <= n.snapIndex() {
			start = n.snapIndex() + 1
		}
		if start > n.lastIndex() {
			n.mu.Unlock()
			continue
		}
		batch := cloneEntries(n.log[start-n.snapIndex():])
		gen := n.logGen.Load()
		n.mu.Unlock()

		n.persistMu.Lock()
		if n.logGen.Load() != gen {
			// Someone rewrote the log since we copied it; our copy may be
			// stale, and they already persisted everything they kept.
			n.persistMu.Unlock()
			continue
		}
		if err := n.cfg.Storage.Append(batch); err != nil {
			panic("raft: cannot persist log: " + err.Error())
		}
		n.persistMu.Unlock()

		n.mu.Lock()
		last := batch[len(batch)-1]
		if t, ok := n.termAt(last.Index); ok && t == last.Term && last.Index > n.persistedIndex {
			n.persistedIndex = last.Index
			if n.role == Leader {
				n.maybeAdvanceCommit()
			}
		}
		n.mu.Unlock()
	}
}

// persistFrom synchronously writes log[from..] (caller holds mu). Used on the
// follower path and when snapshots rewrite the log.
func (n *Node) persistFrom(from uint64) {
	if from <= n.snapIndex() {
		from = n.snapIndex() + 1
	}
	if p := n.persistedIndex + 1; p < from {
		from = p
	}
	if from > n.lastIndex() {
		return
	}
	n.logGen.Add(1)
	n.persistMu.Lock()
	err := n.cfg.Storage.Append(cloneEntries(n.log[from-n.snapIndex():]))
	n.persistMu.Unlock()
	if err != nil {
		panic("raft: cannot persist log: " + err.Error())
	}
	n.persistedIndex = n.lastIndex()
}

// Propose appends a command if this node is leader. It returns the index the
// command will occupy if committed; callers watch ApplyCh for that index and
// term to learn the outcome.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return 0, 0, ErrStopped
	}
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if n.transfer != nil {
		return 0, 0, ErrTransferring
	}
	idx := n.appendLocal(Entry{Type: EntryCommand, Data: data})
	n.proposals.Add(1)
	n.signalReplicators()
	return idx, n.term, nil
}

// repl is the handle for one peer's replicator goroutine.
type repl struct {
	wake chan struct{}
	stop chan struct{} // closed when the peer leaves the configuration
}

func (n *Node) replicator(peer string, r *repl) {
	defer n.wg.Done()
	hb := time.NewTicker(n.cfg.HeartbeatInterval)
	defer hb.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-r.stop:
			return
		case <-r.wake:
		case <-hb.C:
		}
		// Keep sending while there is something to send so a lagging
		// follower catches up without waiting for heartbeats.
		for n.replicateOnce(peer) {
			select {
			case <-n.stopCh:
				return
			case <-r.stop:
				return
			default:
			}
		}
	}
}

// replicateOnce sends one AppendEntries or InstallSnapshot to peer. It
// returns true if more work is pending immediately.
func (n *Node) replicateOnce(peer string) bool {
	n.mu.Lock()
	if _, member := n.repls[peer]; n.role != Leader || n.stopped || !member {
		n.mu.Unlock()
		return false
	}
	term := n.term
	next := n.nextIndex[peer]
	if next <= n.snapIndex() {
		snap := n.snapshot
		snap.Data = append([]byte(nil), n.snapshot.Data...)
		n.mu.Unlock()
		return n.sendSnapshot(peer, term, snap)
	}
	prev := next - 1
	prevTerm, _ := n.termAt(prev)
	args := &AppendEntriesArgs{
		Term: term, LeaderID: n.id, PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: n.entriesFrom(next, n.cfg.MaxEntriesPerMsg), LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	n.appendsSent.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*n.cfg.ElectionTimeout)
	reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
	cancel()
	if err != nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.term {
		n.becomeFollower(reply.Term, "")
		n.resetElectionTimer()
		return false
	}
	if _, member := n.repls[peer]; n.role != Leader || n.term != term || !member {
		return false
	}
	n.lastAck[peer] = time.Now()
	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if match+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = match + 1
		}
		n.maybeAdvanceCommit()
		n.maybeSendTimeoutNow(peer)
		return n.nextIndex[peer] <= n.lastIndex()
	}
	// Fast backtracking.
	newNext := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for i := n.lastIndex(); i > n.snapIndex(); i-- {
			if t, _ := n.termAt(i); t == reply.ConflictTerm {
				newNext = i + 1
				break
			} else if t < reply.ConflictTerm {
				break
			}
		}
	}
	if newNext < 1 {
		newNext = 1
	}
	if newNext > n.lastIndex()+1 {
		newNext = n.lastIndex() + 1
	}
	n.nextIndex[peer] = newNext
	return true
}

func (n *Node) sendSnapshot(peer string, term uint64, snap Snapshot) bool {
	n.snapshotsSent.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), 4*n.cfg.ElectionTimeout)
	reply, err := n.cfg.Transport.InstallSnapshot(ctx, peer, &InstallSnapshotArgs{Term: term, LeaderID: n.id, Snapshot: snap})
	cancel()
	if err != nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.term {
		n.becomeFollower(reply.Term, "")
		return false
	}
	if _, member := n.repls[peer]; n.role != Leader || n.term != term || !member {
		return false
	}
	if snap.LastIndex > n.matchIndex[peer] {
		n.matchIndex[peer] = snap.LastIndex
	}
	n.nextIndex[peer] = snap.LastIndex + 1
	n.maybeAdvanceCommit()
	n.maybeSendTimeoutNow(peer)
	return n.nextIndex[peer] <= n.lastIndex()
}

// maybeAdvanceCommit commits the highest index replicated on a majority of
// the current voters whose entry is from the current term (Raft §5.4.2:
// never count replicas to commit an entry from an earlier term). Learners
// are never counted, and neither is the leader itself if the latest config
// removed it.
func (n *Node) maybeAdvanceCommit() {
	matches := make([]uint64, 0, len(n.conf.Voters))
	if n.selfVoter {
		matches = append(matches, n.persistedIndex)
	}
	for _, p := range n.voterPeers {
		matches = append(matches, n.matchIndex[p])
	}
	q := n.quorum()
	if len(matches) < q {
		return
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	candidate := matches[q-1]
	if candidate > n.commitIndex {
		if t, ok := n.termAt(candidate); ok && t == n.term {
			n.commitIndex = candidate
			n.applyCond.Broadcast()
			// Tell followers about the new commit index promptly.
			n.signalReplicators()
		}
	}
	// A leader that removed itself leads until that entry commits
	// (dissertation 4.2.2). Then it hands leadership to a voter of the new
	// configuration instead of leaving the cluster to wait out an election
	// timeout. If no transfer can start, it just steps down. Being outside
	// the configuration, it will not campaign again.
	if n.role == Leader && !n.selfVoter && n.commitIndex >= n.confIndex && n.transfer == nil {
		if _, err := n.beginTransfer("", true); err != nil {
			n.cfg.Logf("%s: removed from configuration, stepping down (%v)", n.id, err)
			n.becomeFollower(n.term, "")
		}
	}
}

// ---------------------------------------------------------------------------
// replication (follower side)
// ---------------------------------------------------------------------------

// HandleAppendEntries is the receiver side of AppendEntries.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &AppendEntriesReply{Term: n.term, ReadCtx: args.ReadCtx}
	if args.Term < n.term {
		return reply
	}
	n.becomeFollower(args.Term, args.LeaderID)
	reply.Term = n.term
	n.resetElectionTimer()
	n.lastLeaderContact = time.Now()

	prev := args.PrevLogIndex
	prevTerm := args.PrevLogTerm
	entries := args.Entries
	// Entries already folded into our snapshot are committed; skip them.
	if prev < n.snapIndex() {
		skip := n.snapIndex() - prev
		if uint64(len(entries)) <= skip {
			reply.Success = true
			reply.LastIndex = n.snapIndex()
			return reply
		}
		entries = entries[skip:]
		prev = n.snapIndex()
		prevTerm = n.log[0].Term
	}
	if prev > n.lastIndex() {
		reply.ConflictIndex = n.lastIndex() + 1
		return reply
	}
	if t, _ := n.termAt(prev); t != prevTerm {
		reply.ConflictTerm = t
		first := prev
		for first > n.snapIndex()+1 {
			if pt, _ := n.termAt(first - 1); pt != t {
				break
			}
			first--
		}
		reply.ConflictIndex = first
		return reply
	}

	// Find the first entry that is new or conflicts, truncate, append.
	var toAppend []Entry
	confChanged := false
	for i, e := range entries {
		if e.Index > n.lastIndex() {
			toAppend = entries[i:]
			break
		}
		if t, _ := n.termAt(e.Index); t != e.Term {
			n.log = n.log[:e.Index-n.snapIndex()]
			if n.persistedIndex >= e.Index {
				n.persistedIndex = e.Index - 1
			}
			// Truncating a config entry reverts to the previous config.
			if e.Index <= n.confIndex {
				confChanged = true
			}
			toAppend = entries[i:]
			break
		}
	}
	if len(toAppend) > 0 {
		n.log = append(n.log, cloneEntries(toAppend)...)
		for _, e := range toAppend {
			if e.Type == EntryConfig {
				confChanged = true
			}
		}
		if confChanged {
			n.refreshConf()
		}
		n.persistFrom(toAppend[0].Index)
	} else if n.persistedIndex < n.lastIndex() {
		// Entries left over from our own leadership that the persister has
		// not flushed yet must be durable before we acknowledge.
		n.persistFrom(n.persistedIndex + 1)
	}
	lastNew := prev + uint64(len(entries))
	if args.LeaderCommit > n.commitIndex {
		c := args.LeaderCommit
		if lastNew < c {
			c = lastNew
		}
		if c > n.commitIndex {
			n.commitIndex = c
			n.applyCond.Broadcast()
		}
	}
	reply.Success = true
	reply.LastIndex = lastNew
	return reply
}

// HandleInstallSnapshot is the receiver side of InstallSnapshot.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term < n.term {
		return &InstallSnapshotReply{Term: n.term}
	}
	n.becomeFollower(args.Term, args.LeaderID)
	n.resetElectionTimer()
	n.lastLeaderContact = time.Now()
	snap := args.Snapshot
	if snap.LastIndex <= n.commitIndex {
		return &InstallSnapshotReply{Term: n.term}
	}
	var suffix []Entry
	if t, ok := n.termAt(snap.LastIndex); ok && t == snap.LastTerm {
		suffix = cloneEntries(n.log[snap.LastIndex-n.snapIndex()+1:])
	}
	n.log = append([]Entry{{Index: snap.LastIndex, Term: snap.LastTerm}}, suffix...)
	if !snap.Config.Empty() {
		n.snapConf = snap.Config.Clone()
	}
	n.snapshot = Snapshot{LastIndex: snap.LastIndex, LastTerm: snap.LastTerm, Config: n.snapConf, Data: append([]byte(nil), snap.Data...)}
	n.refreshConf()
	n.saveSnapshot()
	n.commitIndex = snap.LastIndex
	s := n.snapshot
	n.pendingSnap = &s
	n.applyCond.Broadcast()
	return &InstallSnapshotReply{Term: n.term}
}

// ---------------------------------------------------------------------------
// applying and compaction
// ---------------------------------------------------------------------------

func (n *Node) applier() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for !n.stopped && n.pendingSnap == nil && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		var msgs []ApplyMsg
		if n.pendingSnap != nil {
			s := *n.pendingSnap
			n.pendingSnap = nil
			if s.LastIndex > n.lastApplied {
				n.lastApplied = s.LastIndex
				msgs = append(msgs, ApplyMsg{SnapshotValid: true, Snapshot: s})
			}
		} else {
			start := n.lastApplied + 1
			if start <= n.snapIndex() {
				start = n.snapIndex() + 1
			}
			for i := start; i <= n.commitIndex; i++ {
				e := n.log[i-n.snapIndex()]
				msgs = append(msgs, ApplyMsg{CommandValid: true, Index: e.Index, Term: e.Term, Type: e.Type, Command: e.Data})
			}
			n.lastApplied = n.commitIndex
		}
		n.mu.Unlock()
		for _, m := range msgs {
			select {
			case n.cfg.ApplyCh <- m:
			case <-n.stopCh:
				return
			}
		}
	}
}

// Snapshot is called by the state machine after it has applied index and
// serialized itself; the log prefix up to index is discarded.
func (n *Node) Snapshot(index uint64, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.snapIndex() || index > n.lastApplied || index > n.lastIndex() {
		return
	}
	term, _ := n.termAt(index)
	conf, _ := n.confAt(index)
	n.log = append([]Entry{{Index: index, Term: term}}, n.log[index-n.snapIndex()+1:]...)
	n.snapConf = conf
	n.snapshot = Snapshot{LastIndex: index, LastTerm: term, Config: conf, Data: append([]byte(nil), data...)}
	n.saveSnapshot()
	if n.confIndex < index {
		n.confIndex = index
	}
}

// saveSnapshot persists n.snapshot and rewrites the WAL with the remaining
// log (including any not-yet-flushed entries). Caller holds mu.
func (n *Node) saveSnapshot() {
	n.logGen.Add(1)
	n.persistMu.Lock()
	err := n.cfg.Storage.SaveSnapshot(n.snapshot, cloneEntries(n.log[1:]))
	n.persistMu.Unlock()
	if err != nil {
		panic("raft: cannot persist snapshot: " + err.Error())
	}
	n.persistedIndex = n.lastIndex()
}

// LogSize returns the number of entries held after the snapshot.
func (n *Node) LogSize() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.log) - 1
}

// ---------------------------------------------------------------------------
// linearizable reads (Raft thesis §6.4, ReadIndex)
// ---------------------------------------------------------------------------

// ReadIndex returns a log index such that once the state machine has applied
// it, a read from local state is linearizable. It confirms leadership with a
// round of heartbeats to a majority, so no log write or fsync is needed.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	// The leader must have committed an entry in its own term first.
	for {
		if t, _ := n.termAt(n.commitIndex); t == n.term {
			break
		}
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ErrTimeout
		case <-time.After(5 * time.Millisecond):
		}
		n.mu.Lock()
		if n.role != Leader {
			n.mu.Unlock()
			return 0, ErrNotLeader
		}
	}
	readIdx := n.commitIndex
	term := n.term
	n.readSeq++
	seq := n.readSeq
	got, need := 0, n.quorum()
	if n.selfVoter {
		got = 1
	}
	if got >= need {
		n.mu.Unlock()
		return readIdx, nil
	}
	type hb struct {
		peer string
		args *AppendEntriesArgs
	}
	var hbs []hb
	for _, p := range n.voterPeers {
		prev := n.nextIndex[p] - 1
		if prev < n.snapIndex() {
			prev = n.snapIndex()
		}
		pt, _ := n.termAt(prev)
		hbs = append(hbs, hb{p, &AppendEntriesArgs{Term: term, LeaderID: n.id, PrevLogIndex: prev, PrevLogTerm: pt, LeaderCommit: n.commitIndex, ReadCtx: seq}})
	}
	n.mu.Unlock()

	acks := make(chan bool, len(hbs))
	for _, h := range hbs {
		go func(h hb) {
			c, cancel := context.WithTimeout(ctx, n.cfg.ElectionTimeout)
			defer cancel()
			reply, err := n.cfg.Transport.AppendEntries(c, h.peer, h.args)
			if err != nil {
				acks <- false
				return
			}
			if reply.Term > term {
				n.mu.Lock()
				n.becomeFollower(reply.Term, "")
				n.mu.Unlock()
				acks <- false
				return
			}
			// Any reply in our term (even a log-mismatch rejection)
			// acknowledges that we are still the leader.
			acks <- reply.Term == term
		}(h)
	}
	for i := 0; i < len(hbs); i++ {
		select {
		case ok := <-acks:
			if ok {
				got++
			}
		case <-ctx.Done():
			return 0, ErrTimeout
		}
		if got >= need {
			n.mu.Lock()
			still := n.role == Leader && n.term == term
			n.mu.Unlock()
			if !still {
				return 0, ErrNotLeader
			}
			return readIdx, nil
		}
	}
	return 0, ErrNotLeader
}

// ---------------------------------------------------------------------------
// introspection
// ---------------------------------------------------------------------------

func (n *Node) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term, n.role == Leader
}

func (n *Node) Leader() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leader
}

func (n *Node) ID() string { return n.id }

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := Status{
		ID: n.id, Role: n.role.String(), Term: n.term, Leader: n.leader, VotedFor: n.votedFor,
		CommitIndex: n.commitIndex, AppliedIndex: n.lastApplied, LastLogIndex: n.lastIndex(),
		SnapshotIndex: n.snapIndex(),
		Voters:        append([]string(nil), n.conf.Voters...),
		Learners:      append([]string(nil), n.conf.Learners...),
		ConfigIndex:   n.confIndex, ConfigPending: n.confIndex > n.commitIndex,
		Elections: n.elections.Load(), LeaderChanges: n.leaderChanges.Load(),
		TransferElections: n.transferVotes.Load(),
	}
	if n.transfer != nil {
		s.TransferTarget = n.transfer.target
	}
	s.Peers = append(append([]string(nil), s.Voters...), s.Learners...)
	if n.role == Leader {
		s.MatchIndex = map[string]uint64{n.id: n.lastIndex()}
		for p := range n.repls {
			s.MatchIndex[p] = n.matchIndex[p]
		}
	}
	return s
}

// Counters exposes monotonic counters for metrics.
func (n *Node) Counters() (elections, leaderChanges, proposals, appends, snapshots uint64) {
	return n.elections.Load(), n.leaderChanges.Load(), n.proposals.Load(), n.appendsSent.Load(), n.snapshotsSent.Load()
}
