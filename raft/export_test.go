package raft

// ForceElection makes n start an ordinary election now, skipping pre-vote.
// Tests use it to play a server that got past pre-vote (or does not run
// it), to check that leader stickiness still protects a healthy leader.
func (n *Node) ForceElection() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.startElection(false)
}
