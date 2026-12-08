package raft_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bever209/quorum/memnet"
	"github.com/bever209/quorum/raft"
)

// cluster is a test harness: n nodes on a memnet network, each with a tiny
// state machine that records applied commands so tests can check agreement.
type cluster struct {
	t        *testing.T
	net      *memnet.Network
	ids      []string // every node ever started, including removed ones
	initial  []string // bootstrap voters
	joined   map[string]bool
	nodes    map[string]*raft.Node
	storages map[string]*raft.MemoryStorage
	stops    map[string]chan struct{}

	mu      sync.Mutex
	applied map[string]map[uint64][]byte // node -> index -> command
	maxIdx  map[string]uint64
	errs    []string

	snapEvery int // if > 0, nodes snapshot every snapEvery applied entries
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: memnet.New(),
		nodes: map[string]*raft.Node{}, storages: map[string]*raft.MemoryStorage{}, stops: map[string]chan struct{}{},
		applied: map[string]map[uint64][]byte{}, maxIdx: map[string]uint64{}, joined: map[string]bool{},
	}
	for i := 0; i < n; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i+1))
	}
	c.initial = append([]string(nil), c.ids...)
	for _, id := range c.ids {
		c.storages[id] = raft.NewMemoryStorage()
		c.start(id)
	}
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) start(id string) {
	applyCh := make(chan raft.ApplyMsg, 256)
	c.mu.Lock()
	join := c.joined[id]
	c.mu.Unlock()
	node, err := raft.NewNode(raft.Config{
		ID: id, Peers: c.initial, Join: join,
		ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
		Storage: c.storages[id], Transport: c.net.Transport(id), ApplyCh: applyCh,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = node
	c.applied[id] = map[uint64][]byte{}
	c.maxIdx[id] = 0
	stop := make(chan struct{})
	c.stops[id] = stop
	c.mu.Unlock()
	c.net.Register(id, node)
	go c.consume(id, node, applyCh, stop)
}

func (c *cluster) consume(id string, node *raft.Node, ch chan raft.ApplyMsg, stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case m := <-ch:
			c.mu.Lock()
			if m.SnapshotValid {
				// The snapshot data is our encoded applied map.
				c.applied[id] = decodeSnap(m.Snapshot.Data)
				c.maxIdx[id] = m.Snapshot.LastIndex
				c.mu.Unlock()
				continue
			}
			if m.Index != c.maxIdx[id]+1 {
				c.errs = append(c.errs, fmt.Sprintf("%s applied index %d after %d", id, m.Index, c.maxIdx[id]))
			}
			c.maxIdx[id] = m.Index
			if m.Type == raft.EntryCommand {
				c.applied[id][m.Index] = m.Command
				// Check against every other node that applied this index.
				for other, log := range c.applied {
					if other == id {
						continue
					}
					if v, ok := log[m.Index]; ok && !bytes.Equal(v, m.Command) {
						c.errs = append(c.errs, fmt.Sprintf("index %d: %s has %q, %s has %q", m.Index, id, m.Command, other, v))
					}
				}
			}
			snap := c.snapEvery > 0 && m.Index%uint64(c.snapEvery) == 0
			var data []byte
			if snap {
				data = encodeSnap(c.applied[id])
			}
			c.mu.Unlock()
			if snap {
				node.Snapshot(m.Index, data)
			}
		}
	}
}

func encodeSnap(m map[uint64][]byte) []byte {
	var b bytes.Buffer
	for k, v := range m {
		binary.Write(&b, binary.BigEndian, k)
		binary.Write(&b, binary.BigEndian, uint32(len(v)))
		b.Write(v)
	}
	return b.Bytes()
}

func decodeSnap(data []byte) map[uint64][]byte {
	out := map[uint64][]byte{}
	r := bytes.NewReader(data)
	for r.Len() > 0 {
		var k uint64
		var l uint32
		binary.Read(r, binary.BigEndian, &k)
		binary.Read(r, binary.BigEndian, &l)
		v := make([]byte, l)
		r.Read(v)
		out[k] = v
	}
	return out
}

func (c *cluster) crash(id string) {
	c.net.Register(id, nil)
	c.mu.Lock()
	node := c.nodes[id]
	stop := c.stops[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if node != nil {
		node.Stop()
		close(stop)
	}
}

func (c *cluster) restart(id string) {
	c.crash(id)
	c.start(id)
}

// addNode starts a brand-new node in join mode (outside the configuration).
// It does not add it to the cluster; see addServer.
func (c *cluster) addNode(id string) {
	c.mu.Lock()
	c.ids = append(c.ids, id)
	c.joined[id] = true
	c.storages[id] = raft.NewMemoryStorage()
	c.mu.Unlock()
	c.start(id)
}

func (c *cluster) shutdown() {
	for _, id := range c.ids {
		c.crash(id)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.errs {
		c.t.Error(e)
	}
}

// leader waits until exactly one live, connected node claims leadership in
// the highest term and returns it.
func (c *cluster) leader(among ...string) string {
	c.t.Helper()
	if len(among) == 0 {
		among = c.ids
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leaders := map[uint64][]string{}
		var top uint64
		c.mu.Lock()
		for _, id := range among {
			if n := c.nodes[id]; n != nil {
				if term, ok := n.State(); ok {
					leaders[term] = append(leaders[term], id)
					if term > top {
						top = term
					}
				}
			}
		}
		c.mu.Unlock()
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
		}
		if ls := leaders[top]; len(ls) == 1 {
			return ls[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no leader elected among %v", among)
	return ""
}

// one proposes cmd until `expected` nodes have applied it, retrying on new
// leaders. It returns the index.
func (c *cluster) one(cmd []byte, expected int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		var nodes []*raft.Node
		for _, id := range c.ids {
			if n := c.nodes[id]; n != nil {
				nodes = append(nodes, n)
			}
		}
		c.mu.Unlock()
		for _, n := range nodes {
			idx, _, err := n.Propose(cmd)
			if err != nil {
				continue
			}
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				if got := c.countApplied(idx, cmd); got >= expected {
					return idx
				}
				time.Sleep(10 * time.Millisecond)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("command %q never reached %d nodes", cmd, expected)
	return 0
}

func (c *cluster) countApplied(idx uint64, cmd []byte) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for id := range c.nodes {
		if v, ok := c.applied[id][idx]; ok && bytes.Equal(v, cmd) {
			n++
		}
	}
	return n
}

func (c *cluster) node(id string) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func others(ids []string, except ...string) []string {
	var out []string
outer:
	for _, id := range ids {
		for _, e := range except {
			if id == e {
				continue outer
			}
		}
		out = append(out, id)
	}
	return out
}
