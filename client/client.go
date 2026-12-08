// Package client is a Go client for Quorum. It finds the leader, follows
// redirects, and retries through leader changes. Writes carry a stable
// (client id, sequence) pair, so a retry can never be applied twice.
package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/bever209/quorum/api"
)

type Client struct {
	id      string
	seq     atomic.Uint64
	ids     []string
	clients map[string]api.KVClient
	admins  map[string]api.AdminClient
	conns   []*grpc.ClientConn

	mu     sync.Mutex
	leader string

	// AttemptTimeout bounds each RPC attempt (default 1s).
	AttemptTimeout time.Duration
}

// New connects to every node; addrs maps node id -> gRPC address.
func New(addrs map[string]string) (*Client, error) {
	b := make([]byte, 8)
	rand.Read(b)
	c := &Client{id: hex.EncodeToString(b), clients: map[string]api.KVClient{}, admins: map[string]api.AdminClient{}, AttemptTimeout: time.Second}
	for id, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.clients[id] = api.NewKVClient(conn)
		c.admins[id] = api.NewAdminClient(conn)
		c.ids = append(c.ids, id)
	}
	return c, nil
}

func (c *Client) Close() {
	for _, conn := range c.conns {
		conn.Close()
	}
}

func (c *Client) ID() string { return c.id }

// candidates returns the believed leader first, then everyone else.
func (c *Client) candidates() []string {
	c.mu.Lock()
	l := c.leader
	c.mu.Unlock()
	out := make([]string, 0, len(c.ids))
	if l != "" {
		out = append(out, l)
	}
	for _, id := range c.ids {
		if id != l {
			out = append(out, id)
		}
	}
	return out
}

func (c *Client) setLeader(id string) {
	c.mu.Lock()
	c.leader = id
	c.mu.Unlock()
}

// do runs fn against nodes until one accepts as leader or ctx expires. Each
// sweep tries the believed leader first, follows a redirect at most once per
// node, and skips nodes that already failed in this sweep (a follower that
// has not noticed the leader died will keep pointing at it).
func (c *Client) do(ctx context.Context, fn func(ctx context.Context, kv api.KVClient) (hint string, err error)) error {
	return c.doWith(ctx, c.AttemptTimeout, func(ctx context.Context, id string) (string, error) { return fn(ctx, c.clients[id]) })
}

// doWith is do with an explicit per-attempt timeout and a node id callback.
func (c *Client) doWith(ctx context.Context, attempt time.Duration, fn func(ctx context.Context, id string) (hint string, err error)) error {
	backoff := 5 * time.Millisecond
	for {
		tried := map[string]bool{}
		queue := c.candidates()
		for len(queue) > 0 {
			id := queue[0]
			queue = queue[1:]
			if tried[id] {
				continue
			}
			tried[id] = true
			actx, cancel := context.WithTimeout(ctx, attempt)
			hint, err := fn(actx, id)
			cancel()
			if err == nil && hint == "" {
				c.setLeader(id)
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if hint != "" && hint != unknownLeader && !tried[hint] {
				if _, ok := c.clients[hint]; ok {
					queue = append([]string{hint}, queue...)
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 40*time.Millisecond {
			backoff *= 2
		}
	}
}

// notLeader marks a redirect; an empty hint still means "try someone else".
func notLeader(hint string) string {
	if hint == "" {
		return unknownLeader
	}
	return hint
}

const unknownLeader = "?"

var ErrCASFailed = errors.New("client: compare-and-swap precondition failed")

func (c *Client) Get(ctx context.Context, key string) (value string, found bool, err error) {
	err = c.do(ctx, func(ctx context.Context, kv api.KVClient) (string, error) {
		r, err := kv.Get(ctx, &api.GetRequest{Key: key})
		if err != nil {
			return "", err
		}
		if r.NotLeader {
			return notLeader(r.LeaderHint), nil
		}
		value, found = r.Value, r.Found
		return "", nil
	})
	return
}

func (c *Client) write(ctx context.Context, call func(ctx context.Context, kv api.KVClient, ci *api.ClientInfo) (*api.WriteResponse, error)) (*api.WriteResponse, error) {
	ci := &api.ClientInfo{ClientId: c.id, Seq: c.seq.Add(1)}
	var out *api.WriteResponse
	err := c.do(ctx, func(ctx context.Context, kv api.KVClient) (string, error) {
		r, err := call(ctx, kv, ci)
		if err != nil {
			return "", err
		}
		if r.NotLeader {
			return notLeader(r.LeaderHint), nil
		}
		out = r
		return "", nil
	})
	return out, err
}

func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.write(ctx, func(ctx context.Context, kv api.KVClient, ci *api.ClientInfo) (*api.WriteResponse, error) {
		return kv.Put(ctx, &api.PutRequest{Key: key, Value: value, Client: ci})
	})
	return err
}

func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.write(ctx, func(ctx context.Context, kv api.KVClient, ci *api.ClientInfo) (*api.WriteResponse, error) {
		return kv.Delete(ctx, &api.DeleteRequest{Key: key, Client: ci})
	})
	return err
}

// CompareAndSwap sets key to value if its current value is expected (or if
// it is missing, when expectMissing is set).
func (c *Client) CompareAndSwap(ctx context.Context, key, expected string, expectMissing bool, value string) error {
	r, err := c.write(ctx, func(ctx context.Context, kv api.KVClient, ci *api.ClientInfo) (*api.WriteResponse, error) {
		return kv.CompareAndSwap(ctx, &api.CASRequest{Key: key, Expected: expected, ExpectMissing: expectMissing, Value: value, Client: ci})
	})
	if err != nil {
		return err
	}
	if !r.Ok {
		return ErrCASFailed
	}
	return nil
}

// Status returns the JSON status of one node.
func (c *Client) Status(ctx context.Context, id string) (string, error) {
	kv, ok := c.clients[id]
	if !ok {
		return "", errors.New("unknown node " + id)
	}
	r, err := kv.Status(ctx, &api.StatusRequest{})
	if err != nil {
		return "", err
	}
	return r.Json, nil
}

// Member is one server in the cluster configuration.
type Member struct {
	ID    string
	Addr  string
	Voter bool // false: a learner that is still catching up
}

// Membership is the leader's view of the configuration.
type Membership struct {
	Leader      string
	Members     []Member
	ConfigIndex uint64
	Committed   bool
}

// ErrAdmin wraps an error the leader returned for a membership request.
type ErrAdmin struct{ Msg string }

func (e *ErrAdmin) Error() string { return "leader refused: " + e.Msg }

func (c *Client) admin(ctx context.Context, call func(ctx context.Context, a api.AdminClient) (*api.MembershipResponse, error)) (*Membership, error) {
	var out *api.MembershipResponse
	// Adding a server waits for it to catch up, so each attempt may take as
	// long as the caller allows.
	attempt := c.AttemptTimeout
	if dl, ok := ctx.Deadline(); ok {
		attempt = time.Until(dl)
	}
	err := c.doWith(ctx, attempt, func(ctx context.Context, id string) (string, error) {
		r, err := call(ctx, c.admins[id])
		if err != nil {
			return "", err
		}
		if r.NotLeader {
			return notLeader(r.LeaderHint), nil
		}
		out = r
		return "", nil
	})
	if err != nil {
		return nil, err
	}
	m := &Membership{Leader: out.LeaderId, ConfigIndex: out.ConfigIndex, Committed: out.Committed}
	for _, x := range out.Members {
		m.Members = append(m.Members, Member{ID: x.Id, Addr: x.Addr, Voter: x.Voter})
	}
	if out.Error != "" {
		return m, &ErrAdmin{Msg: out.Error}
	}
	return m, nil
}

// AddServer adds a node: it joins as a learner and is promoted to voter
// once caught up. The call returns when the promotion has committed.
func (c *Client) AddServer(ctx context.Context, id, addr string) (*Membership, error) {
	return c.admin(ctx, func(ctx context.Context, a api.AdminClient) (*api.MembershipResponse, error) {
		return a.AddServer(ctx, &api.AddServerRequest{Id: id, Addr: addr})
	})
}

// RemoveServer removes a node (which may be the leader).
func (c *Client) RemoveServer(ctx context.Context, id string) (*Membership, error) {
	return c.admin(ctx, func(ctx context.Context, a api.AdminClient) (*api.MembershipResponse, error) {
		return a.RemoveServer(ctx, &api.RemoveServerRequest{Id: id})
	})
}

// Members returns the leader's current configuration.
func (c *Client) Members(ctx context.Context) (*Membership, error) {
	return c.admin(ctx, func(ctx context.Context, a api.AdminClient) (*api.MembershipResponse, error) {
		return a.Members(ctx, &api.MembersRequest{})
	})
}

// TransferLeadership asks the leader to hand leadership to id, or to the
// most caught-up voter if id is empty. It returns the node chosen. The call
// returns once the old leader has stepped down, or with an error if the
// transfer could not start or timed out (the old leader then keeps leading).
func (c *Client) TransferLeadership(ctx context.Context, id string) (string, error) {
	var out *api.TransferResponse
	err := c.doWith(ctx, c.AttemptTimeout, func(ctx context.Context, node string) (string, error) {
		r, err := c.admins[node].TransferLeadership(ctx, &api.TransferRequest{Id: id})
		if err != nil {
			return "", err
		}
		if r.NotLeader {
			return notLeader(r.LeaderHint), nil
		}
		out = r
		return "", nil
	})
	if err != nil {
		return "", err
	}
	if out.Error != "" {
		return out.Target, &ErrAdmin{Msg: out.Error}
	}
	c.setLeader(out.Target)
	return out.Target, nil
}
