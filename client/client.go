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
	c := &Client{id: hex.EncodeToString(b), clients: map[string]api.KVClient{}, AttemptTimeout: time.Second}
	for id, addr := range addrs {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.clients[id] = api.NewKVClient(conn)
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
			actx, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
			hint, err := fn(actx, c.clients[id])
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
