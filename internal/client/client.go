package client

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// retryBackoff is how long the client waits between probe attempts when it
// has no leader hint to act on (i.e. it's guessing). Kept short — this is a
// local-cluster client, not a WAN-tolerant one — but non-zero so a client
// hammering an entire down cluster doesn't spin a CPU core.
const retryBackoff = 30 * time.Millisecond

// Client is the distributed KV store's client SDK. It holds one NodeClient
// per cluster member and transparently discovers and follows the current
// leader: every request tries the best-known leader first, and on a
// rejection (RedirectError with a hint, or a node simply being unreachable)
// automatically retries against a better target — up to a bounded number of
// attempts — before giving up.
//
// Example:
//
//	client.Put(ctx, "user1", "John")
//	value, found, err := client.Get(ctx, "user1")
type Client struct {
	mu          sync.Mutex
	conns       map[string]NodeClient // node id -> connection
	ids         []string              // stable sorted order, for round-robin probing
	knownLeader string                // best guess; "" means "no idea, probe"
	rrCursor    int                   // round-robin position when probing blind
	maxAttempts int
}

// NewClient dials every peer in `peers` (id -> address) using `dial` and
// returns a ready-to-use Client. If any dial fails, NewClient returns an
// error immediately — a client that can't even establish connections has
// no fallback path worth limping along with.
func NewClient(peers map[string]string, dial DialFunc) (*Client, error) {
	if len(peers) == 0 {
		return nil, errors.New("client: no peers provided")
	}
	conns := make(map[string]NodeClient, len(peers))
	ids := make([]string, 0, len(peers))
	for id, addr := range peers {
		conn, err := dial(id, addr)
		if err != nil {
			return nil, fmt.Errorf("client: dial %s (%s): %w", id, addr, err)
		}
		conns[id] = conn
		ids = append(ids, id)
	}
	sort.Strings(ids) // deterministic round-robin order, not load-bearing for correctness

	return &Client{
		conns: conns,
		ids:   ids,
		// Generous bound: enough rounds to try every node a couple of times
		// even with zero useful hints, while still terminating in bounded
		// time against a cluster that's genuinely down.
		maxAttempts: len(ids)*3 + 1,
	}, nil
}

// Put replicates a key/value write through the cluster, automatically
// finding and retrying against the leader as needed.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.execute(ctx, func(conn NodeClient) (interface{}, error) {
		return nil, conn.Put(ctx, key, value)
	})
	return err
}

// Delete removes a key through the cluster, with the same retry/failover
// behavior as Put.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.execute(ctx, func(conn NodeClient) (interface{}, error) {
		return nil, conn.Delete(ctx, key)
	})
	return err
}

// Get reads a key. Like Put/Delete, it's retried against the current
// leader; reads are only ever served by the leader in this design (see
// the consistency note in storage/command.go), so the same failover logic
// applies uniformly to all three operations.
type getResult struct {
	value string
	found bool
}

func (c *Client) Get(ctx context.Context, key string) (value string, found bool, err error) {
	raw, err := c.execute(ctx, func(conn NodeClient) (interface{}, error) {
		v, f, err := conn.Get(ctx, key)
		return getResult{value: v, found: f}, err
	})
	if err != nil {
		return "", false, err
	}
	res := raw.(getResult)
	return res.value, res.found, nil
}

// execute is the shared retry engine behind Put/Get/Delete. It picks a
// target (best-known leader, or a round-robin guess if there isn't one),
// runs op against it, and on failure either jumps straight to a hinted
// leader (no backoff needed — that's a confident signal, not a guess) or
// clears its guess and tries a different node after a short backoff.
//
// (Go methods can't declare their own type parameters — only the receiver
// type can be generic — so this returns `interface{}` rather than a generic
// T; Get does the one necessary type assertion on the way out.)
func (c *Client) execute(ctx context.Context, op func(conn NodeClient) (interface{}, error)) (interface{}, error) {
	var lastErr error

	for attempt := 0; attempt < c.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		id, conn := c.pickTarget()
		result, err := op(conn)
		if err == nil {
			c.mu.Lock()
			c.knownLeader = id // this node just proved it's the leader
			c.mu.Unlock()
			return result, nil
		}
		lastErr = err

		var redirect *RedirectError
		if errors.As(err, &redirect) && redirect.LeaderHint != "" {
			if _, known := c.conns[redirect.LeaderHint]; known {
				c.mu.Lock()
				c.knownLeader = redirect.LeaderHint
				c.mu.Unlock()
				continue // retry immediately against the hinted leader, no backoff
			}
		}

		// No usable hint (node unreachable, or redirect with an unknown/
		// empty hint): our guess was wrong, clear it and probe elsewhere.
		c.mu.Lock()
		c.knownLeader = ""
		c.mu.Unlock()

		select {
		case <-time.After(retryBackoff):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return nil, fmt.Errorf("client: exhausted %d attempts, last error: %w", c.maxAttempts, lastErr)
}

// pickTarget returns the best-known leader if we have one, otherwise the
// next node in round-robin order — a deliberately simple strategy that's
// good enough for a 3-5 node local cluster and keeps failover behavior easy
// to reason about and test.
func (c *Client) pickTarget() (id string, conn NodeClient) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.knownLeader != "" {
		return c.knownLeader, c.conns[c.knownLeader]
	}
	id = c.ids[c.rrCursor%len(c.ids)]
	c.rrCursor++
	return id, c.conns[id]
}
