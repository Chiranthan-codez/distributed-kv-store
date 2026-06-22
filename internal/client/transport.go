package client

import (
	"context"
	"fmt"
)

// NodeClient is a single connection to one cluster node. internal/network's
// gRPC implementation (Phase 5) satisfies this interface over real sockets;
// tests satisfy it with an in-process fake wrapping a cluster.Manager
// directly. The retry/failover logic in client.go is written entirely
// against this interface and knows nothing about gRPC, sockets, or
// addresses — exactly the same separation of concerns as raft.Transport in
// Phase 1.
type NodeClient interface {
	Put(ctx context.Context, key, value string) error
	Get(ctx context.Context, key string) (value string, found bool, err error)
	Delete(ctx context.Context, key string) error
}

// RedirectError is returned by a NodeClient when the node it's talking to
// isn't the leader. LeaderHint, if non-empty, is the best-known current
// leader's node ID — the Client uses it to jump straight there on retry
// instead of round-robining blindly through the rest of the cluster.
type RedirectError struct {
	LeaderHint string
}

func (e *RedirectError) Error() string {
	if e.LeaderHint == "" {
		return "not leader; no leader hint available"
	}
	return fmt.Sprintf("not leader; redirect to %q", e.LeaderHint)
}

// DialFunc constructs a NodeClient for a given node id/address. Passed in
// by whoever constructs a Client so the SDK itself stays decoupled from the
// transport's connection-establishment details.
type DialFunc func(id, address string) (NodeClient, error)
