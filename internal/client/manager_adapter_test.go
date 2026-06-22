package client

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/chiranthan/distributed-kv-store/internal/cluster"
)

// managerBackedNode adapts a *cluster.Manager (Phase 3) into a NodeClient,
// for in-process testing of the client SDK's retry/failover logic. This
// mirrors exactly how internal/network's real gRPC client (Phase 5) will
// adapt actual RPC calls into the same NodeClient interface -- the SDK code
// in client.go is identical either way; only this adapter changes.
//
// killed, once set via Kill(), makes every call return a plain
// (non-redirect) error -- simulating a crashed or network-partitioned node
// that simply doesn't respond, as opposed to one that responds but says
// "not leader". This distinction matters for testing: a real RedirectError
// lets the client jump straight to the hinted leader, while an unreachable
// node forces the client to fall back to round-robin probing.
type managerBackedNode struct {
	id      string
	manager *cluster.Manager
	killed  atomic.Bool
}

func newManagerBackedNode(id string, manager *cluster.Manager) *managerBackedNode {
	return &managerBackedNode{id: id, manager: manager}
}

// Kill simulates this node crashing or becoming network-partitioned.
func (m *managerBackedNode) Kill() {
	m.killed.Store(true)
}

func (m *managerBackedNode) checkKilled() error {
	if m.killed.Load() {
		return fmt.Errorf("node %s: connection refused (simulated failure)", m.id)
	}
	return nil
}

func (m *managerBackedNode) Put(ctx context.Context, key, value string) error {
	if err := m.checkKilled(); err != nil {
		return err
	}
	return convertManagerErr(m.manager.Put(key, value))
}

func (m *managerBackedNode) Get(ctx context.Context, key string) (string, bool, error) {
	if err := m.checkKilled(); err != nil {
		return "", false, err
	}
	v, found, err := m.manager.Get(key)
	return v, found, convertManagerErr(err)
}

func (m *managerBackedNode) Delete(ctx context.Context, key string) error {
	if err := m.checkKilled(); err != nil {
		return err
	}
	return convertManagerErr(m.manager.Delete(key))
}

// convertManagerErr translates cluster.Manager's NotLeaderError into the
// client package's RedirectError, so the SDK's failover logic -- which only
// knows about *client.RedirectError -- can act on it.
func convertManagerErr(err error) error {
	if err == nil {
		return nil
	}
	var nle *cluster.NotLeaderError
	if errors.As(err, &nle) {
		return &RedirectError{LeaderHint: nle.LeaderHint}
	}
	return err
}
