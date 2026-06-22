package client

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/chiranthan/distributed-kv-store/internal/cluster"
	"github.com/chiranthan/distributed-kv-store/internal/raft"
	"github.com/chiranthan/distributed-kv-store/internal/storage"
)

// --- Test cluster plumbing (same pattern as internal/cluster's own tests:
// duplicated rather than imported because these are unexported test-only
// helpers in another package).

type fakeStorage struct {
	mu    sync.Mutex
	state raft.PersistentState
}

func (f *fakeStorage) Save(s raft.PersistentState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state = s
	return nil
}

func (f *fakeStorage) Load() (raft.PersistentState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, nil
}

type quietLogger struct{}

func (quietLogger) Infof(format string, args ...interface{}) {}
func (quietLogger) Warnf(format string, args ...interface{}) {}

type sharedRouter struct {
	nodes map[string]*raft.Node
}

type perNodeTransport struct {
	shared *sharedRouter
}

func (p *perNodeTransport) SendRequestVote(ctx context.Context, peerID string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	peer, ok := p.shared.nodes[peerID]
	if !ok {
		return nil, errPeerUnknown(peerID)
	}
	return peer.HandleRequestVote(args), nil
}

func (p *perNodeTransport) SendAppendEntries(ctx context.Context, peerID string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	peer, ok := p.shared.nodes[peerID]
	if !ok {
		return nil, errPeerUnknown(peerID)
	}
	return peer.HandleAppendEntries(args), nil
}

type peerUnknownError string

func (e peerUnknownError) Error() string { return "unknown peer: " + string(e) }
func errPeerUnknown(id string) error     { return peerUnknownError(id) }

type testCluster struct {
	raftNodes map[string]*raft.Node
	managers  map[string]*cluster.Manager
	wrappers  map[string]*managerBackedNode
}

func buildTestClusterWithClient(t *testing.T) (*testCluster, *Client) {
	t.Helper()
	ids := []string{"node1", "node2", "node3"}
	nodeMap := make(map[string]*raft.Node)
	router := &sharedRouter{nodes: nodeMap}

	tc := &testCluster{
		raftNodes: make(map[string]*raft.Node),
		managers:  make(map[string]*cluster.Manager),
		wrappers:  make(map[string]*managerBackedNode),
	}

	peerAddrs := map[string]string{}
	for _, id := range ids {
		peerAddrs[id] = "n/a" // address is meaningless here; routing is by id
	}

	for _, id := range ids {
		peers := map[string]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = "n/a"
			}
		}
		cfg := raft.DefaultConfig(id, peers)
		node, err := raft.NewNode(cfg, &fakeStorage{}, &perNodeTransport{shared: router}, quietLogger{})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		nodeMap[id] = node
		tc.raftNodes[id] = node

		kv := storage.NewKVStore()
		mgr := cluster.NewManager(node, kv, quietLogger{})
		tc.managers[id] = mgr
		tc.wrappers[id] = newManagerBackedNode(id, mgr)
	}

	for _, n := range tc.raftNodes {
		n.Start()
	}

	dial := func(id, address string) (NodeClient, error) {
		return tc.wrappers[id], nil
	}
	c, err := NewClient(peerAddrs, dial)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return tc, c
}

func (tc *testCluster) stopAll() {
	for _, m := range tc.managers {
		m.Stop()
	}
	for _, n := range tc.raftNodes {
		n.Stop()
	}
}

// currentLeaderID polls the real Raft state directly (not through the
// client) so tests can independently verify what the client SHOULD
// discover, rather than the client just trivially agreeing with itself.
func currentLeaderID(t *testing.T, tc *testCluster, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []string
		for id, n := range tc.raftNodes {
			if state, _ := n.State(); state == raft.Leader {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader elected within deadline")
	return ""
}

func TestClient_PutGetWithoutKnowingLeaderInAdvance(t *testing.T) {
	tc, c := buildTestClusterWithClient(t)
	defer tc.stopAll()

	currentLeaderID(t, tc, 2*time.Second) // just ensure a leader exists

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// The client starts with zero knowledge of which node is leader — this
	// is exactly the scenario the failover logic exists for.
	if err := c.Put(ctx, "user1", "John"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	value, found, err := c.Get(ctx, "user1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !found || value != "John" {
		t.Fatalf("Get(user1) = (%q, %v), want (John, true)", value, found)
	}
}

// TestClient_RedirectsWhenInitialGuessIsAFollower forces the client's
// internal "known leader" guess to point at a follower, then verifies a
// single Put call still succeeds — it must follow the RedirectError's
// LeaderHint to the real leader within the SAME call, with no manual
// intervention.
func TestClient_RedirectsWhenInitialGuessIsAFollower(t *testing.T) {
	tc, c := buildTestClusterWithClient(t)
	defer tc.stopAll()

	leaderID := currentLeaderID(t, tc, 2*time.Second)

	var followerID string
	for id := range tc.raftNodes {
		if id != leaderID {
			followerID = id
			break
		}
	}

	// Poison the client's cache with a wrong guess.
	c.mu.Lock()
	c.knownLeader = followerID
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Put(ctx, "k", "v"); err != nil {
		t.Fatalf("Put should have transparently redirected to the real leader, got error: %v", err)
	}

	c.mu.Lock()
	gotLeader := c.knownLeader
	c.mu.Unlock()
	if gotLeader != leaderID {
		t.Fatalf("after redirect, client's knownLeader = %q, want %q", gotLeader, leaderID)
	}
}

// TestClient_FailsOverWhenLeaderCrashes is the headline scenario: the
// client successfully writes through the original leader, that leader is
// then killed outright (simulating a crash — no response at all, not even
// a polite "not leader"), a new leader is elected among the survivors, and
// the client's NEXT call must discover and succeed against the new leader
// without any manual reconfiguration.
func TestClient_FailsOverWhenLeaderCrashes(t *testing.T) {
	tc, c := buildTestClusterWithClient(t)
	defer tc.stopAll()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	originalLeaderID := currentLeaderID(t, tc, 2*time.Second)
	if err := c.Put(ctx, "before-crash", "1"); err != nil {
		t.Fatalf("initial Put failed: %v", err)
	}

	// Simulate a hard crash: the node stops responding entirely.
	tc.wrappers[originalLeaderID].Kill()
	tc.managers[originalLeaderID].Stop()
	tc.raftNodes[originalLeaderID].Stop()

	// Wait for the SURVIVING nodes to elect a new leader among themselves.
	deadline := time.Now().Add(3 * time.Second)
	var newLeaderID string
	for time.Now().Before(deadline) {
		var leaders []string
		for id, n := range tc.raftNodes {
			if id == originalLeaderID {
				continue
			}
			if state, _ := n.State(); state == raft.Leader {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			newLeaderID = leaders[0]
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeaderID == "" {
		t.Fatal("no new leader elected among survivors after crash")
	}

	// The client still thinks the dead node is leader. This call must
	// detect the failure and fail over on its own.
	putCtx, putCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer putCancel()
	if err := c.Put(putCtx, "after-crash", "2"); err != nil {
		t.Fatalf("Put after leader crash should have failed over automatically, got error: %v", err)
	}

	getCtx, getCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer getCancel()
	value, found, err := c.Get(getCtx, "after-crash")
	if err != nil {
		t.Fatalf("Get after failover: %v", err)
	}
	if !found || value != "2" {
		t.Fatalf("Get(after-crash) = (%q, %v), want (2, true)", value, found)
	}
}
