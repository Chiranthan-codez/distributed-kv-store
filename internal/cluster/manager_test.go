package cluster

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
	"github.com/chiranthan/distributed-kv-store/internal/storage"
)

// --- Minimal in-process fakes, mirroring internal/raft's own test fakes.
// Duplicated rather than imported because raft's fakes are unexported
// test-only types; re-implementing the handful of lines here keeps this
// package's tests self-contained.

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

// sharedRouter holds the map every node's transport routes RPCs through.
type sharedRouter struct {
	nodes map[string]*raft.Node
}

// perNodeTransport implements raft.Transport, routing RPCs in-process
// (no sockets) to whichever node the call targets.
type perNodeTransport struct {
	shared *sharedRouter
	fromID string
}

func (p *perNodeTransport) SendRequestVote(ctx context.Context, peerID string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	peer, ok := p.shared.nodes[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", peerID)
	}
	return peer.HandleRequestVote(args), nil
}

func (p *perNodeTransport) SendAppendEntries(ctx context.Context, peerID string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	peer, ok := p.shared.nodes[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", peerID)
	}
	return peer.HandleAppendEntries(args), nil
}

// --- Test cluster setup ---

type testNode struct {
	id      string
	node    *raft.Node
	kv      *storage.KVStore
	manager *Manager
}

func buildTestCluster(t *testing.T) map[string]*testNode {
	t.Helper()
	ids := []string{"node1", "node2", "node3"}
	nodeMap := make(map[string]*raft.Node) // owned by transports only
	result := make(map[string]*testNode)

	router := &sharedRouter{nodes: nodeMap}

	for _, id := range ids {
		peers := map[string]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = "n/a"
			}
		}
		cfg := raft.DefaultConfig(id, peers)
		node, err := raft.NewNode(cfg, &fakeStorage{}, &perNodeTransport{shared: router, fromID: id}, quietLogger{})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		nodeMap[id] = node

		kv := storage.NewKVStore()
		mgr := NewManager(node, kv, quietLogger{})
		result[id] = &testNode{id: id, node: node, kv: kv, manager: mgr}
	}
	return result
}

func startAll(nodes map[string]*testNode) {
	for _, tn := range nodes {
		tn.node.Start()
	}
}

func stopAll(nodes map[string]*testNode) {
	for _, tn := range nodes {
		tn.manager.Stop()
		tn.node.Stop()
	}
}

func waitForLeader(t *testing.T, nodes map[string]*testNode, timeout time.Duration) *testNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*testNode
		for _, tn := range nodes {
			if state, _ := tn.node.State(); state == raft.Leader {
				leaders = append(leaders, tn)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader elected within deadline")
	return nil
}

func TestManager_PutThenGetOnLeader(t *testing.T) {
	nodes := buildTestCluster(t)
	startAll(nodes)
	defer stopAll(nodes)

	leader := waitForLeader(t, nodes, 2*time.Second)

	if err := leader.manager.Put("user1", "John"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	v, found, err := leader.manager.Get("user1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !found || v != "John" {
		t.Fatalf("Get(user1) = (%q, %v), want (John, true)", v, found)
	}
}

func TestManager_WritesConvergeOnAllFollowers(t *testing.T) {
	nodes := buildTestCluster(t)
	startAll(nodes)
	defer stopAll(nodes)

	leader := waitForLeader(t, nodes, 2*time.Second)

	if err := leader.manager.Put("k1", "v1"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := leader.manager.Put("k2", "v2"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := leader.manager.Delete("k1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// Every node's underlying KVStore (not just the leader's) must converge,
	// since followers apply the same committed log independently.
	deadline := time.Now().Add(2 * time.Second)
	for {
		allMatch := true
		for _, tn := range nodes {
			dump := tn.kv.Dump()
			if _, hasK1 := dump["k1"]; hasK1 {
				allMatch = false
			}
			if dump["k2"] != "v2" {
				allMatch = false
			}
		}
		if allMatch {
			return
		}
		if time.Now().After(deadline) {
			for id, tn := range nodes {
				t.Logf("%s store: %v", id, tn.kv.Dump())
			}
			t.Fatal("KVStores did not converge across all nodes")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestManager_FollowerRejectsWrites(t *testing.T) {
	nodes := buildTestCluster(t)
	startAll(nodes)
	defer stopAll(nodes)

	leader := waitForLeader(t, nodes, 2*time.Second)

	var follower *testNode
	for id, tn := range nodes {
		if id != leader.id {
			follower = tn
			break
		}
	}

	err := follower.manager.Put("x", "y")
	if err == nil {
		t.Fatal("expected follower to reject write, got nil error")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected NotLeaderError, got %T: %v", err, err)
	}
}

func TestManager_FollowerRejectsReads(t *testing.T) {
	nodes := buildTestCluster(t)
	startAll(nodes)
	defer stopAll(nodes)

	leader := waitForLeader(t, nodes, 2*time.Second)
	if err := leader.manager.Put("x", "y"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Give followers a moment to apply, then confirm they STILL refuse to
	// serve the read directly (this implementation's deliberate consistency
	// choice — see the note in storage/command.go).
	time.Sleep(100 * time.Millisecond)

	for id, tn := range nodes {
		if id == leader.id {
			continue
		}
		_, _, err := tn.manager.Get("x")
		var nle *NotLeaderError
		if !errors.As(err, &nle) {
			t.Fatalf("expected follower %s to reject Get with NotLeaderError, got %v", id, err)
		}
	}
}

func TestManager_StoreSnapshotOnLeader(t *testing.T) {
	nodes := buildTestCluster(t)
	startAll(nodes)
	defer stopAll(nodes)

	leader := waitForLeader(t, nodes, 2*time.Second)
	leader.manager.Put("a", "1")
	leader.manager.Put("b", "2")

	snapshot, err := leader.manager.Store()
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	if snapshot["a"] != "1" || snapshot["b"] != "2" || len(snapshot) != 2 {
		t.Fatalf("Store() = %v, want map[a:1 b:2]", snapshot)
	}
}
