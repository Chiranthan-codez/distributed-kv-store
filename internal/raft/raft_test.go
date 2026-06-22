package raft

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// fakeStorage is an in-memory raft.Storage for tests — no disk I/O.
type fakeStorage struct {
	mu    sync.Mutex
	state PersistentState
}

func (f *fakeStorage) Save(s PersistentState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state = s
	return nil
}

func (f *fakeStorage) Load() (PersistentState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, nil
}

// testLogger discards logs by default; flip verbose to true when debugging.
type testLogger struct{ verbose bool }

func (l *testLogger) Infof(format string, args ...interface{}) {
	if l.verbose {
		fmt.Printf("INFO: "+format+"\n", args...)
	}
}
func (l *testLogger) Warnf(format string, args ...interface{}) {
	if l.verbose {
		fmt.Printf("WARN: "+format+"\n", args...)
	}
}

// nodeRegistry is a thread-safe id -> *Node lookup shared by every
// fakeTransport in a test cluster. A plain map would be a data race the
// moment a test needs to swap in a freshly-restarted Node for an id while
// other nodes' transports are concurrently reading it to route RPCs —
// exactly what TestRestart_RecoversStateAndRejoinsCluster does.
type nodeRegistry struct {
	mu    sync.RWMutex
	nodes map[string]*Node
}

func newNodeRegistry() *nodeRegistry {
	return &nodeRegistry{nodes: make(map[string]*Node)}
}

func (r *nodeRegistry) get(id string) (*Node, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[id]
	return n, ok
}

// set registers or REPLACES the node for id. Used both for initial cluster
// construction and, in restart tests, to atomically swap a stopped node's
// old instance for a freshly-constructed one sharing the same persisted
// storage — simulating a process restart without anyone else's transport
// ever observing a half-updated registry.
func (r *nodeRegistry) set(id string, n *Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[id] = n
}

func (r *nodeRegistry) snapshot() map[string]*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]*Node, len(r.nodes))
	for k, v := range r.nodes {
		out[k] = v
	}
	return out
}

// partitionController is a thread-safe set of "partitioned" node ids,
// shared by every fakeTransport in a test cluster. A bare map was the
// original design here, but nothing actually mutated it after construction
// until Phase 7's partition tests started calling Set() from the test
// goroutine while heartbeat/election goroutines concurrently read it via
// isPartitioned() — a real, race-detector-confirmed bug the moment that
// started happening, not a hypothetical one.
type partitionController struct {
	mu      sync.RWMutex
	dropped map[string]bool
}

func newPartitionController() *partitionController {
	return &partitionController{dropped: make(map[string]bool)}
}

// Set marks id as partitioned (cut off from everyone) or restores it.
func (p *partitionController) Set(id string, partitioned bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if partitioned {
		p.dropped[id] = true
	} else {
		delete(p.dropped, id)
	}
}

func (p *partitionController) isPartitioned(a, b string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.dropped[a] || p.dropped[b]
}

// fakeTransport routes RPCs directly to in-memory Node objects, simulating
// a network without sockets.
//
//   - partitions simulates a network partition: a node id marked
//     partitioned is fully cut off in BOTH directions — it can't send to
//     anyone, and no one can reach it either. (A real partition isn't
//     "I can't talk to you" one-way; it's "neither of us can reach the
//     other," which is why isPartitioned checks both the sender's and the
//     receiver's id, not just the sender's.)
//   - delay simulates a slow/lossy link: an optional per-call sleep before
//     the RPC is delivered, for testing that the cluster tolerates slow
//     message delivery without misbehaving (e.g. a follower's election
//     timer firing because a heartbeat was merely SLOW, not lost, should
//     still converge correctly once the heartbeat does arrive).
type fakeTransport struct {
	mu         sync.Mutex
	registry   *nodeRegistry
	fromID     string
	partitions *partitionController
	delay      time.Duration
}

func (t *fakeTransport) maybeDelay() {
	t.mu.Lock()
	d := t.delay
	t.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
}

func (t *fakeTransport) SendRequestVote(ctx context.Context, peerID string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	if t.partitions.isPartitioned(t.fromID, peerID) {
		return nil, fmt.Errorf("partitioned")
	}
	t.maybeDelay()
	peer, ok := t.registry.get(peerID)
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", peerID)
	}
	return peer.HandleRequestVote(args), nil
}

func (t *fakeTransport) SendAppendEntries(ctx context.Context, peerID string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if t.partitions.isPartitioned(t.fromID, peerID) {
		return nil, fmt.Errorf("partitioned")
	}
	t.maybeDelay()
	peer, ok := t.registry.get(peerID)
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", peerID)
	}
	return peer.HandleAppendEntries(args), nil
}

// buildCluster creates a 3-node cluster, fully connected via fakeTransport.
//
// IMPORTANT: the node registry (used internally by every fakeTransport to
// route RPCs) and the map returned to the test are deliberately SEPARATE
// objects containing the same *Node pointers, for the same reason
// partitions is now its own synchronized type rather than a bare map:
// anything a test mutates concurrently with the running cluster's
// goroutines needs real synchronization, not "it's probably fine because
// it's just a map."
func buildCluster(t *testing.T) (nodes map[string]*Node, partitions *partitionController, transports map[string]*fakeTransport) {
	t.Helper()
	built, _, _, partitions, transports := buildClusterWithExtras(t)
	return built, partitions, transports
}

// buildClusterWithExtras is buildCluster plus the per-node storage and
// config that TestRestart_RecoversStateAndRejoinsCluster needs to
// reconstruct a node "from disk" after simulating a crash, and the
// registry itself so the restarted node can be spliced back in safely.
func buildClusterWithExtras(t *testing.T) (
	nodes map[string]*Node,
	storages map[string]*fakeStorage,
	configs map[string]Config,
	partitions *partitionController,
	transports map[string]*fakeTransport,
) {
	t.Helper()
	ids := []string{"node1", "node2", "node3"}
	peerAddrs := map[string]string{"node1": "n/a", "node2": "n/a", "node3": "n/a"}

	registry := newNodeRegistry()
	partitions = newPartitionController()
	transports = make(map[string]*fakeTransport)
	storages = make(map[string]*fakeStorage)
	configs = make(map[string]Config)

	for _, id := range ids {
		peers := make(map[string]string)
		for k, v := range peerAddrs {
			if k != id {
				peers[k] = v
			}
		}
		cfg := DefaultConfig(id, peers)
		configs[id] = cfg

		transport := &fakeTransport{registry: registry, fromID: id, partitions: partitions}
		transports[id] = transport

		store := &fakeStorage{}
		storages[id] = store

		node, err := NewNode(cfg, store, transport, &testLogger{verbose: false})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		registry.set(id, node)
	}

	return registry.snapshot(), storages, configs, partitions, transports
}

// leaderObservation pairs a leader's id with the term it believes it's
// leading. countLeaders returns these (rather than bare ids) because the
// REAL safety property Raft guarantees is "no two nodes are leader for the
// SAME TERM at the same time" — not "countLeaders never returns more than
// one id." Sequentially reading N nodes' state one at a time (no shared
// lock across all of them) can observe node A as leader at time T1 and node
// B as leader at time T2 > T1 without those ever having been true
// simultaneously in wall-clock time, especially during rapid, legitimate
// leadership churn (e.g. right after a long partition heals and a
// previously-isolated node's inflated term wins a fair new election).
// Callers that want to assert "no split brain" should check for two
// observations sharing the same term, not merely len(leaders) > 1.
type leaderObservation struct {
	id   string
	term uint64
}

func countLeaders(nodes map[string]*Node) (leaders []leaderObservation, maxTerm uint64) {
	for id, n := range nodes {
		state, term := n.State()
		if term > maxTerm {
			maxTerm = term
		}
		if state == Leader {
			leaders = append(leaders, leaderObservation{id: id, term: term})
		}
	}
	return
}

// hasSameTermSplitBrain reports whether two of the observed leaders claim
// the SAME term — which Raft's majority-vote requirement makes structurally
// impossible unless something is genuinely broken. Differing terms among
// multiple observed leaders is NOT flagged here; see leaderObservation's
// doc comment for why that's an expected polling artifact, not a bug.
func hasSameTermSplitBrain(leaders []leaderObservation) bool {
	seen := make(map[uint64]bool)
	for _, l := range leaders {
		if seen[l.term] {
			return true
		}
		seen[l.term] = true
	}
	return false
}

// TestLeaderElection_SingleLeaderEmerges verifies that exactly one leader is
// elected in a healthy 3-node cluster within a few election-timeout cycles.
func TestLeaderElection_SingleLeaderEmerges(t *testing.T) {
	nodes, _, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaders, _ := countLeaders(nodes)
		if hasSameTermSplitBrain(leaders) {
			t.Fatalf("split brain: multiple leaders claiming the same term: %v", leaders)
		}
		if len(leaders) == 1 {
			return // success
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader elected within deadline")
}

// TestLeaderElection_ReElectionAfterLeaderStop verifies that when the
// current leader stops, a NEW leader (different node, higher term) is
// elected by the remaining majority.
func TestLeaderElection_ReElectionAfterLeaderStop(t *testing.T) {
	nodes, _, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}

	var firstLeaderID string
	var firstTerm uint64
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaders, _ := countLeaders(nodes)
		if len(leaders) == 1 {
			firstLeaderID = leaders[0].id
			firstTerm = leaders[0].term
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if firstLeaderID == "" {
		t.Fatal("no initial leader elected")
	}

	nodes[firstLeaderID].Stop()
	delete(nodes, firstLeaderID) // remove from our bookkeeping; fakeTransport map still has it but it won't respond to heartbeats it sends (it's stopped)

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaders, _ := countLeaders(nodes)
		if hasSameTermSplitBrain(leaders) {
			t.Fatalf("split brain after leader stop: %v", leaders)
		}
		if len(leaders) == 1 && leaders[0].term > firstTerm {
			for _, n := range nodes {
				n.Stop()
			}
			return // success: a new leader took over in a higher term
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, n := range nodes {
		n.Stop()
	}
	t.Fatal("no new leader elected after original leader stopped")
}
