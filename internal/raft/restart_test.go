package raft

import (
	"testing"
	"time"
)

// TestRestart_RecoversStateAndRejoinsCluster simulates a real process
// restart: a node is Stop()'d (its goroutines die, exactly like a crashed
// process), and a BRAND NEW *Node is constructed from the SAME persisted
// storage — exactly what cmd/node's main() does when restarted against the
// same --data-dir. The new instance is spliced into the shared registry so
// the other two nodes' transports transparently start talking to it,
// simulating the restarted process coming back up at the same network
// address.
//
// What this verifies, concretely:
//   - currentTerm/votedFor/log are correctly recovered from storage (not
//     reset to zero, which would be a safety violation — see below)
//   - the restarted node correctly rejoins as a participating cluster
//     member (responds to heartbeats, can vote, can become leader again)
//   - the cluster never experiences split-brain across the restart
func TestRestart_RecoversStateAndRejoinsCluster(t *testing.T) {
	nodes, storages, configs, _, transports := buildClusterWithExtras(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)

	// Restart a FOLLOWER (not the leader) first — the simpler case, and
	// the one that most directly tests "does recovered state round-trip
	// correctly" without also entangling re-election timing.
	var followerID string
	for id := range nodes {
		if id != leaderID {
			followerID = id
			break
		}
	}

	// Wait for the chosen follower to have actually heard from the cluster
	// at least once before proceeding. This is NOT a redundant check: a
	// follower that wasn't needed to reach the voting majority (the
	// candidate only needs ONE other vote besides its own in a 3-node
	// cluster) can genuinely still be sitting at term 0 for a brief window
	// after a leader is detected elsewhere, simply because its first
	// heartbeat hasn't arrived yet. Asserting term > 0 immediately after
	// waitForLeader returns is asserting a timing coincidence, not an
	// invariant — so wait for it properly instead.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		nodes[followerID].mu.Lock()
		heard := nodes[followerID].currentTerm > 0
		nodes[followerID].mu.Unlock()
		if heard {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	preCrashState, err := storages[followerID].Load()
	if err != nil {
		t.Fatalf("Load before crash: %v", err)
	}
	if preCrashState.CurrentTerm == 0 {
		t.Fatal("follower never heard from the cluster before the simulated crash — test setup problem, not the system under test")
	}

	// Simulate the crash: stop the old instance's goroutines.
	nodes[followerID].Stop()

	// Simulate the restart: build a BRAND NEW Node from the same storage
	// (same as cmd/node's main() would do), and splice it into the shared
	// registry so peers transparently reach the new instance.
	restarted, err := NewNode(configs[followerID], storages[followerID], transports[followerID], &testLogger{verbose: false})
	if err != nil {
		t.Fatalf("NewNode (restart): %v", err)
	}

	// Recovery check #1: state was correctly loaded from storage, not reset.
	if restarted.currentTerm != preCrashState.CurrentTerm {
		t.Fatalf("restarted node's term = %d, want recovered term %d", restarted.currentTerm, preCrashState.CurrentTerm)
	}
	if restarted.votedFor != preCrashState.VotedFor {
		t.Fatalf("restarted node's votedFor = %q, want recovered votedFor %q", restarted.votedFor, preCrashState.VotedFor)
	}

	// Safety check: a restarted node must NOT be able to vote again in a
	// term it already voted in pre-crash — that's exactly the safety
	// property persisting votedFor exists to guarantee. If votedFor
	// recovery were broken (e.g. reset to ""), this node would happily
	// double-vote, which is a real Raft safety violation, not just a
	// cosmetic bug.
	if preCrashState.VotedFor != "" {
		reply := restarted.HandleRequestVote(&RequestVoteArgs{
			Term:        preCrashState.CurrentTerm,
			CandidateID: "some-other-candidate-not-" + preCrashState.VotedFor,
		})
		if reply.VoteGranted {
			t.Fatal("restarted node granted a second vote in a term it already voted in before crashing — safety violation")
		}
	}

	transports[followerID].registry.set(followerID, restarted)
	restarted.Start()
	defer restarted.Stop()

	// Recovery check #2: the restarted node actually rejoins as a live
	// participant — it should start responding to the leader's heartbeats
	// and its term should track the cluster's term going forward.
	rejoinDeadline := time.Now().Add(2 * time.Second)
	rejoined := false
	for time.Now().Before(rejoinDeadline) {
		_, currentLeaderTerm := nodes[leaderID].State()
		_, restartedTerm := restarted.State()
		if restartedTerm >= currentLeaderTerm {
			rejoined = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !rejoined {
		t.Fatal("restarted node never caught up to the cluster's current term — it doesn't look like it rejoined")
	}

	// Recovery check #3: no split-brain was introduced by the restart.
	allNodes := map[string]*Node{leaderID: nodes[leaderID], followerID: restarted}
	for id, n := range nodes {
		if id != leaderID && id != followerID {
			allNodes[id] = n
		}
	}
	leaders, _ := countLeaders(allNodes)
	if hasSameTermSplitBrain(leaders) {
		t.Fatalf("split brain after restart: %v", leaders)
	}
}

// TestRestart_LeaderRestartTriggersCleanReElection covers the other case:
// restarting the LEADER itself. The cluster must elect a genuinely new
// leader among the survivors (Phase 1's re-election guarantee, already
// tested in isolation by TestLeaderElection_ReElectionAfterLeaderStop) —
// this test's specific addition is confirming the OLD leader, once
// restarted, correctly rejoins as a follower rather than e.g. incorrectly
// believing it's still leader from stale in-memory state (which can't
// happen here since it's a brand new Node instance, but is exactly the
// kind of bug a real implementation could have if it cached leader status
// outside of the recovered persistent state).
func TestRestart_LeaderRestartTriggersCleanReElection(t *testing.T) {
	nodes, storages, configs, _, transports := buildClusterWithExtras(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)
	originalTerm := func() uint64 {
		_, term := nodes[leaderID].State()
		return term
	}()

	nodes[leaderID].Stop()
	survivors := make(map[string]*Node, 2)
	for id, n := range nodes {
		if id != leaderID {
			survivors[id] = n
		}
	}

	newLeaderID := waitForLeader(t, survivors, 2*time.Second)
	if newLeaderID == leaderID {
		t.Fatal("new leader has the same id as the stopped one — impossible, but check the test logic")
	}

	// Now restart the old leader and confirm it rejoins as a FOLLOWER, not
	// as a leader, despite having been leader before it crashed.
	restarted, err := NewNode(configs[leaderID], storages[leaderID], transports[leaderID], &testLogger{verbose: false})
	if err != nil {
		t.Fatalf("NewNode (restart): %v", err)
	}
	transports[leaderID].registry.set(leaderID, restarted)
	restarted.Start()
	defer restarted.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		state, term := restarted.State()
		if state == Follower && term >= originalTerm {
			return // success: rejoined correctly as a follower, not a phantom leader
		}
		if state == Leader {
			t.Fatal("restarted former leader incorrectly believes it's still leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("restarted former leader never settled into a correct follower state")
}
