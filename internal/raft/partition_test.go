package raft

import (
	"testing"
	"time"
)

// pickFollower returns the id of any node in nodes that is NOT leaderID.
// Several Phase 7 tests need to isolate a follower specifically (as
// opposed to whichever node happens to be leader) — isolating the leader
// is a meaningfully different scenario (a leader cut off from quorum
// retains its own Leader label forever, by design: classic Raft has no
// built-in "step down if I can't reach a majority" liveness check, only
// the election-safety guarantee that it can never COMMIT anything new
// while cut off) and deserves its own test, not an accidental collision
// with "does an isolated minority node ever WIN an election."
func pickFollower(nodes map[string]*Node, leaderID string) string {
	for id := range nodes {
		if id != leaderID {
			return id
		}
	}
	return ""
}

// TestPartition_MinorityCannotElectLeader isolates a FOLLOWER from the
// other two nodes (a 1-vs-2 partition) and verifies the lone node can never
// win an election — it has at most 1 of 3 possible votes (its own), which
// can never reach the majority of 2 required. This is Raft's core safety
// property under partition: a minority partition can elect nobody, no
// matter how many times it retries.
//
// Deliberately isolates a FOLLOWER, not whichever node happens to be
// leader: an isolated LEADER stays in the Leader state forever in its own
// view (see pickFollower's doc comment) — that's expected and harmless
// (it can never commit anything new while cut off), but it's a different
// scenario than "can an isolated node WIN a NEW election," which is what
// this test actually checks.
func TestPartition_MinorityCannotElectLeader(t *testing.T) {
	nodes, partitions, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)
	isolatedID := pickFollower(nodes, leaderID)

	partitions.Set(isolatedID, true)
	defer partitions.Set(isolatedID, false)

	// Give the isolated follower plenty of time to repeatedly attempt
	// elections — every attempt must fail to reach quorum.
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		state, _ := nodes[isolatedID].State()
		if state == Leader {
			t.Fatalf("isolated minority node %s became leader — this must never happen", isolatedID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPartition_MajorityContinuesServingWrites isolates one follower and
// verifies the remaining two-node majority elects/keeps a leader and can
// still commit new writes — exactly the spec's "the system should continue
// functioning if a majority of nodes remain alive" requirement.
func TestPartition_MajorityContinuesServingWrites(t *testing.T) {
	nodes, partitions, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	initialLeaderID := waitForLeader(t, nodes, 2*time.Second)
	isolatedID := pickFollower(nodes, initialLeaderID)

	partitions.Set(isolatedID, true)
	defer partitions.Set(isolatedID, false)

	// The majority side (everyone except the isolated node) must
	// converge on (or keep) a leader.
	majority := make(map[string]*Node, 2)
	for id, n := range nodes {
		if id != isolatedID {
			majority[id] = n
		}
	}
	leaderID := waitForLeader(t, majority, 2*time.Second)
	leader := nodes[leaderID]

	idx, _, isLeader := leader.Submit([]byte("PUT during-partition 1"))
	if !isLeader {
		t.Fatal("majority-side node lost leadership unexpectedly")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allCommitted := true
		for _, n := range majority {
			n.mu.Lock()
			committed := n.commitIndex >= idx
			n.mu.Unlock()
			if !committed {
				allCommitted = false
			}
		}
		if allCommitted {
			return // success: majority committed a write while minority was partitioned away
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("majority side failed to commit a write while the minority node was partitioned away")
}

// TestPartition_HealedPartitionRejoinsWithoutSplitBrain heals a partition
// and verifies the cluster converges back to exactly one leader — the
// previously-isolated node must accept the majority side's leader/term
// rather than triggering any split-brain, even though it kept attempting
// (futile) elections of its own while isolated.
func TestPartition_HealedPartitionRejoinsWithoutSplitBrain(t *testing.T) {
	nodes, partitions, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)
	isolatedID := pickFollower(nodes, leaderID)

	partitions.Set(isolatedID, true)
	// Let the isolated node spin through several futile elections while
	// cut off — this is what bumps its term up, possibly well past the
	// majority side's current term, which is exactly the scenario that
	// would cause trouble if rejoining weren't handled correctly.
	time.Sleep(800 * time.Millisecond)

	// Heal the partition.
	partitions.Set(isolatedID, false)

	// At every point from here on, no two nodes may claim leadership of the
	// SAME term (a genuine split-brain — structurally impossible if Raft's
	// majority-vote requirement holds). Observing more than one leader
	// transiently, at DIFFERENT terms, is expected here: the isolated
	// node's term was artificially inflated while cut off, so healing can
	// trigger a brief, legitimate round of leadership churn before things
	// settle — see leaderObservation's doc comment for why that's not the
	// same thing as a safety violation.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaders, _ := countLeaders(nodes)
		if hasSameTermSplitBrain(leaders) {
			t.Fatalf("split brain after healing partition: %v", leaders)
		}
		if len(leaders) == 1 {
			return // converged back to a single leader
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("cluster did not reconverge to a single leader after partition healed")
}
