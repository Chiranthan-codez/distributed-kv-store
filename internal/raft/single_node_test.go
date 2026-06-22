package raft

import (
	"testing"
	"time"
)

// TestSingleNodeCluster_ElectsItselfImmediately is a regression test for a
// bug found while building Phase 8's metrics: with zero peers, majority is
// 1, and the self-vote alone already satisfies it — but the vote-collection
// loop in startElection was bounded by len(Peers), so its body (which is
// where becomeLeader was called) never ran for a zero-peer cluster. A
// single-node Raft "cluster" could start an election, count its own vote as
// sufficient, and then just... never become leader. Fixed by checking
// majority satisfaction immediately after the self-vote, before entering
// the peer-bounded loop. Single-node clusters are a real case — local dev,
// tests, and bootstrapping a brand-new cluster one node at a time all rely
// on this working.
func TestSingleNodeCluster_ElectsItselfImmediately(t *testing.T) {
	node, err := NewNode(DefaultConfig("solo", map[string]string{}), &fakeStorage{}, &fakeTransport{}, &testLogger{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	defer node.Stop()

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if state, _ := node.State(); state == Leader {
			return // success
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("single-node cluster never elected itself as leader")
}
