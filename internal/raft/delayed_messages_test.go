package raft

import (
	"testing"
	"time"
)

// TestDelayedMessages_ClusterStillConvergesDespiteSlowLinks verifies that
// when every RPC is delayed (but never dropped) by an amount comparable to
// the heartbeat interval, the cluster still elects a leader and replicates
// writes correctly — just more slowly. This matters because a real network
// doesn't fail by going silent; it fails by getting SLOW first, and a
// implementation that only handles "message never arrives" but not
// "message arrives late" can still misbehave (e.g. spurious elections
// triggered by a heartbeat that was merely delayed, not lost, causing
// needless leader churn).
func TestDelayedMessages_ClusterStillConvergesDespiteSlowLinks(t *testing.T) {
	nodes, _, transports := buildCluster(t)

	// Delay every RPC by slightly less than the minimum election timeout
	// (150ms) — enough to meaningfully slow things down and stress the
	// timing assumptions, but not so much that legitimate heartbeats
	// routinely arrive too late to prevent an election (that scenario is
	// the GENUINE "the network is too slow to maintain a stable leader"
	// case, which Raft handles by re-electing, not a bug to test for here).
	for _, transport := range transports {
		transport.mu.Lock()
		transport.delay = 30 * time.Millisecond
		transport.mu.Unlock()
	}

	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 3*time.Second)
	leader := nodes[leaderID]

	idx, _, isLeader := leader.Submit([]byte("PUT slow-link 1"))
	if !isLeader {
		t.Fatal("Submit failed: not leader")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allCommitted := true
		for _, n := range nodes {
			n.mu.Lock()
			committed := n.commitIndex >= idx
			n.mu.Unlock()
			if !committed {
				allCommitted = false
			}
		}
		if allCommitted {
			return // success: replication completed correctly despite delay
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("write was not committed on all nodes despite the network only being slow, not partitioned")
}
