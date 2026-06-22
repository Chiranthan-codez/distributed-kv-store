package raft

import (
	"testing"
	"time"
)

// waitForLeader polls until exactly one leader exists, returning its id, or
// fails the test if none emerges within the deadline.
func waitForLeader(t *testing.T, nodes map[string]*Node, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders, _ := countLeaders(nodes)
		if len(leaders) == 1 {
			return leaders[0].id
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader elected within deadline")
	return ""
}

// TestLogReplication_CommandReplicatesToAllNodes submits a single command on
// the leader and verifies every node's log eventually contains it AND every
// node's commitIndex advances to cover it (i.e. it's actually committed, not
// just appended).
func TestLogReplication_CommandReplicatesToAllNodes(t *testing.T) {
	nodes, _, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)
	leader := nodes[leaderID]

	idx, term, isLeader := leader.Submit([]byte("PUT k1 v1"))
	if !isLeader {
		t.Fatal("Submit on leader returned isLeader=false")
	}
	if idx != 1 {
		t.Fatalf("expected first submitted entry to have index 1, got %d", idx)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allCommitted := true
		for _, n := range nodes {
			n.mu.Lock()
			committed := n.commitIndex >= idx
			entry, ok := n.entryAtLocked(idx)
			n.mu.Unlock()
			if !committed || !ok || entry.Term != term || string(entry.Command) != "PUT k1 v1" {
				allCommitted = false
				break
			}
		}
		if allCommitted {
			return // success
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("command was not replicated and committed on all nodes within deadline")
}

// TestLogReplication_MultipleCommandsInOrder submits several commands and
// checks every node ends up with the identical log, in the same order.
func TestLogReplication_MultipleCommandsInOrder(t *testing.T) {
	nodes, _, _ := buildCluster(t)
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)
	leader := nodes[leaderID]

	commands := []string{"PUT a 1", "PUT b 2", "DELETE a", "PUT c 3"}
	for _, cmd := range commands {
		if _, _, isLeader := leader.Submit([]byte(cmd)); !isLeader {
			t.Fatalf("Submit(%q) failed: not leader", cmd)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allMatch := true
		for _, n := range nodes {
			n.mu.Lock()
			if n.commitIndex < uint64(len(commands)) {
				allMatch = false
				n.mu.Unlock()
				break
			}
			for i, want := range commands {
				e, ok := n.entryAtLocked(uint64(i + 1))
				if !ok || string(e.Command) != want {
					allMatch = false
					break
				}
			}
			n.mu.Unlock()
			if !allMatch {
				break
			}
		}
		if allMatch {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("logs did not converge to the same ordered commands on all nodes")
}

// TestLogReplication_DivergedFollowerGetsRepaired simulates a follower that
// has stale/conflicting uncommitted entries from a previous (abandoned)
// leader term, then verifies the real leader's conflict-resolution logic
// truncates the bad entries and replaces them with the correct ones.
func TestLogReplication_DivergedFollowerGetsRepaired(t *testing.T) {
	nodes, _, _ := buildCluster(t)

	// Manually inject a conflicting, never-committed entry into node2's log
	// as if it had been the leader in an earlier term that never reached
	// quorum (e.g. it crashed right after appending locally).
	bogus := nodes["node2"]
	bogus.mu.Lock()
	bogus.log = append(bogus.log, Entry{Index: 1, Term: 1, Command: []byte("BOGUS never-committed")})
	bogus.currentTerm = 1
	bogus.persistLocked()
	bogus.mu.Unlock()

	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderID := waitForLeader(t, nodes, 2*time.Second)
	leader := nodes[leaderID]

	idx, _, isLeader := leader.Submit([]byte("PUT real 1"))
	if !isLeader {
		t.Fatal("Submit failed: not leader")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		bogus.mu.Lock()
		entry, ok := bogus.entryAtLocked(idx)
		committed := bogus.commitIndex >= idx
		bogus.mu.Unlock()
		if ok && committed && string(entry.Command) == "PUT real 1" {
			return // node2's bogus entry was successfully overwritten
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("diverged follower's log was never repaired to match the leader")
}
