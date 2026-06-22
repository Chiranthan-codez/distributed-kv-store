package raft

import (
	"context"
	"sort"
)

// Submit is called by the leader's RPC-facing layer (Phase 3's KV service)
// to propose a new command. It appends the command to the leader's own log
// and returns immediately — replication happens asynchronously via the
// heartbeat/replication loop. Callers that need to know when an entry is
// actually committed should watch ApplyChannel() for an ApplyMsg with the
// returned index, or use the future/wait wiring Phase 3 adds.
//
// Returns isLeader=false if this node isn't the leader, in which case the
// caller should consult LeaderHint() and redirect the client (Phase 4).
func (n *Node) Submit(command []byte) (index uint64, term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return 0, 0, false
	}

	newIndex := n.lastIndexLocked() + 1
	entry := Entry{Index: newIndex, Term: n.currentTerm, Command: command}
	n.log = append(n.log, entry)
	if err := n.persistLocked(); err != nil {
		n.logger.Warnf("[%s] failed to persist new entry %d: %v", n.cfg.ID, newIndex, err)
	}

	// matchIndex for self conceptually equals the log length; replication
	// to peers happens via the heartbeat loop already running for this
	// leader (it picks up new entries on its next tick, at most one
	// HeartbeatInterval away — acceptable latency for this design).
	n.tryAdvanceCommitIndexLocked()

	return newIndex, n.currentTerm, true
}

// sendAppendEntriesTo sends one AppendEntries RPC to a peer, carrying
// whatever entries that peer is missing (from nextIndex[peerID] onward), and
// processes the reply: on success, advances nextIndex/matchIndex and
// re-checks whether a new commit index is now reachable; on failure (log
// mismatch, not stale term), backs nextIndex off using the conflict-index
// hint so the next attempt is more likely to succeed in one round trip.
func (n *Node) sendAppendEntriesTo(peerID string, term uint64) {
	n.mu.Lock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}
	prevIdx := n.nextIndex[peerID] - 1
	prevTerm := n.termAtLocked(prevIdx)

	var entries []Entry
	if lastIdx := n.lastIndexLocked(); n.nextIndex[peerID] <= lastIdx {
		// Copy rather than slice-alias n.log directly: we're about to
		// unlock, and a concurrent Submit() must not be able to mutate the
		// slice we're about to hand to the transport.
		entries = make([]Entry, lastIdx-n.nextIndex[peerID]+1)
		copy(entries, n.log[n.nextIndex[peerID]:lastIdx+1])
	}

	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.HeartbeatInterval)
	defer cancel()

	reply, err := n.transport.SendAppendEntries(ctx, peerID, args)
	if err != nil {
		return // peer unreachable; retried on next heartbeat tick
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Stale reply: we're no longer leader of this term, ignore.
	if n.state != Leader || n.currentTerm != term {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.persistLocked()
		return
	}

	if reply.Success {
		newMatch := prevIdx + uint64(len(entries))
		if newMatch > n.matchIndex[peerID] {
			n.matchIndex[peerID] = newMatch
		}
		n.nextIndex[peerID] = newMatch + 1
		if len(entries) > 0 {
			// Structured logging in the exact shape called for by the
			// original spec ("[Leader][Term=4] Replicated log index=23 to
			// Node3") — useful both for a human tailing logs during a demo
			// and for log-based debugging of replication issues in
			// production, where "which entries made it to which followers,
			// and when" is usually the first question.
			n.logger.Infof("[%s][Leader][Term=%d] Replicated log index=%d to %s", n.cfg.ID, term, newMatch, peerID)
		}
		n.tryAdvanceCommitIndexLocked()
		return
	}

	// Failure: back off nextIndex. Use the conflict-term hint if the
	// follower provided one (skips past the whole conflicting term in one
	// step); otherwise fall back to a plain decrement.
	if reply.ConflictTerm != 0 {
		// Does the leader's own log contain an entry with ConflictTerm?
		// If so, retry starting just after the last entry of that term. If
		// not, the follower's entire conflicting term is foreign to us —
		// skip back to exactly where the follower said that term began.
		newNext := reply.ConflictIndex
		for i := n.lastIndexLocked(); i >= 1; i-- {
			if n.log[i].Term == reply.ConflictTerm {
				newNext = i + 1
				break
			}
		}
		n.nextIndex[peerID] = newNext
	} else if n.nextIndex[peerID] > 1 {
		n.nextIndex[peerID]--
	}
}

// tryAdvanceCommitIndexLocked recomputes the highest index replicated to a
// majority of nodes (leader counts itself as having every entry it holds)
// and, per Raft §5.4.2, only advances commitIndex to an entry from the
// LEADER'S CURRENT TERM — never commits-by-counting an older term's entry
// directly, even if a majority already has it. (This is the subtle safety
// rule that prevents the "committed entry gets overwritten" bug class.)
// Must be called with n.mu held.
func (n *Node) tryAdvanceCommitIndexLocked() {
	matchCounts := make([]uint64, 0, len(n.cfg.Peers)+1)
	matchCounts = append(matchCounts, n.lastIndexLocked()) // leader has everything in its own log
	for _, idx := range n.matchIndex {
		matchCounts = append(matchCounts, idx)
	}
	sort.Slice(matchCounts, func(i, j int) bool { return matchCounts[i] > matchCounts[j] })

	majority := len(matchCounts)/2 + 1
	candidateIndex := matchCounts[majority-1] // the majority-th highest match

	if candidateIndex > n.commitIndex && n.termAtLocked(candidateIndex) == n.currentTerm {
		n.commitIndex = candidateIndex
		n.applyCommittedLocked()
	}
}

// HandleAppendEntries processes an incoming AppendEntries RPC: validates the
// leader's term and log consistency (PrevLogIndex/PrevLogTerm), resolves any
// conflicts by truncating, appends new entries, and advances this follower's
// own commitIndex.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	} else if n.state == Candidate {
		n.state = Follower
	}
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	// Consistency check (Raft §5.3): our log must contain an entry at
	// PrevLogIndex whose term matches PrevLogTerm. If not, reject and tell
	// the leader enough to retry efficiently next time.
	if args.PrevLogIndex > n.lastIndexLocked() {
		n.persistLocked()
		return &AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: n.lastIndexLocked() + 1, // "I don't have this index at all yet"
			ConflictTerm:  0,
		}
	}
	if existingTerm := n.termAtLocked(args.PrevLogIndex); existingTerm != args.PrevLogTerm {
		conflictIdx := n.firstIndexOfTermLocked(existingTerm)
		if conflictIdx == 0 {
			conflictIdx = args.PrevLogIndex
		}
		n.persistLocked()
		return &AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: conflictIdx,
			ConflictTerm:  existingTerm,
		}
	}

	// Consistency check passed. Append new entries (truncating any
	// conflicting leftovers from an abandoned leader first).
	if len(args.Entries) > 0 {
		n.truncateAndAppendLocked(args.PrevLogIndex+1, args.Entries)
	}
	if err := n.persistLocked(); err != nil {
		n.logger.Warnf("[%s] failed to persist appended entries: %v", n.cfg.ID, err)
		return &AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	// Advance commitIndex to whatever the leader says is safe, capped at
	// what we actually have on disk (we may be lagging on this exact RPC if
	// it raced with a truncation — lastIndexLocked() is the safe ceiling).
	if args.LeaderCommit > n.commitIndex {
		newCommit := args.LeaderCommit
		if last := n.lastIndexLocked(); newCommit > last {
			newCommit = last
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCommittedLocked()
		}
	}

	return &AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// applyCommittedLocked pushes every entry between lastApplied+1 and
// commitIndex to the state machine via applyCh. It collects the batch while
// holding the lock (cheap slice copy) but performs the actual channel sends
// AFTER releasing it via a deferred goroutine-free trick: since applyCh is
// buffered (256) this is fine in practice, but to be fully correct under
// backpressure we unlock before sending.
//
// Must be called with n.mu held; it temporarily unlocks internally.
func (n *Node) applyCommittedLocked() {
	var toApply []ApplyMsg
	for idx := n.lastApplied + 1; idx <= n.commitIndex; idx++ {
		e, ok := n.entryAtLocked(idx)
		if !ok {
			break
		}
		toApply = append(toApply, ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Command})
	}
	n.lastApplied = n.commitIndex

	if len(toApply) == 0 {
		return
	}

	n.mu.Unlock()
	for _, msg := range toApply {
		n.applyCh <- msg
	}
	n.mu.Lock()
}
