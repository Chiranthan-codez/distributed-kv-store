package raft

import (
	"context"
	"time"
)

// startElection transitions this node to Candidate, increments its term,
// votes for itself, and fans out RequestVote RPCs to all peers in parallel.
// If a majority (including itself) grant their vote before a higher term is
// observed or the election times out, it becomes Leader.
func (n *Node) startElection() {
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm++
	electionTerm := n.currentTerm
	n.votedFor = n.cfg.ID // vote for self
	lastIdx, lastTerm := n.lastLogIndexAndTermLocked()
	if err := n.persistLocked(); err != nil {
		n.logger.Warnf("[%s] failed to persist before election (term %d): %v", n.cfg.ID, electionTerm, err)
	}
	n.logger.Infof("[%s][Term=%d] Starting election", n.cfg.ID, electionTerm)
	n.mu.Unlock()

	votes := 1 // self-vote
	majority := len(n.cfg.Peers)/2 + 1

	// Edge case worth handling explicitly: a single-node cluster (zero
	// peers) already satisfies majority with just its own self-vote. The
	// loop below is bounded by len(n.cfg.Peers) and would never execute its
	// body in that case, so becomeLeader would never be called even though
	// the candidate has already, trivially, won. Single-node Raft clusters
	// are a real and common case (local dev, tests, bootstrapping a new
	// cluster one node at a time), so this isn't just a defensive check.
	if votes >= majority {
		n.becomeLeader(electionTerm)
		return
	}

	voteCh := make(chan bool, len(n.cfg.Peers))

	for peerID := range n.cfg.Peers {
		peerID := peerID
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeoutMin)
			defer cancel()

			reply, err := n.transport.SendRequestVote(ctx, peerID, &RequestVoteArgs{
				Term:         electionTerm,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				voteCh <- false
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// A peer's term outranks ours: abandon this election immediately.
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term)
				n.persistLocked()
				voteCh <- false
				return
			}
			voteCh <- reply.VoteGranted
		}()
	}

	// Collect votes with the election's own term as the timeout boundary —
	// if we're still waiting once a NEW election would have started anyway,
	// give up on this one.
	deadline := time.After(n.cfg.ElectionTimeoutMax)
	for i := 0; i < len(n.cfg.Peers); i++ {
		select {
		case granted := <-voteCh:
			if granted {
				votes++
			}
		case <-deadline:
			i = len(n.cfg.Peers) // break out
		}

		n.mu.Lock()
		stillCandidate := n.state == Candidate && n.currentTerm == electionTerm
		n.mu.Unlock()
		if !stillCandidate {
			return // stepped down (saw higher term) or already became leader/follower
		}

		if votes >= majority {
			n.becomeLeader(electionTerm)
			return
		}
	}
	// Not enough votes before timeout: stay Candidate, the election timer
	// will fire again and we'll retry with a new (higher) term.
}

// becomeLeader transitions to Leader for the given term, initializes leader
// bookkeeping (nextIndex/matchIndex), and starts sending heartbeats.
func (n *Node) becomeLeader(term uint64) {
	n.mu.Lock()
	if n.state != Candidate || n.currentTerm != term {
		n.mu.Unlock()
		return // stale: something changed while votes were being collected
	}
	n.state = Leader
	n.leaderID = n.cfg.ID
	lastIdx, _ := n.lastLogIndexAndTermLocked()
	for peerID := range n.cfg.Peers {
		n.nextIndex[peerID] = lastIdx + 1
		n.matchIndex[peerID] = 0
	}
	n.logger.Infof("[%s][Term=%d] Elected leader", n.cfg.ID, term)
	n.mu.Unlock()

	go n.runHeartbeatLoop(term)
}

// runHeartbeatLoop sends periodic AppendEntries (heartbeats, and real
// entries once Phase 2 wires up replication) to all peers while this node
// remains leader for `term`. It exits as soon as the node steps down or a
// newer term begins.
func (n *Node) runHeartbeatLoop(term uint64) {
	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		n.mu.Lock()
		stillLeader := n.state == Leader && n.currentTerm == term
		n.mu.Unlock()
		if !stillLeader {
			return
		}

		for peerID := range n.cfg.Peers {
			go n.sendAppendEntriesTo(peerID, term)
		}

		select {
		case <-ticker.C:
		case <-n.stopCh:
			return
		}
	}
}

// HandleRequestVote processes an incoming RequestVote RPC. This is the
// network layer's entry point — internal/network unmarshals the gRPC
// message into RequestVoteArgs and calls this directly.
//
// Voting rule (Raft §5.2, §5.4): grant the vote iff (a) the candidate's term
// is at least as current as ours, and (b) we haven't already voted for
// someone else this term, and (c) the candidate's log is at least as
// up-to-date as ours (compared by last entry's term, then index). Condition
// (c) is what prevents electing a leader that's missing committed entries.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}

	alreadyVotedForOther := n.votedFor != "" && n.votedFor != args.CandidateID
	candidateLogOK := n.candidateLogUpToDateLocked(args.LastLogIndex, args.LastLogTerm)

	if alreadyVotedForOther || !candidateLogOK {
		n.persistLocked()
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	n.votedFor = args.CandidateID
	if err := n.persistLocked(); err != nil {
		// We cannot safely grant the vote if we can't durably record it —
		// a crash right after would let us vote again this term.
		n.logger.Warnf("[%s] failed to persist vote: %v", n.cfg.ID, err)
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	n.resetElectionTimer()
	n.logger.Infof("[%s][Term=%d] Granted vote to %s", n.cfg.ID, n.currentTerm, args.CandidateID)
	return &RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

// candidateLogUpToDateLocked implements the "up-to-date" comparison from
// Raft §5.4.1: higher last-entry term wins outright; on a tie, longer log
// wins. Must be called with n.mu held.
func (n *Node) candidateLogUpToDateLocked(lastLogIndex, lastLogTerm uint64) bool {
	myLastIdx, myLastTerm := n.lastLogIndexAndTermLocked()
	if lastLogTerm != myLastTerm {
		return lastLogTerm > myLastTerm
	}
	return lastLogIndex >= myLastIdx
}

// lastLogIndexAndTermLocked returns the index/term of the last log entry.
// Must be called with n.mu held. log[0] is always the sentinel (0, 0), so
// this is well-defined even on a brand-new node.
func (n *Node) lastLogIndexAndTermLocked() (uint64, uint64) {
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
}
