package raft

import (
	"math/rand"
	"time"
)

// NewNode constructs a Raft node in the Follower state and loads any
// persisted term/vote/log from storage. It does NOT start any goroutines —
// call Start() for that, so tests can inspect initial state first.
func NewNode(cfg Config, storage Storage, transport Transport, logger Logger) (*Node, error) {
	n := &Node{
		cfg:             cfg,
		state:           Follower,
		storage:         storage,
		transport:       transport,
		applyCh:         make(chan ApplyMsg, 256),
		electionResetCh: make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
		logger:          logger,
		nextIndex:       make(map[string]uint64),
		matchIndex:      make(map[string]uint64),
	}

	persisted, err := storage.Load()
	if err != nil {
		return nil, err
	}
	if len(persisted.Log) == 0 {
		// Sentinel entry at index 0 simplifies prevLogIndex/prevLogTerm math
		// everywhere else: there's always a "previous entry" to point to.
		persisted.Log = []Entry{{Index: 0, Term: 0}}
	}
	n.currentTerm = persisted.CurrentTerm
	n.votedFor = persisted.VotedFor
	n.log = persisted.Log

	return n, nil
}

// ApplyChannel returns the channel on which committed log entries are
// delivered to the state machine (Phase 3 consumes this).
func (n *Node) ApplyChannel() <-chan ApplyMsg {
	return n.applyCh
}

// Start launches the node's background goroutines: the election timer and,
// once elected, the heartbeat sender. Safe to call once per Node.
func (n *Node) Start() {
	go n.runElectionTimer()
}

// Stop terminates all background goroutines for this node. Safe to call
// more than once.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
	})
}

// resetElectionTimer is called whenever the node hears from a legitimate
// leader (or grants a vote) — anything that should postpone a new election.
func (n *Node) resetElectionTimer() {
	select {
	case n.electionResetCh <- struct{}{}:
	default:
		// A reset is already pending; coalescing is fine, the timer loop
		// only cares that *a* reset happened before it next fires.
	}
}

func (n *Node) randomElectionTimeout() time.Duration {
	min := n.cfg.ElectionTimeoutMin
	max := n.cfg.ElectionTimeoutMax
	return min + time.Duration(rand.Int63n(int64(max-min)))
}

// runElectionTimer is the single goroutine responsible for noticing when a
// follower or candidate has gone too long without hearing from a leader (or
// granting a vote) and should start an election. It is re-armed with a
// fresh random duration every time it fires AND every time it's reset, which
// is what gives Raft's randomized timeouts their split-vote-avoidance
// property — peers are very unlikely to time out simultaneously.
func (n *Node) runElectionTimer() {
	timer := time.NewTimer(n.randomElectionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-n.stopCh:
			return

		case <-n.electionResetCh:
			timer.Reset(n.randomElectionTimeout())

		case <-timer.C:
			n.mu.Lock()
			state := n.state
			n.mu.Unlock()

			if state != Leader {
				n.startElection()
			}
			timer.Reset(n.randomElectionTimeout())
		}
	}
}

// State returns the node's current Raft state and term (for monitoring/tests).
func (n *Node) State() (State, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state, n.currentTerm
}

// LeaderHint returns the best-known leader id, which may be empty or stale.
func (n *Node) LeaderHint() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// CommitIndex returns the highest log index known to be committed (i.e.
// replicated to a majority). Exposed for observability (Phase 8) — nothing
// inside the raft package itself needs this from the outside.
func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// LastAppliedIndex returns the highest log index applied to the state
// machine so far. Exposed for observability (Phase 8).
func (n *Node) LastAppliedIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastApplied
}

// LogLength returns the number of REAL log entries (excluding the index-0
// sentinel — see log.go's invariant comment). This is the "number of
// replicated logs" metric called for by the original spec's Phase 8.
func (n *Node) LogLength() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastIndexLocked() // sentinel is index 0, so this equals entry count
}

// persistLocked writes currentTerm/votedFor/log to storage. Must be called
// with n.mu held, and MUST complete before the caller responds to whatever
// RPC triggered the state change — this is Raft's core safety requirement.
func (n *Node) persistLocked() error {
	return n.storage.Save(PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	})
}

// becomeFollowerLocked steps down to Follower in the given term. Called when
// a node observes a higher term from any RPC, or loses an election.
func (n *Node) becomeFollowerLocked(term uint64) {
	if n.state != Follower {
		n.logger.Infof("[%s] %s -> Follower (term %d -> %d)", n.cfg.ID, n.state, n.currentTerm, term)
	}
	n.state = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.leaderID = ""
}
