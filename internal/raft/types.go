package raft

import (
	"sync"
	"time"
)

// State represents the three Raft server states.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Entry is a single replicated log entry. Command is an opaque, serialized
// KV operation (see internal/storage) — Raft itself doesn't interpret it.
type Entry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// Config holds the static configuration for a Raft node.
type Config struct {
	ID    string            // this node's id, e.g. "node1"
	Peers map[string]string // peerID -> address, EXCLUDING self

	// Election timeout is randomized in [ElectionTimeoutMin, ElectionTimeoutMax)
	// on every reset. This randomization is what prevents split votes from
	// recurring indefinitely.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration

	// HeartbeatInterval must be well under ElectionTimeoutMin (Raft paper
	// recommends roughly an order of magnitude) so followers reliably hear
	// from a live leader before timing out.
	HeartbeatInterval time.Duration
}

// DefaultConfig returns sane timing defaults for local/dev clusters.
func DefaultConfig(id string, peers map[string]string) Config {
	return Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
	}
}

// ApplyMsg is sent to the state machine once a log entry is committed
// (i.e. replicated to a majority) and ready to be applied.
type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// Node is a single Raft participant. All mutable state is guarded by mu;
// callers must never read/write the fields below without holding it.
type Node struct {
	mu sync.Mutex

	cfg Config

	// --- Persistent state (must survive restarts; updated via Storage) ---
	currentTerm uint64
	votedFor    string  // "" if no vote cast this term
	log         []Entry // log[0] is a sentinel with Index 0, Term 0

	// --- Volatile state, all servers ---
	state       State
	commitIndex uint64
	lastApplied uint64
	leaderID    string // best-known current leader, "" if unknown

	// --- Volatile state, leaders only (reset on election) ---
	nextIndex  map[string]uint64 // peerID -> index of next log entry to send
	matchIndex map[string]uint64 // peerID -> highest log entry known replicated

	// --- Plumbing ---
	storage   Storage   // persists currentTerm/votedFor/log
	transport Transport // sends RPCs to peers
	applyCh   chan ApplyMsg

	electionResetCh chan struct{} // signals "reset the election timer"
	stopOnce        sync.Once
	stopCh          chan struct{}

	logger Logger
}
