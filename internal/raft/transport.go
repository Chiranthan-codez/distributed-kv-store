package raft

import "context"

// RequestVoteArgs/Reply and AppendEntriesArgs/Reply mirror the proto
// messages in proto/raft.proto, but as plain Go structs. This keeps the
// raft package importable and unit-testable without generated gRPC code.
// The gRPC transport (internal/network) converts to/from these.

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictIndex uint64
	ConflictTerm  uint64
}

// Transport is how a Node talks to its peers. internal/network provides a
// gRPC-backed implementation; tests use an in-process fake (see raft_test.go).
type Transport interface {
	SendRequestVote(ctx context.Context, peerID string, args *RequestVoteArgs) (*RequestVoteReply, error)
	SendAppendEntries(ctx context.Context, peerID string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}

// PersistentState is the subset of Node state that MUST be fsynced before
// the node responds to any RPC that depends on it (vote granted, entry
// appended). Losing this on crash can violate Raft's safety guarantees.
type PersistentState struct {
	CurrentTerm uint64
	VotedFor    string
	Log         []Entry
}

// Storage persists and restores PersistentState. Phase 1 ships a JSON file
// implementation (internal/storage/persist.go); BoltDB/BadgerDB can be
// swapped in later behind this same interface.
type Storage interface {
	Save(state PersistentState) error
	Load() (PersistentState, error)
}

// Logger is a tiny structured-logging seam so raft doesn't depend directly
// on internal/monitoring's concrete logger.
type Logger interface {
	Infof(format string, args ...interface{})
	Warnf(format string, args ...interface{})
}
