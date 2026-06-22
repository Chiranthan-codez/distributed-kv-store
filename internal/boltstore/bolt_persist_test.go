package boltstore

import (
	"path/filepath"
	"testing"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
)

func TestBoltPersister_SaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	p, err := NewBoltPersister(filepath.Join(dir, "raft.db"))
	if err != nil {
		t.Fatalf("NewBoltPersister: %v", err)
	}
	defer p.Close()

	want := raft.PersistentState{
		CurrentTerm: 7,
		VotedFor:    "node2",
		Log: []raft.Entry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("PUT foo bar")},
			{Index: 2, Term: 1, Command: []byte("DELETE foo")},
		},
	}
	if err := p.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, err := p.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor != want.VotedFor {
		t.Fatalf("metadata mismatch: got term=%d votedFor=%q, want term=%d votedFor=%q",
			got.CurrentTerm, got.VotedFor, want.CurrentTerm, want.VotedFor)
	}
	if len(got.Log) != len(want.Log) {
		t.Fatalf("log length mismatch: got %d, want %d", len(got.Log), len(want.Log))
	}
	for i := range want.Log {
		if got.Log[i].Index != want.Log[i].Index ||
			got.Log[i].Term != want.Log[i].Term ||
			string(got.Log[i].Command) != string(want.Log[i].Command) {
			t.Fatalf("log[%d] mismatch: got %+v, want %+v", i, got.Log[i], want.Log[i])
		}
	}
}

// TestBoltPersister_SurvivesCloseAndReopen is the test that actually
// justifies this whole phase: persistence is only meaningful if it
// survives the process actually going away and coming back, not just a
// Save-then-Load within the same open *bolt.DB handle.
func TestBoltPersister_SurvivesCloseAndReopen(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "raft.db")

	p1, err := NewBoltPersister(dbPath)
	if err != nil {
		t.Fatalf("NewBoltPersister (first open): %v", err)
	}
	want := raft.PersistentState{
		CurrentTerm: 3,
		VotedFor:    "node1",
		Log: []raft.Entry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 2, Command: []byte("PUT a 1")},
		},
	}
	if err := p1.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := p1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Re-open as if the process had crashed and restarted.
	p2, err := NewBoltPersister(dbPath)
	if err != nil {
		t.Fatalf("NewBoltPersister (reopen): %v", err)
	}
	defer p2.Close()

	got, err := p2.Load()
	if err != nil {
		t.Fatalf("Load after reopen: %v", err)
	}
	if got.CurrentTerm != 3 || got.VotedFor != "node1" || len(got.Log) != 2 {
		t.Fatalf("state did not survive close/reopen: got %+v", got)
	}
}

// TestBoltPersister_LogOrderPreserved verifies entries come back in
// ascending index order regardless of insertion order — this matters
// because boltEntryKey's big-endian encoding is what makes BoltDB's
// natural key ordering line up with numeric index ordering.
func TestBoltPersister_LogOrderPreserved(t *testing.T) {
	dir := t.TempDir()
	p, err := NewBoltPersister(filepath.Join(dir, "raft.db"))
	if err != nil {
		t.Fatalf("NewBoltPersister: %v", err)
	}
	defer p.Close()

	// Indices large enough to matter if byte ordering were naive
	// (e.g. lexicographic string comparison instead of big-endian uint64).
	log := []raft.Entry{
		{Index: 0, Term: 0},
		{Index: 1, Term: 1},
		{Index: 9, Term: 1},
		{Index: 10, Term: 1},
		{Index: 255, Term: 1},
		{Index: 256, Term: 1},
	}
	if err := p.Save(raft.PersistentState{Log: log}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, err := p.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(got.Log) != len(log) {
		t.Fatalf("got %d entries, want %d", len(got.Log), len(log))
	}
	for i, e := range got.Log {
		if e.Index != log[i].Index {
			t.Fatalf("entry %d out of order: got index %d, want %d", i, e.Index, log[i].Index)
		}
	}
}

// TestBoltPersister_LoadOnFreshDBReturnsZeroValue mirrors FilePersister's
// equivalent test: a brand-new node should see zero-value state, not an
// error.
func TestBoltPersister_LoadOnFreshDBReturnsZeroValue(t *testing.T) {
	dir := t.TempDir()
	p, err := NewBoltPersister(filepath.Join(dir, "raft.db"))
	if err != nil {
		t.Fatalf("NewBoltPersister: %v", err)
	}
	defer p.Close()

	got, err := p.Load()
	if err != nil {
		t.Fatalf("Load on fresh db should not error: %v", err)
	}
	if got.CurrentTerm != 0 || got.VotedFor != "" || len(got.Log) != 0 {
		t.Fatalf("expected zero-value state, got %+v", got)
	}
}
