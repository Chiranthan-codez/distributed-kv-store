package storage

import (
	"path/filepath"
	"testing"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
)

func TestFilePersister_SaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	p, err := NewFilePersister(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("NewFilePersister: %v", err)
	}

	want := raft.PersistentState{
		CurrentTerm: 7,
		VotedFor:    "node2",
		Log: []raft.Entry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("PUT foo bar")},
		},
	}
	if err := p.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, err := p.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor != want.VotedFor || len(got.Log) != len(want.Log) {
		t.Fatalf("round trip mismatch: got %+v, want %+v", got, want)
	}
}

func TestFilePersister_LoadWithoutPriorSave(t *testing.T) {
	dir := t.TempDir()
	p, err := NewFilePersister(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("NewFilePersister: %v", err)
	}
	got, err := p.Load()
	if err != nil {
		t.Fatalf("Load on fresh node should not error: %v", err)
	}
	if got.CurrentTerm != 0 || got.VotedFor != "" {
		t.Fatalf("expected zero-value state for new node, got %+v", got)
	}
}
