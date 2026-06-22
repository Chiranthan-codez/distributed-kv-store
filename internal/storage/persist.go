package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
)

// FilePersister implements raft.Storage by writing the persistent state to
// a single JSON file on every Save(). It's intentionally simple — correct
// and crash-safe (via write-temp-then-rename) but not optimized for write
// throughput. Swap in BoltDB/BadgerDB later by implementing the same
// raft.Storage interface; nothing in the raft package needs to change.
type FilePersister struct {
	mu   sync.Mutex
	path string
}

// NewFilePersister returns a Storage backed by the JSON file at path. The
// containing directory is created if needed.
func NewFilePersister(path string) (*FilePersister, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return &FilePersister{path: path}, nil
}

type onDiskState struct {
	CurrentTerm uint64       `json:"current_term"`
	VotedFor    string       `json:"voted_for"`
	Log         []raft.Entry `json:"log"`
}

// Save durably persists state. It writes to a temp file in the same
// directory and renames over the destination, so a crash mid-write can
// never leave a half-written/corrupt state file behind.
func (f *FilePersister) Save(state raft.PersistentState) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	data, err := json.Marshal(onDiskState{
		CurrentTerm: state.CurrentTerm,
		VotedFor:    state.VotedFor,
		Log:         state.Log,
	})
	if err != nil {
		return err
	}

	tmp := f.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	// fsync the temp file before rename so the rename can't be reordered
	// ahead of the data actually hitting disk.
	fh, err := os.OpenFile(tmp, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := fh.Sync(); err != nil {
		fh.Close()
		return err
	}
	fh.Close()

	return os.Rename(tmp, f.path)
}

// Load reads previously persisted state, or returns zero-value state if no
// file exists yet (i.e. this is a brand-new node).
func (f *FilePersister) Load() (raft.PersistentState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	data, err := os.ReadFile(f.path)
	if os.IsNotExist(err) {
		return raft.PersistentState{}, nil
	}
	if err != nil {
		return raft.PersistentState{}, err
	}

	var on onDiskState
	if err := json.Unmarshal(data, &on); err != nil {
		return raft.PersistentState{}, err
	}
	return raft.PersistentState{
		CurrentTerm: on.CurrentTerm,
		VotedFor:    on.VotedFor,
		Log:         on.Log,
	}, nil
}
