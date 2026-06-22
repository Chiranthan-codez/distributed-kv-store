package storage

import "sync"

// KVStore is the replicated state machine. Every node in the cluster runs
// its own KVStore and applies the SAME sequence of committed commands in
// the SAME order (that's the entire point of Raft) — so every node's
// KVStore converges to an identical map, deterministically.
//
// KVStore itself knows nothing about Raft, leadership, or networking. It
// only knows how to apply commands and answer reads. That separation is
// deliberate: it's independently unit-testable (see kvstore_test.go) without
// spinning up any cluster machinery at all.
type KVStore struct {
	mu   sync.RWMutex
	data map[string]string

	// appliedIndex tracks the highest log index applied so far, purely for
	// observability/debugging (Phase 8) and so tests can assert "this store
	// has caught up to index N" without reaching into Raft internals.
	appliedIndex uint64
}

// NewKVStore returns an empty store.
func NewKVStore() *KVStore {
	return &KVStore{data: make(map[string]string)}
}

// Apply executes a single committed command against the store. It is NOT
// safe to call concurrently with itself (the apply loop in
// internal/cluster/manager.go calls this from a single goroutine, in commit
// order — that ordering guarantee is what makes replication deterministic).
// It IS safe to call concurrently with Get/Dump (protected by mu).
func (kv *KVStore) Apply(index uint64, cmd Command) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch cmd.Op {
	case OpPut:
		kv.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(kv.data, cmd.Key)
	case OpGet:
		// GET commands should never actually be submitted through Raft
		// (see command.go) but applying one is a harmless no-op rather
		// than an error, in case a stray one ever does show up — no reason
		// to crash the state machine apply loop over a read.
	}
	if index > kv.appliedIndex {
		kv.appliedIndex = index
	}
	return nil
}

// Get reads a key directly (does NOT go through Raft — see the consistency
// note in command.go). found=false means the key doesn't exist.
func (kv *KVStore) Get(key string) (value string, found bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

// Dump returns a snapshot copy of the entire store (the STORE command).
// Returns a copy, not the live map, so callers can't mutate internal state
// and so the lock isn't held any longer than the copy itself takes.
func (kv *KVStore) Dump() map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	out := make(map[string]string, len(kv.data))
	for k, v := range kv.data {
		out[k] = v
	}
	return out
}

// AppliedIndex returns the highest log index applied so far.
func (kv *KVStore) AppliedIndex() uint64 {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return kv.appliedIndex
}
