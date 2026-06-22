package boltstore

import (
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
)

// BoltPersister implements raft.Storage using BoltDB (go.etcd.io/bbolt) —
// the same exact interface Phase 1's FilePersister satisfies. That's the
// entire point of having defined raft.Storage as an interface up front:
// swapping the backing store is a drop-in replacement, zero changes
// anywhere else in the codebase, all the way up through cmd/node's main().
//
// Why this is a meaningful upgrade over the JSON file: every Save() in
// FilePersister rewrites the ENTIRE log to a temp file and renames it —
// O(log length) per write, regardless of how small the actual change was.
// BoltDB is a real B+tree-backed embedded store with proper transactional
// writes; appending one log entry is O(log n) in the number of entries,
// not O(n) in the total log size. For a log that grows into the
// thousands/millions of entries (exactly what happens before Phase 10's
// snapshotting kicks in to compact it), this difference matters.
type BoltPersister struct {
	db *bolt.DB
}

var (
	metaBucket   = []byte("raft_meta")
	metaKeyTerm  = []byte("current_term")
	metaKeyVoted = []byte("voted_for")
	logBucket    = []byte("raft_log")
)

// NewBoltPersister opens (creating if necessary) a BoltDB file at path.
// BoltDB takes an exclusive file lock for as long as the DB is open, so
// only one process (one raft.Node) can use a given path at a time — which
// is exactly the safety property we want: two processes can never
// accidentally both think they're the same Raft node.
func NewBoltPersister(path string) (*BoltPersister, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("opening bolt db at %s: %w", path, err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(metaBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(logBucket); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("initializing buckets: %w", err)
	}
	return &BoltPersister{db: db}, nil
}

// Close releases the file lock. Call on node shutdown.
func (b *BoltPersister) Close() error {
	return b.db.Close()
}

// boltEntryKey encodes a log index as an 8-byte big-endian key so BoltDB's
// natural lexicographic key ordering matches numeric index ordering — this
// is what makes range scans (used by Load) return entries in the correct
// order without needing to sort afterward.
func boltEntryKey(index uint64) []byte {
	key := make([]byte, 8)
	for i := 7; i >= 0; i-- {
		key[i] = byte(index)
		index >>= 8
	}
	return key
}

// Save persists currentTerm, votedFor, and the FULL log within a single
// BoltDB transaction (Update). Using one transaction for everything is
// what gives us the same crash-safety guarantee Phase 1's
// write-temp-then-rename trick gave: a crash mid-Save() can never leave
// term/votedFor and the log inconsistent with each other, because BoltDB
// either commits the whole transaction or none of it.
//
// Note this still rewrites the entire log bucket on every save, same
// complexity tradeoff as Phase 1's JSON approach for now — Phase 6's win is
// the storage engine's transactional/B+tree properties and the foundation
// for Phase 10's snapshotting, not yet an incremental-append optimization.
// (A later optimization would track and only write NEW entries since the
// last save; left as-is here to keep Save's correctness trivially obvious
// — append-only optimization is exactly the kind of change you want to
// make only once you have a benchmark showing it's needed.)
func (b *BoltPersister) Save(state raft.PersistentState) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		termBytes := make([]byte, 8)
		putUint64(termBytes, state.CurrentTerm)
		if err := meta.Put(metaKeyTerm, termBytes); err != nil {
			return err
		}
		if err := meta.Put(metaKeyVoted, []byte(state.VotedFor)); err != nil {
			return err
		}

		// Drop and recreate the log bucket rather than deleting entries
		// while iterating it — BoltDB's ForEach cursor is invalidated by
		// concurrent mutation of the same bucket, so delete-during-ForEach
		// is unsafe even within a single transaction. This is safe and,
		// since it's one bucket-level operation rather than N individual
		// deletes, no slower.
		if err := tx.DeleteBucket(logBucket); err != nil && err != bolt.ErrBucketNotFound {
			return err
		}
		logBkt, err := tx.CreateBucket(logBucket)
		if err != nil {
			return err
		}
		for _, entry := range state.Log {
			data, err := json.Marshal(entry)
			if err != nil {
				return fmt.Errorf("marshaling entry at index %d: %w", entry.Index, err)
			}
			if err := logBkt.Put(boltEntryKey(entry.Index), data); err != nil {
				return err
			}
		}
		return nil
	})
}

// Load reads back currentTerm, votedFor, and the full log, in index order.
func (b *BoltPersister) Load() (raft.PersistentState, error) {
	var state raft.PersistentState

	err := b.db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		if termBytes := meta.Get(metaKeyTerm); termBytes != nil {
			state.CurrentTerm = getUint64(termBytes)
		}
		if voted := meta.Get(metaKeyVoted); voted != nil {
			state.VotedFor = string(voted)
		}

		logBkt := tx.Bucket(logBucket)
		return logBkt.ForEach(func(k, v []byte) error {
			var entry raft.Entry
			if err := json.Unmarshal(v, &entry); err != nil {
				return fmt.Errorf("unmarshaling log entry: %w", err)
			}
			state.Log = append(state.Log, entry)
			return nil
		})
	})
	if err != nil {
		return raft.PersistentState{}, err
	}
	return state, nil
}

func putUint64(b []byte, v uint64) {
	for i := 7; i >= 0; i-- {
		b[i] = byte(v)
		v >>= 8
	}
}

func getUint64(b []byte) uint64 {
	var v uint64
	for i := 0; i < 8; i++ {
		v = v<<8 | uint64(b[i])
	}
	return v
}
