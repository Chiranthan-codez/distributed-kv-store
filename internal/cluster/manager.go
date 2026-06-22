package cluster

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
	"github.com/chiranthan/distributed-kv-store/internal/storage"
)

// NotLeaderError is returned by every write/read operation when this node
// isn't currently the leader. LeaderHint carries the best-known current
// leader id (may be stale or empty) so Phase 4's client SDK can redirect.
type NotLeaderError struct {
	LeaderHint string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderHint == "" {
		return "not leader; current leader unknown"
	}
	return fmt.Sprintf("not leader; current leader hint: %q", e.LeaderHint)
}

// ErrCommitTimeout means a write was accepted by Submit() but never
// observed committing within the wait window — either because this node
// lost leadership before the entry reached quorum (most common cause: a
// network blip or a competing election), or a genuine timeout. Either way,
// the caller cannot assume the write took effect and should retry (Phase 4's
// client SDK does this automatically, against whichever node is leader now).
var ErrCommitTimeout = errors.New("timed out waiting for command to commit; leadership may have changed, retry against the current leader")

// commitWaitTimeout bounds how long a write blocks before giving up. Well
// above HeartbeatInterval (so a normal commit always finishes in time) but
// short enough that a client isn't stuck for long if something's wrong.
const commitWaitTimeout = 2 * time.Second

// appliedNotice is what the apply loop delivers to a waiting writer once
// its entry's index has actually been applied to the state machine.
type appliedNotice struct {
	term uint64 // term recorded on the entry that ENDED UP at this index
}

// Manager owns the apply loop binding one raft.Node to one storage.KVStore,
// and is the type cmd/node actually runs. Every node in the cluster —
// leader and followers alike — runs a Manager, because every node must keep
// its own KVStore caught up to the replicated log even though only the
// leader serves client reads/writes.
type Manager struct {
	node *raft.Node
	kv   *storage.KVStore
	log  raft.Logger

	mu      sync.Mutex
	pending map[uint64]chan appliedNotice

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewManager creates a Manager and immediately starts its apply loop. The
// caller is still responsible for calling node.Start() separately — Manager
// only owns the apply side, not the Raft node's own election/heartbeat
// goroutines (kept separate so each piece is independently testable).
func NewManager(node *raft.Node, kv *storage.KVStore, logger raft.Logger) *Manager {
	m := &Manager{
		node:    node,
		kv:      kv,
		log:     logger,
		pending: make(map[uint64]chan appliedNotice),
		stopCh:  make(chan struct{}),
	}
	go m.runApplyLoop()
	return m
}

// Stop terminates the apply loop. Does not stop the underlying raft.Node —
// callers own that lifecycle separately. Safe to call more than once.
func (m *Manager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
}

// runApplyLoop is the SINGLE goroutine that ever calls kv.Apply(). That's
// not incidental — applying commits strictly in commit order, one at a
// time, from one goroutine, is exactly what makes every node's KVStore
// deterministically converge to the same state. Parallelizing this would
// reintroduce the very ordering bugs Raft exists to prevent.
func (m *Manager) runApplyLoop() {
	for {
		select {
		case msg, ok := <-m.node.ApplyChannel():
			if !ok {
				return
			}
			cmd, err := storage.DecodeCommand(msg.Command)
			if err != nil {
				m.log.Warnf("failed to decode command at index %d: %v", msg.Index, err)
			} else if err := m.kv.Apply(msg.Index, cmd); err != nil {
				m.log.Warnf("failed to apply command at index %d: %v", msg.Index, err)
			}

			m.mu.Lock()
			if ch, waiting := m.pending[msg.Index]; waiting {
				ch <- appliedNotice{term: msg.Term}
				delete(m.pending, msg.Index)
			}
			m.mu.Unlock()

		case <-m.stopCh:
			return
		}
	}
}

// submitAndWait proposes cmd through Raft and blocks until either: the
// entry at the returned index is actually applied (success, assuming the
// applied entry's term matches what we submitted — see below), the wait
// times out, or the Manager is stopped.
//
// Why check the term on the way back out: it's possible to Submit() an
// entry, then lose leadership before it commits, and have a DIFFERENT
// leader's entry end up at that same index instead (this node's uncommitted
// entry gets silently discarded — see Phase 2's conflict resolution). The
// apply loop has no way to know that happened except by comparing terms:
// if the entry that eventually gets applied at our index carries a
// different term than the one we submitted with, our command was never
// actually committed at all.
func (m *Manager) submitAndWait(cmd storage.Command) error {
	data, err := cmd.Encode()
	if err != nil {
		return err
	}

	m.mu.Lock()
	idx, term, isLeader := m.node.Submit(data)
	if !isLeader {
		m.mu.Unlock()
		return &NotLeaderError{LeaderHint: m.node.LeaderHint()}
	}
	ch := make(chan appliedNotice, 1)
	m.pending[idx] = ch
	m.mu.Unlock()

	select {
	case notice := <-ch:
		if notice.term != term {
			return ErrCommitTimeout
		}
		return nil
	case <-time.After(commitWaitTimeout):
		m.mu.Lock()
		delete(m.pending, idx)
		m.mu.Unlock()
		return ErrCommitTimeout
	case <-m.stopCh:
		return ErrCommitTimeout
	}
}

// Put replicates a PUT through the cluster and blocks until committed.
// Returns NotLeaderError if this node isn't the leader.
func (m *Manager) Put(key, value string) error {
	return m.submitAndWait(storage.Command{Op: storage.OpPut, Key: key, Value: value})
}

// Delete replicates a DELETE through the cluster and blocks until committed.
func (m *Manager) Delete(key string) error {
	return m.submitAndWait(storage.Command{Op: storage.OpDelete, Key: key})
}

// Get serves a read directly from this node's local KVStore — WITHOUT going
// through the Raft log (see the consistency note in storage/command.go).
// Only the leader serves reads; followers return NotLeaderError so a client
// never reads from a node that might be arbitrarily behind.
func (m *Manager) Get(key string) (value string, found bool, err error) {
	if state, _ := m.node.State(); state != raft.Leader {
		return "", false, &NotLeaderError{LeaderHint: m.node.LeaderHint()}
	}
	v, ok := m.kv.Get(key)
	return v, ok, nil
}

// Store returns a full snapshot of all keys (the STORE command), again
// served only by the leader for the same reason as Get.
func (m *Manager) Store() (map[string]string, error) {
	if state, _ := m.node.State(); state != raft.Leader {
		return nil, &NotLeaderError{LeaderHint: m.node.LeaderHint()}
	}
	return m.kv.Dump(), nil
}
