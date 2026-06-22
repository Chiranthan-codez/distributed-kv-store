package raft

// IMPORTANT INVARIANT (until Phase 10 adds snapshotting/log compaction):
// log[i].Index == i for every i. The sentinel at log[0] (Index 0, Term 0)
// means a log of length 1 represents "no entries yet". This lets every
// lookup below be a direct slice index instead of a search. Once Phase 10
// introduces InstallSnapshot and compacts old entries away, this invariant
// breaks and these helpers gain a `firstIndex` offset — that's the only
// place that change will need to happen, which is the point of centralizing
// the index math here.

// entryAtLocked returns the entry at the given index, or (Entry{}, false) if
// idx is out of range (already compacted away, or doesn't exist yet).
// Must be called with n.mu held.
func (n *Node) entryAtLocked(idx uint64) (Entry, bool) {
	if idx >= uint64(len(n.log)) {
		return Entry{}, false
	}
	return n.log[idx], true
}

// termAtLocked returns the term of the entry at idx, or 0 if out of range.
func (n *Node) termAtLocked(idx uint64) uint64 {
	e, ok := n.entryAtLocked(idx)
	if !ok {
		return 0
	}
	return e.Term
}

// firstIndexOfTermLocked finds the lowest index whose entry has the given
// term. Used by the conflict-index optimization in HandleAppendEntries: when
// rejecting due to a term mismatch at PrevLogIndex, telling the leader the
// FIRST index of the conflicting term lets it skip straight past that whole
// term's entries on retry, rather than backing off one index per RPC.
func (n *Node) firstIndexOfTermLocked(term uint64) uint64 {
	for i := uint64(1); i < uint64(len(n.log)); i++ {
		if n.log[i].Term == term {
			return i
		}
	}
	return 0
}

// truncateAndAppendLocked overwrites everything from startIndex onward with
// newEntries. This is called once the leader's PrevLogIndex/PrevLogTerm have
// been confirmed to match — any existing entries at/after startIndex are by
// definition either identical to newEntries (common case, no-op effectively)
// or leftover from a different, now-abandoned leader's term and must be
// discarded (Raft §5.3: "If an existing entry conflicts with a new one ...
// delete the existing entry and all that follow it").
func (n *Node) truncateAndAppendLocked(startIndex uint64, newEntries []Entry) {
	if startIndex < uint64(len(n.log)) {
		n.log = n.log[:startIndex]
	}
	n.log = append(n.log, newEntries...)
}

// lastIndexLocked is a convenience wrapper used throughout replication code.
func (n *Node) lastIndexLocked() uint64 {
	return uint64(len(n.log) - 1)
}
