package monitoring

import (
	"github.com/chiranthan/distributed-kv-store/internal/raft"
)

// NodeMetrics is a point-in-time snapshot of one node's observable state —
// exactly the fields the original spec calls for: current leader, current
// term, node state, number of replicated logs, commit index, applied
// index. It's a plain struct, not a live object, so callers (HTTP
// handlers, tests) never have to worry about it changing out from under
// them or needing to hold any lock.
type NodeMetrics struct {
	NodeID       string `json:"node_id"`
	State        string `json:"state"` // "Follower" | "Candidate" | "Leader"
	Term         uint64 `json:"term"`
	LeaderHint   string `json:"leader_hint"` // best-known current leader id, "" if unknown
	LogLength    uint64 `json:"log_length"`  // number of replicated log entries (excludes the sentinel)
	CommitIndex  uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
}

// Collector produces a NodeMetrics snapshot on demand by reading a
// raft.Node's exported accessors. It deliberately holds no state of its
// own and takes no lock beyond what each individual accessor call already
// does internally — there's no "snapshot consistency across fields"
// guarantee here (term and commitIndex could theoretically be read a few
// nanoseconds apart, mid-update), which is the right tradeoff for a
// metrics/debugging endpoint: it needs to be cheap and non-blocking, not
// transactionally exact.
type Collector struct {
	nodeID string
	node   *raft.Node
}

// NewCollector builds a Collector for one node.
func NewCollector(nodeID string, node *raft.Node) *Collector {
	return &Collector{nodeID: nodeID, node: node}
}

// Snapshot reads the node's current observable state.
func (c *Collector) Snapshot() NodeMetrics {
	state, term := c.node.State()
	return NodeMetrics{
		NodeID:       c.nodeID,
		State:        state.String(),
		Term:         term,
		LeaderHint:   c.node.LeaderHint(),
		LogLength:    c.node.LogLength(),
		CommitIndex:  c.node.CommitIndex(),
		AppliedIndex: c.node.LastAppliedIndex(),
	}
}
