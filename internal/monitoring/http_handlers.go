package monitoring

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// NewStatusHandler returns an http.Handler serving a JSON snapshot of the
// node's current state — meant for a human (or a quick curl during a demo)
// to read directly, as opposed to /metrics below, which is meant for a
// scraper.
func NewStatusHandler(collector *Collector) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshot := collector.Snapshot()
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		if err := enc.Encode(snapshot); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
}

// NewPrometheusHandler returns an http.Handler serving the node's metrics
// in Prometheus's plain-text exposition format — so this node can be added
// to a standard Prometheus scrape config with zero additional glue, the
// same way any other Go service would be.
//
// Hand-rolled rather than pulling in the official client_golang library:
// the format itself is a handful of well-documented lines of plain text,
// and adding a real dependency (with ITS OWN dependency tree) for six
// gauges would be a worse tradeoff than just emitting the format directly —
// the kind of judgment call worth being able to explain rather than
// reflexively reaching for a library.
func NewPrometheusHandler(collector *Collector) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m := collector.Snapshot()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")

		writeGauge(w, "raft_term", "Current Raft term this node believes it is in.", m.Term, m.NodeID)
		writeGauge(w, "raft_state", "Node state as an enum: 0=Follower, 1=Candidate, 2=Leader.", stateToInt(m.State), m.NodeID)
		writeGauge(w, "raft_log_length", "Number of replicated log entries (excludes the sentinel).", m.LogLength, m.NodeID)
		writeGauge(w, "raft_commit_index", "Highest log index known to be committed.", m.CommitIndex, m.NodeID)
		writeGauge(w, "raft_applied_index", "Highest log index applied to the state machine.", m.AppliedIndex, m.NodeID)
		writeGauge(w, "raft_is_leader", "1 if this node currently believes it is the leader, else 0.", isLeaderInt(m.State), m.NodeID)
	})
}

func writeGauge(w http.ResponseWriter, name, help string, value uint64, nodeID string) {
	fmt.Fprintf(w, "# HELP %s %s\n", name, help)
	fmt.Fprintf(w, "# TYPE %s gauge\n", name)
	fmt.Fprintf(w, "%s{node=%q} %d\n", name, nodeID, value)
}

func stateToInt(state string) uint64 {
	switch state {
	case "Follower":
		return 0
	case "Candidate":
		return 1
	case "Leader":
		return 2
	default:
		return 0
	}
}

func isLeaderInt(state string) uint64 {
	if state == "Leader" {
		return 1
	}
	return 0
}
