package storage

import "encoding/json"

// Op identifies which KV operation a Command represents.
type Op string

const (
	OpPut    Op = "PUT"
	OpGet    Op = "GET" // never actually goes through the log (see note below) — kept for completeness/tests
	OpDelete Op = "DELETE"
)

// Command is what gets serialized into Entry.Command and replicated through
// the Raft log. It's intentionally a flat, simple struct — JSON over a tiny
// fixed schema is plenty fast at the scale this project targets, and (unlike
// a binary format) it's trivial to eyeball in logs/snapshots while debugging.
//
// Note on reads: GET is NOT submitted through Raft in this implementation.
// Going through the log for reads would mean every read pays replication
// latency, which defeats much of the point of a fast KV store. Phase 1's
// leader-election guarantee already tells us which node is leader; Phase 10
// adds ReadIndex/leader-leases to make leader-local reads provably
// linearizable. For now, GET is served directly from the leader's KVStore —
// documented here as a known, deliberate consistency tradeoff, not an
// oversight.
type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"` // unused for DELETE
}

// Encode serializes a Command to the bytes that get stored in Entry.Command.
func (c Command) Encode() ([]byte, error) {
	return json.Marshal(c)
}

// DecodeCommand is the inverse of Encode, used by the state machine when
// applying entries it reads off ApplyChannel().
func DecodeCommand(data []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return Command{}, err
	}
	return c, nil
}
