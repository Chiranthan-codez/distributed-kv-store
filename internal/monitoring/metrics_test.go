package monitoring

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
)

// fakeStorage is a minimal in-memory raft.Storage, just enough to
// construct a real *raft.Node for these tests without any disk I/O.
type fakeStorage struct {
	state raft.PersistentState
}

func (f *fakeStorage) Save(s raft.PersistentState) error {
	f.state = s
	return nil
}

func (f *fakeStorage) Load() (raft.PersistentState, error) {
	return f.state, nil
}

// fakeTransportForTest implements raft.Transport but is never actually
// invoked in these tests: every node here is built with an EMPTY peers
// map, so raft.Node has no one to send RPCs to in the first place. These
// tests only care about a single node's own observable state (term, log
// length, etc.) — multi-node consensus behavior is already covered
// exhaustively by internal/raft's own test suite.
type fakeTransportForTest struct{}

func (fakeTransportForTest) SendRequestVote(ctx context.Context, peerID string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, nil
}

func (fakeTransportForTest) SendAppendEntries(ctx context.Context, peerID string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return nil, nil
}

func timeoutAfterMs(ms int) <-chan time.Time {
	return time.After(time.Duration(ms) * time.Millisecond)
}

type quietLogger struct{}

func (quietLogger) Infof(format string, args ...interface{}) {}
func (quietLogger) Warnf(format string, args ...interface{}) {}

func TestCollector_SnapshotReflectsRealNodeState(t *testing.T) {
	node, err := raft.NewNode(raft.DefaultConfig("node1", map[string]string{}), &fakeStorage{}, fakeTransportForTest{}, quietLogger{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}

	collector := NewCollector("node1", node)
	snap := collector.Snapshot()

	if snap.NodeID != "node1" {
		t.Errorf("NodeID = %q, want node1", snap.NodeID)
	}
	if snap.State != "Follower" {
		t.Errorf("State = %q, want Follower (brand new node)", snap.State)
	}
	if snap.Term != 0 {
		t.Errorf("Term = %d, want 0 (brand new node)", snap.Term)
	}
	if snap.LogLength != 0 {
		t.Errorf("LogLength = %d, want 0 (brand new node, sentinel excluded)", snap.LogLength)
	}
}

// TestCollector_SnapshotAfterSubmit verifies the metrics actually move when
// the underlying node does real work — a single-node "cluster" (zero
// peers) commits its own submitted entries immediately, which is the
// simplest way to exercise LogLength/CommitIndex/AppliedIndex moving
// together without needing a multi-node setup.
func TestCollector_SnapshotAfterSubmit(t *testing.T) {
	node, err := raft.NewNode(raft.DefaultConfig("solo", map[string]string{}), &fakeStorage{}, fakeTransportForTest{}, quietLogger{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	defer node.Stop()

	// Force this single node to become leader without waiting on the real
	// election timer: with zero peers, the majority is 1 (itself), so
	// calling the unexported startElection path isn't needed — we can
	// just wait briefly for its own election timeout to fire naturally,
	// since with no peers to contact it wins trivially and near-instantly.
	deadlineCh := make(chan struct{})
	go func() {
		for {
			if state, _ := node.State(); state == raft.Leader {
				close(deadlineCh)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	select {
	case <-deadlineCh:
	case <-timeoutAfterMs(500):
		t.Fatal("solo node never became its own leader")
	}

	idx, _, isLeader := node.Submit([]byte("PUT a 1"))
	if !isLeader {
		t.Fatal("Submit: not leader")
	}

	collector := NewCollector("solo", node)
	snap := collector.Snapshot()
	if snap.State != "Leader" {
		t.Errorf("State = %q, want Leader", snap.State)
	}
	if snap.LogLength != idx {
		t.Errorf("LogLength = %d, want %d", snap.LogLength, idx)
	}
	if snap.CommitIndex != idx {
		t.Errorf("CommitIndex = %d, want %d (solo node commits immediately)", snap.CommitIndex, idx)
	}
}

func TestStatusHandler_ReturnsValidJSON(t *testing.T) {
	node, err := raft.NewNode(raft.DefaultConfig("node1", map[string]string{}), &fakeStorage{}, fakeTransportForTest{}, quietLogger{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	collector := NewCollector("node1", node)
	handler := NewStatusHandler(collector)

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}

	var got NodeMetrics
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("response was not valid JSON: %v\nbody: %s", err, rec.Body.String())
	}
	if got.NodeID != "node1" {
		t.Errorf("decoded NodeID = %q, want node1", got.NodeID)
	}
}

func TestPrometheusHandler_ReturnsValidExpositionFormat(t *testing.T) {
	node, err := raft.NewNode(raft.DefaultConfig("node1", map[string]string{}), &fakeStorage{}, fakeTransportForTest{}, quietLogger{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	collector := NewCollector("node1", node)
	handler := NewPrometheusHandler(collector)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	for _, want := range []string{
		"# TYPE raft_term gauge",
		`raft_term{node="node1"}`,
		"# TYPE raft_is_leader gauge",
		`raft_is_leader{node="node1"} 0`, // brand new node, not leader
	} {
		if !strings.Contains(body, want) {
			t.Errorf("response missing expected line %q\nfull body:\n%s", want, body)
		}
	}
}
