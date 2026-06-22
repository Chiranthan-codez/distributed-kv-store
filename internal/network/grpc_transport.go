package network

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/chiranthan/distributed-kv-store/internal/raft"
	pb "github.com/chiranthan/distributed-kv-store/proto"
)

// GRPCTransport implements raft.Transport over real gRPC connections. It's
// the production counterpart to the in-process fake transports used in
// every test so far — same interface, so internal/raft's consensus logic
// is completely unaware which one it's talking to.
//
// Connections are lazily dialed and cached (sync.Once-protected per peer)
// rather than dialed once up front, so a node can start up even if some
// peers aren't reachable yet — common during cluster bring-up.
type GRPCTransport struct {
	mu    sync.Mutex
	addrs map[string]string // peerID -> "host:port"
	conns map[string]*grpc.ClientConn
}

// NewGRPCTransport creates a transport that knows how to reach every peer
// in addrs (peerID -> address), but doesn't dial any of them until first use.
func NewGRPCTransport(addrs map[string]string) *GRPCTransport {
	return &GRPCTransport{
		addrs: addrs,
		conns: make(map[string]*grpc.ClientConn),
	}
}

// getConn returns a cached connection to peerID, dialing lazily on first
// use. gRPC connections are safe for concurrent use and handle their own
// reconnection, so caching one per peer for the transport's lifetime is the
// right granularity — no need to redial per RPC.
func (t *GRPCTransport) getConn(peerID string) (*grpc.ClientConn, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if conn, ok := t.conns[peerID]; ok {
		return conn, nil
	}
	addr, ok := t.addrs[peerID]
	if !ok {
		return nil, fmt.Errorf("network: no known address for peer %s", peerID)
	}
	// NewClient (rather than the older DialContext) connects lazily and
	// non-blocking: it returns immediately and connects in the background,
	// which is what we want for a Raft cluster bringing up multiple nodes
	// concurrently — one node being slow to start shouldn't block another.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("network: dial %s (%s): %w", peerID, addr, err)
	}
	t.conns[peerID] = conn
	return conn, nil
}

// Close tears down all cached connections. Call on node shutdown.
func (t *GRPCTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var firstErr error
	for id, conn := range t.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing conn to %s: %w", id, err)
		}
	}
	return firstErr
}

func (t *GRPCTransport) SendRequestVote(ctx context.Context, peerID string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	conn, err := t.getConn(peerID)
	if err != nil {
		return nil, err
	}
	client := pb.NewRaftServiceClient(conn)

	resp, err := client.RequestVote(ctx, &pb.RequestVoteArgs{
		Term:         args.Term,
		CandidateId:  args.CandidateID,
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{
		Term:        resp.Term,
		VoteGranted: resp.VoteGranted,
	}, nil
}

func (t *GRPCTransport) SendAppendEntries(ctx context.Context, peerID string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	conn, err := t.getConn(peerID)
	if err != nil {
		return nil, err
	}
	client := pb.NewRaftServiceClient(conn)

	entries := make([]*pb.LogEntry, len(args.Entries))
	for i, e := range args.Entries {
		entries[i] = &pb.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Command: e.Command,
		}
	}

	resp, err := client.AppendEntries(ctx, &pb.AppendEntriesArgs{
		Term:         args.Term,
		LeaderId:     args.LeaderID,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: args.LeaderCommit,
	})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{
		Term:          resp.Term,
		Success:       resp.Success,
		ConflictIndex: resp.ConflictIndex,
		ConflictTerm:  resp.ConflictTerm,
	}, nil
}
