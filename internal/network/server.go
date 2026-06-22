package network

import (
	"context"
	"errors"

	"github.com/chiranthan/distributed-kv-store/internal/cluster"
	"github.com/chiranthan/distributed-kv-store/internal/raft"
	pb "github.com/chiranthan/distributed-kv-store/proto"
)

// RaftServer implements pb.RaftServiceServer by translating proto messages
// to/from the plain Go structs raft.Node's handlers actually operate on.
// It contains no consensus logic itself — every decision is made by Node;
// this type's only job is the wire-format translation.
type RaftServer struct {
	pb.UnimplementedRaftServiceServer
	node *raft.Node
}

func NewRaftServer(node *raft.Node) *RaftServer {
	return &RaftServer{node: node}
}

func (s *RaftServer) RequestVote(ctx context.Context, req *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	reply := s.node.HandleRequestVote(&raft.RequestVoteArgs{
		Term:         req.Term,
		CandidateID:  req.CandidateId,
		LastLogIndex: req.LastLogIndex,
		LastLogTerm:  req.LastLogTerm,
	})
	return &pb.RequestVoteReply{
		Term:        reply.Term,
		VoteGranted: reply.VoteGranted,
	}, nil
}

func (s *RaftServer) AppendEntries(ctx context.Context, req *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	entries := make([]raft.Entry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = raft.Entry{
			Index:   e.Index,
			Term:    e.Term,
			Command: e.Command,
		}
	}

	reply := s.node.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term:         req.Term,
		LeaderID:     req.LeaderId,
		PrevLogIndex: req.PrevLogIndex,
		PrevLogTerm:  req.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: req.LeaderCommit,
	})
	return &pb.AppendEntriesReply{
		Term:          reply.Term,
		Success:       reply.Success,
		ConflictIndex: reply.ConflictIndex,
		ConflictTerm:  reply.ConflictTerm,
	}, nil
}

// InstallSnapshot is part of the proto contract for forward-compatibility
// (Phase 10 wires this up for real). Until then it's explicitly
// unimplemented rather than silently accepted, so a premature call fails
// loudly instead of pretending to succeed.
func (s *RaftServer) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	return nil, errSnapshotNotImplemented
}

var errSnapshotNotImplemented = errors.New("network: InstallSnapshot is not implemented until Phase 10")

// KVServer implements pb.KVServiceServer, the client-facing API, by
// dispatching to cluster.Manager and translating its NotLeaderError into
// the is_leader/leader_hint fields the proto response carries (rather than
// a gRPC error — a "you're talking to the wrong node, try X" is an
// expected, routine outcome in a Raft cluster, not a server fault).
type KVServer struct {
	pb.UnimplementedKVServiceServer
	manager *cluster.Manager
}

func NewKVServer(manager *cluster.Manager) *KVServer {
	return &KVServer{manager: manager}
}

func (s *KVServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	err := s.manager.Put(req.Key, req.Value)
	var nle *cluster.NotLeaderError
	if errors.As(err, &nle) {
		return &pb.PutResponse{Success: false, IsLeader: false, LeaderHint: nle.LeaderHint}, nil
	}
	if err != nil {
		return &pb.PutResponse{Success: false, IsLeader: true, Error: err.Error()}, nil
	}
	return &pb.PutResponse{Success: true, IsLeader: true}, nil
}

func (s *KVServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	value, found, err := s.manager.Get(req.Key)
	var nle *cluster.NotLeaderError
	if errors.As(err, &nle) {
		return &pb.GetResponse{Success: false, IsLeader: false, LeaderHint: nle.LeaderHint}, nil
	}
	if err != nil {
		return &pb.GetResponse{Success: false, IsLeader: true, Error: err.Error()}, nil
	}
	return &pb.GetResponse{Success: true, IsLeader: true, Found: found, Value: value}, nil
}

func (s *KVServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	err := s.manager.Delete(req.Key)
	var nle *cluster.NotLeaderError
	if errors.As(err, &nle) {
		return &pb.DeleteResponse{Success: false, IsLeader: false, LeaderHint: nle.LeaderHint}, nil
	}
	if err != nil {
		return &pb.DeleteResponse{Success: false, IsLeader: true, Error: err.Error()}, nil
	}
	return &pb.DeleteResponse{Success: true, IsLeader: true}, nil
}
