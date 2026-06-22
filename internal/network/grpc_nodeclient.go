package network

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/chiranthan/distributed-kv-store/internal/client"
	pb "github.com/chiranthan/distributed-kv-store/proto"
)

// GRPCNodeClient implements client.NodeClient over a real gRPC connection
// to one node's KVService. This is what client.DialFunc produces in
// production; Phase 4's tests use an in-process fake satisfying the exact
// same interface instead.
type GRPCNodeClient struct {
	conn *grpc.ClientConn
	kv   pb.KVServiceClient
}

// DialNode connects to a single node's KVService at address. Intended to be
// passed as a client.DialFunc:
//
//	c, err := client.NewClient(peerAddrs, network.DialNode)
func DialNode(id, address string) (client.NodeClient, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &GRPCNodeClient{conn: conn, kv: pb.NewKVServiceClient(conn)}, nil
}

func (g *GRPCNodeClient) Close() error {
	return g.conn.Close()
}

func (g *GRPCNodeClient) Put(ctx context.Context, key, value string) error {
	resp, err := g.kv.Put(ctx, &pb.PutRequest{Key: key, Value: value})
	if err != nil {
		return err // transport-level failure (unreachable, etc.) — no redirect hint available
	}
	return responseToErr(resp.Success, resp.IsLeader, resp.LeaderHint, resp.Error)
}

func (g *GRPCNodeClient) Get(ctx context.Context, key string) (string, bool, error) {
	resp, err := g.kv.Get(ctx, &pb.GetRequest{Key: key})
	if err != nil {
		return "", false, err
	}
	if err := responseToErr(resp.Success, resp.IsLeader, resp.LeaderHint, resp.Error); err != nil {
		return "", false, err
	}
	return resp.Value, resp.Found, nil
}

func (g *GRPCNodeClient) Delete(ctx context.Context, key string) error {
	resp, err := g.kv.Delete(ctx, &pb.DeleteRequest{Key: key})
	if err != nil {
		return err
	}
	return responseToErr(resp.Success, resp.IsLeader, resp.LeaderHint, resp.Error)
}

// responseToErr translates the proto response's success/is_leader/
// leader_hint/error fields into either nil (success) or an error the
// client SDK's retry logic can act on — a *client.RedirectError when the
// node says it isn't the leader, or a plain error otherwise.
func responseToErr(success, isLeader bool, leaderHint, errMsg string) error {
	if success {
		return nil
	}
	if !isLeader {
		return &client.RedirectError{LeaderHint: leaderHint}
	}
	if errMsg != "" {
		return errors.New(errMsg)
	}
	return errors.New("network: request failed with no error message")
}
