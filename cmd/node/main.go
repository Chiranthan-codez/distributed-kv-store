// Command node runs a single distributed-kv-store cluster member. Each
// node is started independently (see the Docker Compose file or the
// example commands below) and discovers/elects a leader among its peers
// via Raft.
//
// Example (run in three separate terminals for a 3-node local cluster):
//
//	go run ./cmd/node --id=node1 --listen=:8001 \
//	    --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
//	    --data-dir=./data/node1
//
//	go run ./cmd/node --id=node2 --listen=:8002 \
//	    --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
//	    --data-dir=./data/node2
//
//	go run ./cmd/node --id=node3 --listen=:8003 \
//	    --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
//	    --data-dir=./data/node3
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"google.golang.org/grpc"

	"github.com/chiranthan/distributed-kv-store/internal/boltstore"
	"github.com/chiranthan/distributed-kv-store/internal/cluster"
	"github.com/chiranthan/distributed-kv-store/internal/monitoring"
	"github.com/chiranthan/distributed-kv-store/internal/network"
	"github.com/chiranthan/distributed-kv-store/internal/raft"
	"github.com/chiranthan/distributed-kv-store/internal/storage"
	pb "github.com/chiranthan/distributed-kv-store/proto"
)

func main() {
	var (
		id          = flag.String("id", "", "this node's id (must match a key in --peers), e.g. node1")
		listen      = flag.String("listen", ":8001", "address to listen on for gRPC, e.g. :8001")
		peersRaw    = flag.String("peers", "", "comma-separated id=address pairs for ALL nodes including self, e.g. node1=localhost:8001,node2=localhost:8002")
		dataDir     = flag.String("data-dir", "./data", "directory for this node's persisted Raft state")
		storageKind = flag.String("storage", "bolt", "persistence backend: 'bolt' (default, BoltDB) or 'json' (Phase 1's simple file persister)")
		metricsAddr = flag.String("metrics-listen", "", "address to serve /status and /metrics on, e.g. :9001 (disabled if empty)")
	)
	flag.Parse()

	if *id == "" || *peersRaw == "" {
		fmt.Fprintln(os.Stderr, "usage: node --id=<id> --listen=<addr> --peers=<id=addr,...> [--data-dir=<dir>]")
		os.Exit(1)
	}

	allPeers, err := parsePeers(*peersRaw)
	if err != nil {
		log.Fatalf("parsing --peers: %v", err)
	}
	if _, ok := allPeers[*id]; !ok {
		log.Fatalf("--id=%s not found in --peers (%v)", *id, allPeers)
	}

	// Raft's Config.Peers must exclude self — everyone else is a peer.
	otherPeers := make(map[string]string, len(allPeers)-1)
	for peerID, addr := range allPeers {
		if peerID != *id {
			otherPeers[peerID] = addr
		}
	}

	logger := monitoring.NewConsoleLogger()

	persister, err := newPersister(*storageKind, *dataDir)
	if err != nil {
		log.Fatalf("creating persister: %v", err)
	}
	if closer, ok := persister.(interface{ Close() error }); ok {
		defer closer.Close()
	}

	transport := network.NewGRPCTransport(otherPeers)
	defer transport.Close()

	cfg := raft.DefaultConfig(*id, otherPeers)
	node, err := raft.NewNode(cfg, persister, transport, logger)
	if err != nil {
		log.Fatalf("creating raft node: %v", err)
	}

	kv := storage.NewKVStore()
	manager := cluster.NewManager(node, kv, logger)

	node.Start()
	defer node.Stop()
	defer manager.Stop()

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listening on %s: %v", *listen, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRaftServiceServer(grpcServer, network.NewRaftServer(node))
	pb.RegisterKVServiceServer(grpcServer, network.NewKVServer(manager))

	logger.Infof("[%s] listening on %s, peers=%v", *id, *listen, otherPeers)

	if *metricsAddr != "" {
		collector := monitoring.NewCollector(*id, node)
		mux := http.NewServeMux()
		mux.Handle("/status", monitoring.NewStatusHandler(collector))
		mux.Handle("/metrics", monitoring.NewPrometheusHandler(collector))
		metricsServer := &http.Server{Addr: *metricsAddr, Handler: mux}
		go func() {
			logger.Infof("[%s] serving /status and /metrics on %s", *id, *metricsAddr)
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Warnf("[%s] metrics server error: %v", *id, err)
			}
		}()
		defer metricsServer.Close()
	}

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	// Block until interrupted, then shut down cleanly.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Infof("[%s] shutting down", *id)
	grpcServer.GracefulStop()
}

// parsePeers parses "id1=addr1,id2=addr2,..." into a map.
func parsePeers(raw string) (map[string]string, error) {
	result := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, fmt.Errorf("invalid peer entry %q, expected id=address", pair)
		}
		result[parts[0]] = parts[1]
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("no peers parsed from %q", raw)
	}
	return result, nil
}

// newPersister builds the raft.Storage implementation selected by
// --storage. Both options satisfy the exact same interface — see
// internal/raft/transport.go's Storage interface and Phase 6's README
// section for why that makes this a one-function decision rather than a
// codebase-wide one.
func newPersister(kind, dataDir string) (raft.Storage, error) {
	switch kind {
	case "bolt":
		return boltstore.NewBoltPersister(filepath.Join(dataDir, "raft.db"))
	case "json":
		return storage.NewFilePersister(filepath.Join(dataDir, "raft-state.json"))
	default:
		return nil, fmt.Errorf("unknown --storage %q (expected 'bolt' or 'json')", kind)
	}
}
