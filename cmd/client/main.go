// Command client is a minimal CLI for talking to a running cluster via the
// client SDK (internal/client), demonstrating leader discovery and
// automatic failover from outside the cluster process.
//
// Example:
//
//	go run ./cmd/client \
//	    --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
//	    put user1 John
//
//	go run ./cmd/client \
//	    --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
//	    get user1
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/chiranthan/distributed-kv-store/internal/client"
	"github.com/chiranthan/distributed-kv-store/internal/network"
)

func main() {
	peersRaw := flag.String("peers", "", "comma-separated id=address pairs, e.g. node1=localhost:8001,node2=localhost:8002")
	timeout := flag.Duration("timeout", 5*time.Second, "request timeout")
	flag.Parse()

	args := flag.Args()
	if *peersRaw == "" || len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: client --peers=<id=addr,...> <put|get|delete> <key> [value]")
		os.Exit(1)
	}

	peers, err := parsePeers(*peersRaw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parsing --peers: %v\n", err)
		os.Exit(1)
	}

	c, err := client.NewClient(peers, network.DialNode)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connecting: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	cmd, key := args[0], args[1]
	switch cmd {
	case "put":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: client ... put <key> <value>")
			os.Exit(1)
		}
		if err := c.Put(ctx, key, args[2]); err != nil {
			fmt.Fprintf(os.Stderr, "put failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")

	case "get":
		value, found, err := c.Get(ctx, key)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get failed: %v\n", err)
			os.Exit(1)
		}
		if !found {
			fmt.Println("(not found)")
			return
		}
		fmt.Println(value)

	case "delete":
		if err := c.Delete(ctx, key); err != nil {
			fmt.Fprintf(os.Stderr, "delete failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")

	default:
		fmt.Fprintf(os.Stderr, "unknown command %q (expected put|get|delete)\n", cmd)
		os.Exit(1)
	}
}

func parsePeers(raw string) (map[string]string, error) {
	result := make(map[string]string)
	pairs := splitNonEmpty(raw, ',')
	for _, pair := range pairs {
		idAddr := splitNonEmpty(pair, '=')
		if len(idAddr) != 2 {
			return nil, fmt.Errorf("invalid peer entry %q, expected id=address", pair)
		}
		result[idAddr[0]] = idAddr[1]
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("no peers parsed from %q", raw)
	}
	return result, nil
}

func splitNonEmpty(s string, sep byte) []string {
	var result []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == sep {
			if i > start {
				result = append(result, s[start:i])
			}
			start = i + 1
		}
	}
	if start < len(s) {
		result = append(result, s[start:])
	}
	return result
}
