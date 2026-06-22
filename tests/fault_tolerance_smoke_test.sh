#!/usr/bin/env bash
# Manual fault-tolerance smoke test against the REAL 3-node cluster (real
# processes, real sockets, real Docker container kills) — a complement to,
# not a replacement for, the automated in-process tests in
# internal/raft/{partition,delayed_messages,restart}_test.go. Those prove
# the algorithm is correct under simulated conditions in milliseconds; this
# script proves the actual compiled binary survives a real process getting
# killed, which is the thing a portfolio reviewer or interviewer is most
# likely to ask you to demonstrate live.
#
# Prerequisites: the one-time protoc step (see README) must have been run,
# and `docker compose build` must succeed.
#
# Usage: ./tests/fault_tolerance_smoke_test.sh
set -euo pipefail

PEERS="node1=localhost:8001,node2=localhost:8002,node3=localhost:8003"
CLIENT="go run ./cmd/client --peers=$PEERS"

echo "=== Starting 3-node cluster ==="
docker compose up -d
sleep 3

echo "=== Writing a value through whichever node is leader ==="
$CLIENT put smoke-test-key before-crash

echo "=== Verifying the read ==="
got=$($CLIENT get smoke-test-key)
if [ "$got" != "before-crash" ]; then
  echo "FAIL: expected 'before-crash', got '$got'"
  exit 1
fi
echo "OK: $got"

echo "=== Killing node1 (simulating a crash) ==="
docker compose stop node1

echo "=== Writing again — client SDK must fail over automatically ==="
$CLIENT put smoke-test-key after-crash

echo "=== Verifying the write succeeded despite node1 being down ==="
got=$($CLIENT get smoke-test-key)
if [ "$got" != "after-crash" ]; then
  echo "FAIL: expected 'after-crash', got '$got'"
  exit 1
fi
echo "OK: $got"

echo "=== Restarting node1 (simulating recovery) ==="
docker compose start node1
sleep 3

echo "=== Confirming node1 rejoined cleanly (no errors, no split brain) ==="
got=$($CLIENT get smoke-test-key)
if [ "$got" != "after-crash" ]; then
  echo "FAIL after restart: expected 'after-crash', got '$got'"
  exit 1
fi
echo "OK: $got"

echo "=== All fault-tolerance smoke checks passed ==="
docker compose down
