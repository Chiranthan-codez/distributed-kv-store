# Distributed KV Store — Phase 8: Observability

## What's implemented in Phase 8

- **New accessor methods on `raft.Node`** — `CommitIndex()`,
  `LastAppliedIndex()`, `LogLength()` — exposing exactly the metrics the
  original spec calls for (current leader, current term, node state,
  number of replicated logs, commit index, applied index) without breaking
  the package's existing encapsulation (everything else stays behind the
  mutex, untouched)
- **`internal/monitoring/metrics.go`** — `Collector`, which polls those
  accessors on demand and returns a plain `NodeMetrics` snapshot struct
- **`internal/monitoring/http_handlers.go`** — `/status` (human-readable
  JSON) and `/metrics` (hand-rolled Prometheus exposition format — no
  `client_golang` dependency needed for six gauges)
- **Structured replication logging** in the exact format the spec asked
  for: `[node1][Leader][Term=4] Replicated log index=23 to node3`
- **`cmd/node --metrics-listen=:9001`** serves both endpoints alongside the
  gRPC server

## A real bug, found by building this phase, not contrived for it

Writing a test for `Collector` against a single-node (zero-peer) cluster —
the simplest possible case, just to verify metrics move when the node does
real work — turned up a genuine, previously-undetected bug:
`startElection`'s vote-collection loop is bounded by `len(Peers)`. With zero
peers, that loop's body — which is where `becomeLeader` gets called — never
executes, even though the self-vote alone already satisfies a majority of
1. **A single-node Raft cluster could start an election, correctly count
its own vote as sufficient, and then simply never become leader.** Fixed by
checking majority-satisfaction immediately after the self-vote, before
entering the peer-bounded loop, with a dedicated regression test
(`TestSingleNodeCluster_ElectsItselfImmediately` in `internal/raft`).

Worth being honest about why this went unnoticed through 7 prior phases:
every existing test used a 3-node cluster, where this code path (majority
satisfied without needing ANY peer votes) never triggers. It took writing a
test for an unrelated feature, with an unusual cluster shape, to surface it
— a good illustration of why testing only the "main" configuration leaves
real edge cases unexamined.

## Why hand-roll the Prometheus format instead of using `client_golang`

Six gauges, a few lines of well-documented plain text per metric. Pulling
in the official Prometheus client library would mean inheriting its own
dependency tree for a problem this small — not worth it here, though it
absolutely would be once metrics grow into histograms, counters with
labels, and a real registry pattern. Knowing when NOT to reach for a
library is as much a real engineering judgment call as knowing when to.

## Tests (43 total across the runnable packages — all passing, verified across repeated runs, none under `-race` flagged)

```bash
go test ./... -race -count=1 -v
```

New in Phase 8 (`internal/monitoring`):
- `TestCollector_SnapshotReflectsRealNodeState`
- `TestCollector_SnapshotAfterSubmit` — the one that found the bug above
- `TestStatusHandler_ReturnsValidJSON`
- `TestPrometheusHandler_ReturnsValidExpositionFormat`

New in `internal/raft`:
- `TestSingleNodeCluster_ElectsItselfImmediately` — regression test for the
  bug described above

## Trying it against a real running node

```bash
go run ./cmd/node --id=node1 --listen=:8001 --metrics-listen=:9001 \
  --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
  --data-dir=./data/node1

# in another terminal:
curl localhost:9001/status
curl localhost:9001/metrics
```

---

# Distributed KV Store — Phase 7: Fault Tolerance

## What's implemented in Phase 7

- **`internal/raft/partition_test.go`** — network partition scenarios:
  a minority partition can never elect a leader; the majority side keeps
  electing/serving writes while a node is cut off; a healed partition
  reconverges to a single leader without split-brain
- **`internal/raft/delayed_messages_test.go`** — the cluster still converges
  correctly when every message is slow (but not lost), not just when
  messages are dropped outright
- **`internal/raft/restart_test.go`** — simulates a real process
  crash+restart: stops a node, constructs a **brand-new** `*raft.Node` from
  the same persisted storage (exactly what `cmd/node`'s `main()` does on
  restart), and verifies term/votedFor/log recovery, safe rejoin, and no
  double-voting
- **`tests/fault_tolerance_smoke_test.sh`** — a manual smoke test against
  the REAL compiled binary and REAL Docker containers (kill a container,
  confirm the client fails over, restart it, confirm clean rejoin) — a
  complement to the automated in-process tests, for when you want to
  demonstrate this live

## Worth describing honestly: the test infrastructure had real bugs, found by actually running things repeatedly

Writing these tests surfaced three genuine problems — in the test
*infrastructure*, not (for two of the three) the Raft implementation itself
— that only showed up by running the suite many times, not once:

1. **A real data race in `dropFrom`.** The original test transport's
   partition map was a bare `map[string]bool`, never actually mutated by
   any earlier test. The moment Phase 7's tests started calling
   `partitions.Set(...)` from the test goroutine while heartbeat goroutines
   concurrently read it, `-race` caught it immediately. Fixed with a proper
   `partitionController` type with its own mutex.

2. **A test that conflated two different scenarios.** Isolating a node and
   then asserting "it must never become Leader" is wrong if the isolated
   node *already was* the leader — a leader cut off from quorum keeps its
   own `Leader` label forever in classic Raft (there's no built-in
   "step down if I can't reach a majority" check; only the guarantee that
   it can never **commit** anything new while cut off). This surfaced as
   a real, intermittent test failure — "isolated minority node became
   leader" — about 1 run in 10, exactly the kind of bug that looks like
   flakiness but is actually a wrong assertion. Fixed by always isolating
   a follower specifically, never whichever node happens to be leader.

3. **A flawed precondition in the restart test.** In a 3-node cluster, a
   candidate only needs ONE other vote besides its own — so a follower that
   wasn't needed for that majority can genuinely still be sitting at term 0
   for a brief window after a leader is detected elsewhere, simply because
   its first heartbeat hasn't arrived yet. Asserting "every follower's term
   must already be nonzero the instant a leader exists" was asserting a
   timing coincidence as if it were an invariant. Fixed by waiting for the
   chosen follower to actually hear from the cluster before proceeding.

None of these were caught by running the tests once. They came from
running the suite 10-20 times in a row and noticing an occasional failure —
which is exactly the discipline distributed systems testing requires, and
worth describing this way (including the ones that were wrong assumptions
in the test, not bugs in the system) rather than claiming everything was
clean on the first try.

## The real safety invariant vs. a polling artifact

One specific lesson worth being able to explain: the original
`countLeaders` helper just counted nodes reporting `Leader` state and
failed if more than one. That's not quite the right check. Reading N
nodes' state one at a time (no shared lock across all of them) can observe
node A as leader at time T1 and node B as leader at time T2 > T1 without
those ever having been simultaneously true in wall-clock time — especially
right after a partition heals and a previously-isolated node's inflated
term legitimately wins a new election. The actual safety property Raft
guarantees is **"no two nodes claim leadership of the same term at the same
time"** — so `countLeaders` now returns each leader's term alongside its
id, and tests check for a genuine same-term collision (`hasSameTermSplitBrain`)
rather than treating any transient multi-read as a failure.

## Tests (38 total across the runnable packages, all passing — verified clean across 20 consecutive fresh runs, and 8 more under `-race`)

```bash
go test ./... -race -count=1 -v
```

New in Phase 7:
- `TestPartition_MinorityCannotElectLeader`
- `TestPartition_MajorityContinuesServingWrites`
- `TestPartition_HealedPartitionRejoinsWithoutSplitBrain`
- `TestDelayedMessages_ClusterStillConvergesDespiteSlowLinks`
- `TestRestart_RecoversStateAndRejoinsCluster`
- `TestRestart_LeaderRestartTriggersCleanReElection`

---

# Distributed KV Store — Phase 6: BoltDB Persistence

## What's implemented in Phase 6

- **`internal/boltstore/bolt_persist.go`** — `BoltPersister`, a second
  implementation of the exact same `raft.Storage` interface Phase 1's
  `FilePersister` satisfies, backed by BoltDB (`go.etcd.io/bbolt`) — a real
  B+tree-backed embedded transactional store, instead of a JSON file
- **`cmd/node`** now defaults to `--storage=bolt`, with `--storage=json`
  still available to fall back to Phase 1's implementation

## This phase actually got compiled and tested for real, not just type-checked

Unlike the gRPC code in Phase 5 — which needed `google.golang.org/grpc`,
unreachable from this sandbox — BoltDB's repository lives on `github.com`,
which this sandbox CAN reach. So rather than writing this blind, I:

1. `git clone`'d `go.etcd.io/bbolt` (the actively-maintained BoltDB fork)
   and its one real dependency, `golang.org/x/sys`, directly from GitHub
2. Wired them into the module via local `replace` directives
3. Actually ran `go build` and `go test -race` against the real library

All four `BoltPersister` tests genuinely pass against genuine BoltDB code in
this environment, including the one that matters most —
`TestBoltPersister_SurvivesCloseAndReopen`, which closes the DB handle and
reopens it as a fresh `*BoltPersister`, simulating an actual process
restart rather than just a Save-then-Load within one open handle. (Those
local `replace` directives never made it into the shipped `go.mod` — your
own `go get go.etcd.io/bbolt` / `go mod tidy` will pull the real module from
the real registry, same as Phase 5's gRPC dependency.)

## A real architectural mistake the build caught

My first attempt put `BoltPersister` directly in the `internal/storage`
package, alongside `KVStore` and `FilePersister`. That's wrong, and `go vet`
caught it immediately: Go packages compile as a unit, so adding one file
with an unresolvable `go.etcd.io/bbolt` import broke the ENTIRE `storage`
package — which `cluster` and `client` both depend on — even though
`KVStore` itself has nothing to do with BoltDB. Fixed by moving
`BoltPersister` into its own `internal/boltstore` package, isolating the
bbolt dependency exactly the way `internal/network` already isolates the
gRPC dependency. Same lesson both times: an external dependency should
never be able to take down code that doesn't actually use it, and Go's
package-level compilation unit means *where* you put a file is a real
architectural decision, not just organization.

## Why BoltDB over the JSON file, concretely

`FilePersister.Save()` rewrites the entire log to a temp file and renames
it on every single call — correct, but O(total log size) per write no
matter how small the actual change. BoltDB is a transactional B+tree;
`BoltPersister.Save()` still rewrites the whole log bucket for now (kept
that way deliberately — see the comment in `bolt_persist.go` for why an
append-only optimization is a "once you have a benchmark" change, not a
day-one one), but it gets there through real transactional semantics
instead of filesystem rename tricks, and it's the foundation Phase 10's
snapshotting will build on.

## Tests (31 total across the runnable packages, all passing under `-race`)

```bash
go get go.etcd.io/bbolt   # one-time, on your machine
go test ./... -race -v
```

New in Phase 6 (`internal/boltstore`):
- `TestBoltPersister_SaveLoadRoundTrip`
- `TestBoltPersister_SurvivesCloseAndReopen` — the important one
- `TestBoltPersister_LogOrderPreserved` — verifies the big-endian index
  encoding actually produces correct ordering past byte-256 boundaries,
  where a naive lexicographic-string encoding would have broken
- `TestBoltPersister_LoadOnFreshDBReturnsZeroValue`

---

# Distributed KV Store — Phase 5: Real Networking (gRPC)

## What's implemented in Phase 5

- **`internal/network/grpc_transport.go`** — `GRPCTransport`, implementing
  `raft.Transport` over real gRPC connections (lazy-dialed, cached per peer)
- **`internal/network/server.go`** — `RaftServer` and `KVServer`,
  implementing the generated `RaftServiceServer`/`KVServiceServer`
  interfaces and translating proto messages to/from the plain Go structs
  the rest of the codebase already uses. Notably: a "not leader" outcome
  is encoded in the `KVServer`'s response fields (`is_leader`/
  `leader_hint`), not a gRPC error — it's a routine, expected outcome in a
  Raft cluster, not a server fault, and the client SDK's retry logic
  already expects exactly this shape
- **`internal/network/grpc_nodeclient.go`** — `GRPCNodeClient`, implementing
  `client.NodeClient` over gRPC; this is the production counterpart to
  Phase 4's in-process test fake, satisfying the identical interface
- **`cmd/node/main.go`** — a real, runnable node: wires together storage,
  the Raft node, the cluster manager, the gRPC transport, and serves both
  services on one listening port
- **`cmd/client/main.go`** — a minimal CLI exercising the client SDK against
  a real running cluster
- **`Dockerfile`** + **`docker-compose.yml`** — spins up the actual 3-node
  cluster, per the original spec's testing requirements

## Important: this sandbox cannot compile Phase 5 — by design, and verified anyway

This sandbox has no route to `proxy.golang.org`/`google.golang.org`, so
`protoc-gen-go`/`protoc-gen-go-grpc` can't be installed and the real
`.pb.go` stubs can't be generated here. `go vet ./...` will correctly fail
on `internal/network` and `cmd/...` until you run the one-time `protoc`
step below on your own machine.

That said, I didn't just write this code blind. I built a **hand-written
stand-in** for the `google.golang.org/grpc` package and the generated
`proto` package — matching the exact field names, method signatures, and
types that `protoc-gen-go`/`protoc-gen-go-grpc` actually produce for
`raft.proto` — and pointed Go's module system at it via a temporary
`replace` directive. `go vet` then type-checked every file in
`internal/network`, `cmd/node`, and `cmd/client` against those real method
signatures (`grpc.NewClient`, `*grpc.Server.Serve(net.Listener)`,
`pb.RegisterRaftServiceServer`, etc.) and caught what it would have caught
against the genuine generated code: field name typos, wrong parameter
types, missing interface methods. It came back clean. The stand-in was
then deleted — it never shipped — but it's the difference between "this
should probably compile" and actually verifying the wiring before handing
it to you.

## One-time setup (run on your machine — full internet access required)

```bash
# Install protoc (the compiler itself)
# macOS:   brew install protobuf
# Linux:   apt install -y protobuf-compiler

# Install the Go plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Generate the stubs (from repo root)
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       proto/raft.proto

# Pull in the real grpc/protobuf modules
go mod tidy
```

## Running the real 3-node cluster

```bash
# Terminal 1
go run ./cmd/node --id=node1 --listen=:8001 \
  --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
  --data-dir=./data/node1

# Terminal 2
go run ./cmd/node --id=node2 --listen=:8002 \
  --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
  --data-dir=./data/node2

# Terminal 3
go run ./cmd/node --id=node3 --listen=:8003 \
  --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
  --data-dir=./data/node3

# Terminal 4 — talk to the cluster, the client SDK finds the leader for you
go run ./cmd/client --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
  put user1 John
go run ./cmd/client --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 \
  get user1
```

Or via Docker Compose:

```bash
docker compose up -d
go run ./cmd/client --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 put user1 John

# Kill a node and watch failover happen automatically:
docker compose stop node1
go run ./cmd/client --peers=node1=localhost:8001,node2=localhost:8002,node3=localhost:8003 get user1
```

---

# Distributed KV Store — Phase 4: Client SDK (Leader Discovery & Failover)

## What's implemented in Phase 4

- **`client.NodeClient`** — the same design pattern as `raft.Transport`: a
  small interface decoupling the SDK's retry/failover *logic* from whatever
  actually carries the RPC (real gRPC in Phase 5; an in-process fake
  wrapping `cluster.Manager` for these tests)
- **`client.Client`** — the actual SDK: tracks a best-guess current leader,
  redirects immediately (no backoff) when a node says "not leader, try X",
  and falls back to round-robin probing with backoff when a node is simply
  unreachable
- **`client.RedirectError`** — carries the leader hint a node returns when
  it isn't the leader

## Two different kinds of failure, handled differently

This is the part worth being able to explain clearly: the SDK distinguishes
between a node *responding* with "I'm not the leader, try node2" versus a
node *not responding at all* (crashed, partitioned). The first case is a
confident signal — jump straight to the hint, no delay. The second case is
just a guess gone wrong — clear it and probe a different node after a short
backoff, since there's no information to act on. Conflating these two would
mean either redirecting based on a node that might not even be in the
cluster anymore, or needlessly backing off after a perfectly good redirect.

## A bug the tests actually caught

Building the failover test (`TestClient_FailsOverWhenLeaderCrashes` — kill
the leader mid-test, then also stop it in cleanup) surfaced a real bug:
`raft.Node.Stop()` and `cluster.Manager.Stop()` both closed a channel
unconditionally, so calling `Stop()` twice on the same node — entirely
plausible in production too, e.g. an admin shutdown racing with a health
check's own cleanup — panicked with "close of closed channel". Fixed by
making both idempotent via `sync.Once`. Worth mentioning explicitly: this
wasn't a hypothetical concern invented for the README, the test run itself
crashed until it was fixed.

## Tests (23 total, all passing under `-race`)

```bash
go test ./... -race -v
```

New in Phase 4:
- `TestClient_PutGetWithoutKnowingLeaderInAdvance` — the client starts with
  zero leader knowledge and still succeeds
- `TestClient_RedirectsWhenInitialGuessIsAFollower` — poisons the client's
  cached leader guess, then verifies a single `Put` call transparently
  redirects to the real leader within that one call
- `TestClient_FailsOverWhenLeaderCrashes` — the headline scenario: write
  through the leader, kill it outright (no response, simulating a real
  crash), wait for the survivors to elect a new leader, then issue another
  write — the client must discover and succeed against the new leader with
  zero manual intervention

## Sequence: failover after a leader crash

```
Client.Put("before-crash", "1")  -> succeeds via node1 (leader)
Client caches knownLeader = node1

  [node1 crashes / is killed]
  [node2, node3 time out waiting for node1's heartbeats]
  [node2 wins a new election in a higher term]

Client.Put("after-crash", "2")
  attempt 1: target = node1 (cached) -> connection error (unreachable)
             clear knownLeader, backoff briefly
  attempt 2: target = node2 (round-robin) -> SUCCESS
             cache knownLeader = node2
```

---

# Distributed KV Store — Phase 3: The Key-Value State Machine

## What's implemented in Phase 3

- **`storage.Command`** — the JSON-encoded `{Op, Key, Value}` struct that
  actually flows through the Raft log as `Entry.Command` bytes
  (`internal/storage/command.go`)
- **`storage.KVStore`** — the real in-memory state machine: `Apply()`,
  `Get()`, `Dump()` (backs the `STORE` command), all independently
  unit-tested with zero Raft/cluster machinery involved
  (`internal/storage/kvstore.go`, `kvstore_test.go`)
- **`cluster.Manager`** — the glue layer every node actually runs: owns the
  single goroutine that drains `node.ApplyChannel()` and applies entries to
  the KVStore in strict commit order, plus the client-facing
  `Put`/`Get`/`Delete`/`Store` API with leader checks and commit-wait
  semantics (`internal/cluster/manager.go`)

## A deliberate consistency decision: reads don't go through Raft

`GET` is served directly from the leader's local `KVStore`, NOT by
submitting a read through the replicated log. Going through the log for
every read would mean paying replication latency just to read a value —
defeating much of the point of an in-memory store. The tradeoff: between the
moment a node loses leadership and the moment it actually finds out (the
window where it might serve a stale read while *believing* it's still
leader) — Phase 10's ReadIndex/leader-lease techniques close that gap
properly. This is flagged explicitly rather than glossed over: it's a real,
named tradeoff in the current design, not a bug.

## How a write actually completes (and how the Manager waits for it)

`Manager.Put`/`Delete` block until the entry is genuinely committed — not
just appended locally. The tricky bit: a leader can `Submit()` an entry,
then lose leadership before it commits, and a *different* leader's entry
ends up at that same log index instead (the original entry silently
discarded — this is exactly Phase 2's conflict-resolution machinery in
action). The Manager detects this by checking the **term** of whatever
entry eventually gets applied at that index: if it doesn't match the term
recorded at submit time, the original command never actually committed, and
`Put`/`Delete` return `ErrCommitTimeout` rather than falsely reporting
success.

## Tests (20 total, all passing under `-race`)

```bash
go test ./... -race -v
```

New in Phase 3:
- `TestKVStore_*` (8 tests) — pure state-machine unit tests: put/get/delete,
  overwrite semantics, missing-key handling, snapshot isolation (mutating a
  `Dump()` result must not affect the live store), command encode/decode
  round-trip
- `TestManager_PutThenGetOnLeader` — the full stack, end to end
- `TestManager_WritesConvergeOnAllFollowers` — **the important one**: writes
  submitted on the leader are independently applied by every follower's own
  apply loop, and all three nodes' `KVStore`s converge to identical state
- `TestManager_FollowerRejectsWrites` / `FollowerRejectsReads` — enforce the
  leader-only API contract
- `TestManager_StoreSnapshotOnLeader` — the `STORE` command

## Sequence: a client PUT, end to end

```
Client -> Leader.Manager.Put("user1", "John")
  Manager: encode Command{PUT, user1, John} -> bytes
  Manager: node.Submit(bytes) -> index=5, term=3
  Manager: register a waiter for index 5

  [replication happens via Phase 2's heartbeat/AppendEntries machinery]

  Leader's apply loop receives ApplyMsg{Index:5, Term:3, Command:bytes}
    -> kv.Apply(5, cmd) -> leader's local map now has user1=John
    -> waiter for index 5 found, signaled with term=3
  Manager.Put: notice.term (3) == submitted term (3) -> success, return nil

  [meanwhile, independently, on every follower]
  Follower's apply loop ALSO receives ApplyMsg{Index:5, Term:3, ...}
    -> kv.Apply(5, cmd) -> follower's local map now ALSO has user1=John
```

---

# Distributed KV Store — Phase 2: Log Replication

## What's implemented in Phase 2

- **Real `AppendEntries`** carrying actual log entries, not just empty
  heartbeats — `internal/raft/append_entries.go`
- **`Submit(command)`** — the entry point a future KV layer (Phase 3) calls
  to propose a write; appends to the leader's log and returns immediately
- **`nextIndex`/`matchIndex`** tracking per peer, advanced on successful
  replication
- **Commit-index advancement** by majority match — critically, respecting
  Raft §5.4.2's rule that a leader only commits-by-counting entries from
  **its own current term**, never an older term's entry just because a
  majority happens to already have it (this is the subtle rule that
  prevents a specific class of "committed entry gets silently overwritten"
  bugs)
- **Conflict resolution**: when a follower's log diverges from the leader's
  (e.g. it has uncommitted entries from an abandoned prior leader), the
  follower returns a conflict index/term hint, and the leader uses it to
  jump directly to the correct retry point instead of backing off one
  index per round-trip
- **Apply pipeline**: committed entries are pushed to `ApplyChannel()` in
  order, exactly once, ready for Phase 3's state machine to consume

## Tests (all passing, including under `-race`)

```bash
go test ./internal/raft/... -race -v
```

- `TestLogReplication_CommandReplicatesToAllNodes` — a submitted command
  reaches every node's log AND every node's commit index advances past it
- `TestLogReplication_MultipleCommandsInOrder` — several commands stay in
  the same order on every node
- `TestLogReplication_DivergedFollowerGetsRepaired` — **the important one**:
  a follower is seeded with a bogus uncommitted entry (simulating a crashed
  former leader), and the test proves the real leader's conflict-resolution
  logic detects the divergence and overwrites it correctly

I also ran the whole suite with Go's race detector (`-race`) and fixed one
real data race — not in the Raft logic itself, but in the *test harness*,
where a test was deleting from the same map object the fake transport used
concurrently to route RPCs. Worth flagging in an interview: the race
detector caught a map being shared between a mutator and concurrent
readers, which is exactly the class of bug it exists to catch.

## Sequence: replicating and committing one entry

```
Client -> Leader: Submit("PUT k1 v1")
Leader: append to own log at index N, term T

  [next heartbeat tick]
Leader --- AppendEntries(prevIdx=N-1, prevTerm, entries=[N]) --> Follower A
Leader --- AppendEntries(prevIdx=N-1, prevTerm, entries=[N]) --> Follower B
Follower A: prevLogIndex/Term matches -> append entry N -> Success=true
Follower B: prevLogIndex/Term matches -> append entry N -> Success=true
Leader: matchIndex[A]=N, matchIndex[B]=N
Leader: majority (3 of 3) now has index N -> commitIndex = N
Leader: applies entry N to its state machine, sends ApplyMsg

  [next heartbeat tick carries LeaderCommit=N]
Follower A: LeaderCommit=N -> commitIndex=N -> applies entry N
Follower B: LeaderCommit=N -> commitIndex=N -> applies entry N
```

## Sequence: repairing a diverged follower

```
Follower B has a stale, never-committed entry at index 1 from an old term
(its previous leader crashed before reaching quorum).

New Leader (term=3) believes index 1 should be a DIFFERENT entry.

Leader --- AppendEntries(prevIdx=0, prevTerm=0, entries=[{1,3,"real"}]) --> B
Follower B: entry at prevIdx=0 matches trivially (sentinel) -> but wait,
            the NEW entry conflicts with B's existing index-1 entry
Follower B: truncates from index 1 onward, appends the leader's entry
Follower B: now has the correct, leader-matching log
```

(In the actual repair test, the conflict surfaces one level up — at
whatever prevLogIndex the leader is probing — and the conflict-index hint
lets the leader retry at exactly the right point rather than walking back
one index at a time.)

---

# Phase 1: Raft Core (Leader Election)

## What's implemented

- **Leader election** with randomized election timeouts (150–300ms) and
  heartbeats (50ms) — `internal/raft/election.go`, `state.go`
- **Term management** and the Follower/Candidate/Leader state machine
- **Voting mechanism**, including the §5.4.1 "candidate log is at least as
  up-to-date" safety check
- **Heartbeats** via `AppendEntries` RPCs (empty — log replication is Phase 2)
- **Persistence** of `currentTerm`/`votedFor`/`log` to a JSON file, with
  crash-safe write-temp-then-rename — `internal/storage/persist.go`
- **A `Transport` interface** decoupling Raft consensus from gRPC, so the
  core algorithm is unit-testable with an in-process fake network
  (`internal/raft/raft_test.go`) — no sockets, no protoc, fully verified
  right now in this repo

## Why a Transport interface instead of gRPC calls directly in `raft/`

This is the single most important design decision in Phase 1. If
`election.go` called gRPC stubs directly, every test would need real
listening sockets on real ports, and the consensus *logic* (the actual
interesting, bug-prone part) would be entangled with networking concerns.
Instead:

```
internal/raft        <- pure consensus logic, talks to Transport interface
internal/network     <- gRPC implementation of Transport (Phase 2)
internal/raft/*_test  <- in-process fake Transport, tests run in milliseconds
```

This is also exactly how production systems (etcd's raft library, for
example) are structured, and it's worth mentioning explicitly in an
interview — it shows you separated *algorithm* from *infrastructure*.

## Running the tests

```bash
go test ./internal/... -v
```

You should see:
- `TestLeaderElection_SingleLeaderEmerges` — a 3-node cluster converges on
  exactly one leader
- `TestLeaderElection_ReElectionAfterLeaderStop` — killing the leader
  produces a new leader in a strictly higher term, no split-brain
- `TestFilePersister_*` — JSON persistence round-trips correctly and
  handles a brand-new node with no prior state

## Sequence: a successful election

```
node1 (Follower)         node2 (Follower)         node3 (Follower)
     |                        |                        |
     | [election timeout fires on node1]                |
     |--- RequestVote(term=1) ------------------------->|
     |--- RequestVote(term=1) -------->|                 |
     |<-- VoteGranted ------------------|                 |
     |<-- VoteGranted -------------------------------------|
     | [received majority: 2 of 3 votes including self]   |
     | becomes Leader, term=1                             |
     |--- AppendEntries (heartbeat) -->|                 |
     |--- AppendEntries (heartbeat) ------------------->|
     |  (followers reset their election timers)          |
```

## Before Phase 2: one-time protoc setup (run on YOUR machine, not here)

This sandbox can't reach `proxy.golang.org`/`google.golang.org`, so the
gRPC code generator can't be installed here. On your own machine:

```bash
# Install protoc (the compiler itself)
# macOS:   brew install protobuf
# Linux:   apt install -y protobuf-compiler
# or download from https://github.com/protocolbuffers/protobuf/releases

# Install the Go plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Generate the stubs (run from repo root)
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       proto/raft.proto
```

That produces `proto/raft.pb.go` and `proto/raft_grpc.pb.go`. Phase 2 will
add `internal/network/grpc_transport.go`, which implements `raft.Transport`
using these generated stubs — at that point the cluster will actually talk
over real sockets on `localhost:8001`/`8002`/`8003`.

## What's next

The original spec's stretch goals remain: Phase 9 (web dashboard) and
Phase 10 (snapshotting/log compaction, dynamic membership, sharding, leader
leases/ReadIndex for linearizable reads, distributed transactions).

## Folder structure so far

```
distributed-kv-store/
  proto/raft.proto
  cmd/node/main.go               # --storage=bolt|json, --metrics-listen
  cmd/client/main.go
  Dockerfile / docker-compose.yml
  tests/
    fault_tolerance_smoke_test.sh
  internal/raft/
    types.go / transport.go / state.go / election.go / log.go / append_entries.go
    raft_test.go / replication_test.go
    partition_test.go / delayed_messages_test.go / restart_test.go
    single_node_test.go          # Phase 8 regression test
  internal/storage/   ...
  internal/boltstore/  ...
  internal/cluster/   ...
  internal/client/    ...
  internal/network/   ...
  internal/monitoring/
    logger.go
    metrics.go                   # Phase 8: Collector, NodeMetrics
    http_handlers.go             # Phase 8: /status, /metrics
    metrics_test.go
```

## Folder structure so far

```
distributed-kv-store/
  proto/raft.proto              # gRPC service contract (Raft + KV APIs)
  internal/raft/
    types.go                    # Node struct, State enum, Config
    transport.go                # Transport + Storage interfaces
    state.go                    # lifecycle, election timer loop
    election.go                 # startElection, becomeLeader, HandleRequestVote
    log.go                      # index math helpers (Phase 2)
    append_entries.go           # full replication: Submit, send/handle AppendEntries,
                                 #   commit-index advancement, conflict resolution (Phase 2)
    raft_test.go                # Phase 1 election integration tests
    replication_test.go         # Phase 2 replication/repair integration tests
  internal/storage/
    persist.go                  # JSON-file Storage implementation
    persist_test.go
  internal/monitoring/
    logger.go                   # console logger (metrics: Phase 8)
```
