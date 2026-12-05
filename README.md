# raftkv

A linearizable, Raft-replicated key-value store written from scratch in Go (standard library only), with an interactive visualizer you can break on purpose.

**▶ Live demo: https://ismailt04.github.io/raftkv/**. The entire cluster runs in your browser, compiled to WebAssembly.

Crash the leader, cut the network in half, turn on packet loss, and watch the cluster elect a new leader, refuse writes without a quorum, compact its log into snapshots, and repair diverged logs once the network heals.

![screenshot](docs-assets/screenshot.png)

---

## What's implemented

| Area | Details |
|---|---|
| **Leader election** | Randomized election timeouts, term numbers, and the §5.4.1 election restriction: a node only votes for candidates whose log is at least as up to date as its own |
| **PreVote and CheckQuorum** | Before raising its term, a node asks whether it could win (§9.6 of the dissertation), so a node that was cut off can't depose a healthy leader when it rejoins. A leader that hasn't heard from a majority within an election timeout steps down on its own. Nodes ignore vote requests while they hear from a live leader |
| **Log replication** | Consistency check via `prevLogIndex/prevLogTerm`, conflict truncation, and *fast backup*: followers return `conflictTerm/conflictIndex` so the leader can skip a whole term per round trip. At most one batch of entries is in flight per follower |
| **Commit rule** | A leader commits only entries **from its own term** that are on a majority (§5.4.2, the "Figure 8" problem). Each new leader appends a **no-op** so earlier entries can commit |
| **Snapshots** | The state machine snapshots its map and session table every N entries, and Raft discards the log up to that point. Followers that fall behind the leader's log get the snapshot through **InstallSnapshot**. The snapshot is written before the state that refers to it, so a crash between the two writes is repaired on startup |
| **Persistence and group commit** | `currentTerm`, `votedFor`, the log and the snapshot are written atomically (temp file → fsync → rename → fsync dir). Term and vote changes are written synchronously. A leader's appends are batched into one fsync, and the leader counts itself toward a majority only once they are on disk |
| **Linearizable reads** | **ReadIndex**: the leader records its commit index, confirms it still holds a quorum with one heartbeat round, then serves the read once its state machine catches up. Concurrent reads share rounds. Reads never touch the log, but they also never return stale data from a deposed leader |
| **KV state machine** | `PUT`, `GET`, `DELETE`, and **compare-and-swap**. CAS is the primitive DDIA ch. 9 shows to be equivalent to consensus |
| **Exactly-once writes** | Client sessions (`clientID`, `seq`). The store remembers each client's last request and result, so a retried write gets the original answer instead of running twice |
| **Lost writes** | A client is told *"leadership lost, retry"* if a different entry commits at the index its write was given, rather than being left hanging or told it succeeded |
| **Transports** | Real JSON-over-HTTP for multi-process clusters, plus an in-memory network with latency, packet loss, partitions and crashed nodes for tests and the demo |
| **Visualizer** | Animated RPCs (including PreVote and InstallSnapshot), election-timeout rings, a per-node log matrix coloured by term with compacted entries striped, and a plain-English narrator of what just happened |

Not implemented: cluster membership changes (see [Roadmap](#roadmap)).

## How it's tested

Consensus bugs hide in interleavings, so most of the tests are adversarial rather than happy-path.

- **Linearizability checker** ([`lincheck/`](lincheck)). It is a Wing & Gong search with Lowe's memoization, the same approach as Porcupine and Knossos.
  - A chaos test records every client operation (call time, return time, input, output) from 6 concurrent clients. Meanwhile a nemesis crashes leaders, partitions the network (often cutting the leader off with a minority), and drops 3 % of packets.
  - The checker then proves that some single order of all those operations explains every result the clients saw.
  - It catches stale reads, lost or doubled writes, CAS races, and reads that go back in time.
  - A typical run records 1,000–1,500 operations, and checking them takes a few milliseconds.
- **State machine safety checker.** Every Raft test cluster records every entry (and every snapshot) each node applies. The test fails immediately if two nodes ever apply *different* commands at the same index, or if a node applies out of order.
- **Exactly-once counter.** Clients increment a counter with `GET` + `CAS` while the leader is crashed repeatedly, retrying each request until it is answered. The final value must equal the number of acknowledged increments exactly. Retries that had already been applied are answered from the session table, and the test logs how many.
- **Snapshots:**
  - the log stays short under load
  - a follower that misses more entries than the leader still keeps is caught up by InstallSnapshot
  - a full-cluster restart recovers from snapshots
  - a crash between writing the snapshot and the log is repaired on startup
- **PreVote, with a control experiment.** With PreVote, a follower that is cut off for many election timeouts never raises its term and rejoins without disturbing the leader. With PreVote and CheckQuorum turned off, the same scenario deposes the leader.
- **CheckQuorum.** An isolated leader steps down on its own.
- **Partition and divergence.** An isolated leader accepts writes in a minority partition. After healing, its uncommitted entries must disappear from its log.
- **No commit without a majority.** With 3 of 5 nodes cut off, an entry must never be applied.
- **Chaos at the Raft level.** Random crashes, restarts and partitions, with 5 % packet loss and frequent snapshots. Safety is checked on every apply, and liveness at the end.

```bash
go test -race ./...
```

**Checking the checker.** I broke ReadIndex on purpose, so the leader served reads without confirming its quorum:

- **Unit tests:** the checker's own unit tests reject a stale read every time.
- **End-to-end, CheckQuorum off:** the chaos test failed in 4 of 6 runs.
- **End-to-end, CheckQuorum on:** it failed in 0 of 6.

CheckQuorum makes a cut-off leader step down within one election timeout, often before the majority side has elected a new leader and committed a newer write. That leaves almost no window in which a stale read is even possible. CheckQuorum isn't a replacement for ReadIndex, though: it relies on timing, and ReadIndex doesn't.

## Performance

Measured with `go run ./cmd/raftkv bench`, a real 3-node cluster on loopback (HTTP between nodes, fsync to disk). Full results and methodology are in [BENCHMARKS.md](BENCHMARKS.md).

| | 1 client | 32 clients |
|---|---|---|
| **Linearizable reads** (ReadIndex) | 13k/s, p50 0.07 ms | 98k/s, p50 0.29 ms |
| **Writes, fsync to disk** | 46/s, p50 22 ms | 800/s, p50 39 ms |
| **Writes, in-memory persister** | 11k/s, p50 0.07 ms | 51k/s, p50 0.58 ms |

Writes on disk are limited by fsync. All three replicas share this machine's SSD, so their cache flushes queue behind each other. The benchmark also found three performance bugs, now fixed: one heartbeat round per read, one fsync per write, and a heartbeat feedback loop. [BENCHMARKS.md](BENCHMARKS.md) describes them.

## Run it

```bash
# 1. Interactive demo (in-process cluster + visualizer)
go run ./cmd/raftkv demo -n 5 -speed visual      # open http://localhost:8080

# 2. A real 3-process cluster over HTTP
./scripts/local-cluster.sh
curl -X PUT  localhost:9002/kv/city -d Antalya          # any node; followers forward to the leader
curl         localhost:9003/kv/city                     # linearizable read
curl -X POST localhost:9001/kv/city/cas -d '{"expected":"Antalya","value":"Istanbul"}'   # 409 if it fails
curl         localhost:9001/status                      # role, term, commit index, snapshot, log tail

# Writes can carry a session, which makes retries safe (the retry returns the original result):
curl -X PUT localhost:9001/kv/visits -d 1 -H 'Raftkv-Client: c1' -H 'Raftkv-Seq: 1'

# 3. Benchmarks
go run ./cmd/raftkv bench

# 4. Static WebAssembly build (what GitHub Pages serves)
./scripts/build-pages.sh && python3 -m http.server -d docs 8000
```

## Layout

```
raft/       consensus core: election, PreVote/CheckQuorum, replication,
            snapshots, persistence, ReadIndex; HTTP and in-memory transports
kv/         linearizable KV state machine (put/get/delete/cas) with client
            sessions and snapshots, on top of raft
lincheck/   linearizability checker (WGL search) and a KV model
cluster/    in-process cluster used by the demo, the WASM build and e2e tests
cmd/raftkv  `node` (real HTTP member), `demo` (visualizer server), `bench`
cmd/wasm    the same cluster exposed to JavaScript via syscall/js
web/        visualizer (vanilla JS + SVG, no build step)
```

## Design notes

- **Why ReadIndex instead of putting reads in the log?** Appending reads to the log works, but every read then costs a disk write and full replication. ReadIndex only needs one heartbeat round to prove that no newer leader exists, and concurrent reads share that round. Lease-based reads would be faster still, but they rely on bounded clock drift, which DDIA ch. 8 argues against trusting.
- **Why the leader no-op?** A new leader can't know which of its older-term entries are committed. Committing a no-op from its own term commits everything before it, and it gives ReadIndex a safe starting point.
- **Why PreVote *and* CheckQuorum?**
  - *PreVote alone:* a node that was cut off can't raise its term, so it doesn't depose the leader when it comes back.
  - *CheckQuorum alone:* a leader that lost its majority stops pretending to lead. The lease check it adds also stops nodes from voting while they hear from a live leader.
  - Each closes a gap the other leaves open. The control test shows what happens with neither.
- **Snapshot write order.** The snapshot file is fsynced before the state file that points at it. A crash in between leaves a snapshot that is newer than the log, and startup finishes the compaction. The opposite order could leave a compacted log with no snapshot to replace it.
- **Why a single mutex?** Raft's correctness argument is about atomic state transitions, so one lock per node keeps the code close to the paper's Figure 2. RPCs, the apply channel and the leader's batched disk writes all happen *outside* the lock, so a slow peer, consumer or disk can't stall the node.
- **The simulated network** applies latency to both request and reply, and re-checks reachability mid-flight, so a partition can cut off an RPC that's already in transit. Many "works on my machine" Raft bugs only appear in that situation.

## Roadmap

- [x] Snapshots + `InstallSnapshot` for log compaction
- [x] Client sessions (`clientID`, `seq`) for exactly-once writes across retries
- [x] PreVote and CheckQuorum to stop disruptive elections from flapping nodes
- [x] A Jepsen/Porcupine-style linearizability checker over recorded histories
- [x] Benchmarks, group commit and batched ReadIndex
- [ ] Membership changes (single-server changes, §4.1 of the dissertation)
- [ ] Append-only log segments instead of rewriting the log file on every persist
- [ ] Chunked snapshot transfer, leadership transfer, and session expiry

## References

- Diego Ongaro & John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014), and Ongaro's PhD dissertation (ReadIndex §6.4, PreVote §9.6, snapshots ch. 5)
- Martin Kleppmann, *Designing Data-Intensive Applications*, ch. 9 "Consistency and Consensus"
- Wing & Gong, *Testing and Verifying Concurrent Objects* (1993), and Lowe, *Testing for Linearizability* (2017)

---

Built by [İsmail Temüroğlu](https://ismailt04.github.io). MIT licensed.
