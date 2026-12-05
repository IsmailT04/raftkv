# raftkv

A linearizable, Raft-replicated key-value store written from scratch in Go (standard library only), with an interactive visualizer you can break on purpose.

**▶ Live demo: https://ismailt04.github.io/raftkv/**. The entire cluster runs in your browser, compiled to WebAssembly.

Crash the leader, cut the network in half, turn on packet loss, and watch the cluster elect a new leader, refuse writes without a quorum, and repair diverged logs once the network heals.

![screenshot](docs-assets/screenshot.png)

---

## What's implemented

| Area | Details |
|---|---|
| **Leader election** | Randomized election timeouts, term numbers, the §5.4.1 election restriction (a node only votes for candidates whose log is at least as up to date as its own) |
| **Log replication** | Consistency check via `prevLogIndex/prevLogTerm`, conflict truncation, and *fast backup* (followers return `conflictTerm/conflictIndex` so the leader can skip a whole term per round trip) |
| **Commit rule** | A leader commits only entries **from its own term** that are on a majority (§5.4.2, the "Figure 8" problem). Each new leader appends a **no-op** so earlier entries can commit |
| **Persistence** | `currentTerm`, `votedFor` and the log are fsynced (write temp → fsync → rename) before any RPC reply |
| **Linearizable reads** | **ReadIndex**: the leader records its commit index, confirms it still holds a quorum with one heartbeat round, then serves the read once its state machine catches up. Reads never touch the log, but they also never return stale data from a deposed leader |
| **KV state machine** | `PUT`, `GET`, `DELETE`, and **compare-and-swap**. CAS is the primitive DDIA ch. 9 shows to be equivalent to consensus |
| **Lost writes** | A client is told *"leadership lost, retry"* if a different entry commits at the index its write was given, rather than being left hanging or told it succeeded |
| **Transports** | Real JSON-over-HTTP for multi-process clusters, plus an in-memory network with latency, packet loss, partitions and crashed nodes for tests and the demo |
| **Visualizer** | Animated RPCs, election-timeout rings, a per-node log matrix coloured by term (committed vs. uncommitted), and a plain-English narrator of what just happened |

Not implemented (yet): log compaction/snapshots, cluster membership changes, and client request de-duplication (see [Roadmap](#roadmap)).

## How it's tested

Consensus bugs hide in interleavings, so most of the tests are adversarial rather than happy-path:

- **State machine safety checker**: Every test cluster records every entry each node applies and fails the test immediately if two nodes ever apply *different* commands at the same index, or if a node applies out of order.
- **Partition & divergence**: An isolated leader keeps accepting writes in a minority partition. After healing, its uncommitted entries must disappear from its log.
- **No commit without a majority**: With 3 of 5 nodes cut off, an entry must never be applied.
- **ReadIndex**: An isolated leader must refuse linearizable reads.
- **Full-cluster restart**: Every node crashes, then restarts from persisted state and replays the committed prefix.
- **Chaos**: Random crashes, restarts and partitions with 5 % packet loss while clients hammer the cluster. Safety is checked on every apply, and liveness is checked at the end.
- **Counter under leader failures**: Concurrent clients increment a counter with `GET` + `CAS` while the leader is crashed repeatedly. The final value must equal the number of acknowledged increments, within the number of *ambiguous* (timed-out) requests. This is the classic "unknown outcome" problem, and the test accounts for it instead of hiding it.

```bash
go test -race ./...
```

## Run it

```bash
# 1. Interactive demo (in-process cluster + visualizer)
go run ./cmd/raftkv demo -n 5 -speed visual      # open http://localhost:8080

# 2. A real 3-process cluster over HTTP
./scripts/local-cluster.sh
curl -X PUT  localhost:9002/kv/city -d Antalya          # any node; followers forward to the leader
curl         localhost:9003/kv/city                     # linearizable read
curl -X POST localhost:9001/kv/city/cas -d '{"expected":"Antalya","value":"Istanbul"}'   # 409 if it fails
curl         localhost:9001/status                      # role, term, commit index, log tail

# 3. Static WebAssembly build (what GitHub Pages serves)
./scripts/build-pages.sh && python3 -m http.server -d docs 8000
```

## Layout

```
raft/       consensus core: election, replication, persistence, ReadIndex
            transports: HTTP and an in-memory LocalNetwork with fault injection
kv/         linearizable KV state machine (put/get/delete/cas) on top of raft
cluster/    in-process cluster used by the demo, the WASM build and e2e tests
cmd/raftkv  `node` (real HTTP member) and `demo` (visualizer server)
cmd/wasm    the same cluster exposed to JavaScript via syscall/js
web/        visualizer (vanilla JS + SVG, no build step)
```

## Design notes

- **Why ReadIndex instead of putting reads in the log?** Appending reads to the log works, but it costs a disk write and full replication for every read. ReadIndex only needs one heartbeat round to prove that no newer leader exists. Lease-based reads would be faster still, but they rely on bounded clock drift, which DDIA ch. 8 argues against trusting.
- **Why the leader no-op?** A new leader can't know which of its older-term entries are committed. Committing a no-op from its own term commits everything before it, and it gives ReadIndex a safe starting point.
- **Why a single mutex?** Raft's correctness argument is about atomic state transitions. One lock per node keeps the code close to the paper's Figure 2. RPCs and the apply channel are always handled *outside* the lock, so a slow peer or consumer can't stall the node.
- **The simulated network** applies latency to both request and reply and re-checks reachability mid-flight, so a partition can cut off an RPC that's already in transit. Many "works on my machine" Raft bugs only appear in that situation.

## Roadmap

- [ ] Snapshots + `InstallSnapshot` for log compaction
- [ ] Joint-consensus membership changes
- [ ] Client sessions (`clientID`, `seq`) for exactly-once writes across retries
- [ ] PreVote and CheckQuorum to stop disruptive elections from flapping nodes
- [ ] A Jepsen/Porcupine-style linearizability checker over recorded histories

## References

- Diego Ongaro & John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014), and Ongaro's PhD dissertation (ReadIndex, §6.4)
- Martin Kleppmann, *Designing Data-Intensive Applications*, ch. 9 "Consistency and Consensus"

---

Built by [İsmail Temüroğlu](https://ismailt04.github.io).
