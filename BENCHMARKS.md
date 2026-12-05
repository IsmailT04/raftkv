# Benchmarks

`raftkv bench` starts a real cluster inside one process. Each node has its own HTTP listener on loopback and its own data directory. Raft RPCs between nodes go over HTTP, and clients go through the same KV HTTP API as `curl`. The clients are closed-loop: each one sends a request, waits for the answer, and sends the next. All requests go to the leader.

```bash
go run ./cmd/raftkv bench                 # disk + fsync, 3 and 5 nodes
go run ./cmd/raftkv bench -disk=false     # in-memory persister: consensus and HTTP cost only
```

**Machine:** Apple M5 (10 cores), macOS, Go 1.27.4, 100-byte values over 1,000 keys, 4 s per row. All nodes share one SSD.

## Results

### Persisted to disk (fsync)

| nodes | op | clients | ops/s | p50 | p90 | p99 |
|---:|---|---:|---:|---:|---:|---:|
| 3 | put | 1 | 46 | 22.0 ms | 24.0 ms | 27.9 ms |
| 3 | put | 8 | 209 | 38.1 ms | 45.9 ms | 61.1 ms |
| 3 | put | 32 | 800 | 39.0 ms | 49.0 ms | 81.3 ms |
| 3 | get | 1 | 13,265 | 0.07 ms | 0.08 ms | 0.20 ms |
| 3 | get | 8 | 44,070 | 0.17 ms | 0.23 ms | 0.50 ms |
| 3 | get | 32 | 98,294 | 0.29 ms | 0.45 ms | 0.87 ms |
| 3 | cas | 32 | 813 | 38.1 ms | 48.1 ms | 88.0 ms |
| 5 | put | 1 | 34 | 29.0 ms | 34.9 ms | 40.3 ms |
| 5 | put | 32 | 572 | 54.0 ms | 68.9 ms | 117.9 ms |
| 5 | get | 32 | 82,442 | 0.33 ms | 0.55 ms | 1.10 ms |

### In-memory persister (no disk)

| nodes | op | clients | ops/s | p50 | p90 | p99 |
|---:|---|---:|---:|---:|---:|---:|
| 3 | put | 1 | 11,022 | 0.07 ms | 0.15 ms | 0.26 ms |
| 3 | put | 8 | 28,035 | 0.22 ms | 0.54 ms | 0.74 ms |
| 3 | put | 32 | 50,942 | 0.58 ms | 1.00 ms | 1.32 ms |
| 3 | get | 32 | 94,537 | 0.30 ms | 0.45 ms | 0.93 ms |
| 5 | put | 32 | 42,501 | 0.65 ms | 1.26 ms | 1.79 ms |
| 5 | get | 32 | 75,914 | 0.37 ms | 0.59 ms | 1.20 ms |

## Reading the numbers

**Writes on disk are limited by fsync.** On macOS, Go's `File.Sync` uses `F_FULLFSYNC`, which flushes the drive's cache. One durable state write takes about 8 ms on this machine (fsync the temp file, rename it, fsync the directory). A one-node cluster commits a write in 8.05 ms, which is exactly one such write. A three-node cluster takes about 22 ms. That fits the three replicas sharing a single SSD: their cache flushes queue behind each other, while on separate machines they would run in parallel. Treat the disk numbers as a lower bound for this design, not as what you would get across three machines.

**Reads don't touch the disk.** ReadIndex confirms leadership with one round of heartbeats and then reads from memory. That is why reads stay under a millisecond even when every write costs tens of milliseconds.

**Without the disk, consensus costs about 70 µs.** A put with one client takes 0.07 ms in memory. That covers two HTTP round trips on loopback (client → leader, leader → follower) plus applying the entry.

## What changed while benchmarking

The first runs exposed three problems. All three are fixed, and the full test suite (including the linearizability checker) passes after each fix. The "before" numbers come from 2-second development runs with the same tool.

| Problem | Before | After |
|---|---|---|
| Every `ReadIndex` ran its own heartbeat round, and the HTTP transport kept only 2 idle connections per peer. Under load, reads timed out with "could not confirm leadership". | 3 nodes, 32 clients: **144 reads/s**, 1,852 errors | **98,294 reads/s**, 0 errors |
| Every proposal did its own fsync on the leader and its own AppendEntries RPC. | 3 nodes, 8 clients, disk: **101 writes/s** | **209 writes/s** (800 at 32 clients) |
| While a batch was in flight, a heartbeat's reply scheduled another heartbeat right away, so heartbeats ping-ponged as fast as the network allowed. | 3 nodes, 32 clients, memory: **514 writes/s**, p50 62 ms | **50,942 writes/s**, p50 0.58 ms |

The fixes:

- **Batched ReadIndex.** Concurrent reads share leadership-confirmation rounds. A read joins the next round that has not started yet, so every heartbeat in that round is sent after the read recorded its commit index. The round still proves that no newer leader existed at that moment.
- **Group commit.** The leader appends to its in-memory log and a background flusher writes everything appended so far with one fsync. The leader counts itself toward a majority only up to what is on disk, and it replicates to followers while its own write is in progress (§10.2.1 of the Raft dissertation). Writes are serialized with a version number, so a slow batch write can never overwrite newer state, such as a term or vote change, that was written while it ran.
- **One batch in flight per follower.** New entries wait while a batch is in flight and go out together when it is answered. Only the reply to a batch schedules the next one.

## Not done yet

- **The log is rewritten in full on every persist.** The log stays short because of snapshots, but an append-only segment file would make each write O(1).
- **Followers persist synchronously while holding the node's lock.**
- **No pipelining.** Only one batch per follower is in flight at a time.
