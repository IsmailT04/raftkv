package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

// ErrUnreachable is returned when the simulated network drops an RPC.
var ErrUnreachable = errors.New("raft: peer unreachable")

// Handler is anything that serves Raft RPCs (a *Raft).
type Handler interface {
	RequestVote(*RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(*AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(*InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// RPCEvent describes one RPC on the simulated network (used by the visualizer).
type RPCEvent struct {
	Seq       uint64 `json:"seq"`
	From      string `json:"from"`
	To        string `json:"to"`
	Kind      string `json:"kind"` // "vote" | "prevote" | "append" | "heartbeat" | "snapshot"
	Term      uint64 `json:"term"`
	Entries   int    `json:"entries,omitempty"`
	Dropped   bool   `json:"dropped,omitempty"`
	Ok        bool   `json:"ok"`        // vote granted / append success
	SentAt    int64  `json:"sentAt"`    // unix ms
	LatencyMs int64  `json:"latencyMs"` // one-way delay used
}

// LocalNetwork is an in-memory network connecting Raft nodes in one process.
// It supports crashed nodes, partitions, message loss and latency, which makes
// it suitable both for tests and for the interactive demo.
type LocalNetwork struct {
	mu        sync.Mutex
	handlers  map[string]Handler
	down      map[string]bool
	group     map[string]int // nodes in different groups cannot talk
	minDelay  time.Duration
	maxDelay  time.Duration
	dropRate  float64
	rng       *rand.Rand
	events    []RPCEvent
	maxEvents int
	seq       uint64
}

func NewLocalNetwork() *LocalNetwork {
	return &LocalNetwork{
		handlers:  map[string]Handler{},
		down:      map[string]bool{},
		group:     map[string]int{},
		rng:       rand.New(rand.NewSource(time.Now().UnixNano())),
		maxEvents: 0,
	}
}

// Register attaches a node's handler under id (replacing any previous one).
func (n *LocalNetwork) Register(id string, h Handler) {
	n.mu.Lock()
	n.handlers[id] = h
	n.mu.Unlock()
}

// SetDelay sets the uniform one-way latency range.
func (n *LocalNetwork) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	n.minDelay, n.maxDelay = min, max
	n.mu.Unlock()
}

// SetDropRate sets the probability that any single message is lost.
func (n *LocalNetwork) SetDropRate(p float64) {
	n.mu.Lock()
	n.dropRate = p
	n.mu.Unlock()
}

// RecordEvents keeps the last max RPC events for inspection (0 disables).
func (n *LocalNetwork) RecordEvents(max int) {
	n.mu.Lock()
	n.maxEvents = max
	n.mu.Unlock()
}

// SetDown marks a node as crashed/disconnected (or brings it back).
func (n *LocalNetwork) SetDown(id string, down bool) {
	n.mu.Lock()
	n.down[id] = down
	n.mu.Unlock()
}

// Partition splits nodes into groups; nodes not listed go to group 0.
func (n *LocalNetwork) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[string]int{}
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i + 1
		}
	}
}

// Heal removes all partitions.
func (n *LocalNetwork) Heal() { n.Partition() }

// Groups returns the current partition assignment (node -> group).
func (n *LocalNetwork) Groups() map[string]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make(map[string]int, len(n.group))
	for k, v := range n.group {
		out[k] = v
	}
	return out
}

// EventsSince returns recorded events with Seq > since.
func (n *LocalNetwork) EventsSince(since uint64) []RPCEvent {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []RPCEvent
	for _, e := range n.events {
		if e.Seq > since {
			out = append(out, e)
		}
	}
	return out
}

func (n *LocalNetwork) reachableLocked(a, b string) bool {
	return !n.down[a] && !n.down[b] && n.group[a] == n.group[b]
}

func (n *LocalNetwork) delayLocked() time.Duration {
	if n.maxDelay <= n.minDelay {
		return n.minDelay
	}
	return n.minDelay + time.Duration(n.rng.Int63n(int64(n.maxDelay-n.minDelay)))
}

func (n *LocalNetwork) recordLocked(e RPCEvent) {
	if n.maxEvents == 0 {
		return
	}
	n.seq++
	e.Seq = n.seq
	n.events = append(n.events, e)
	if len(n.events) > n.maxEvents {
		n.events = n.events[len(n.events)-n.maxEvents:]
	}
}

// call routes one RPC with latency, loss and partitions applied both ways.
func call[R any](ctx context.Context, n *LocalNetwork, from, to, kind string, term uint64, entries int,
	invoke func(Handler) (R, error), ok func(R) bool) (R, error) {
	var zero R
	n.mu.Lock()
	h := n.handlers[to]
	reachable := h != nil && n.reachableLocked(from, to)
	drop := n.dropRate > 0 && n.rng.Float64() < n.dropRate
	d1, d2 := n.delayLocked(), n.delayLocked()
	ev := RPCEvent{From: from, To: to, Kind: kind, Term: term, Entries: entries, SentAt: time.Now().UnixMilli(), LatencyMs: d1.Milliseconds()}
	if !reachable || drop {
		ev.Dropped = true
		n.recordLocked(ev)
	}
	n.mu.Unlock()

	if !reachable || drop {
		// Behave like a real lost packet: the caller waits for its timeout.
		<-ctx.Done()
		return zero, ErrUnreachable
	}
	if err := sleepCtx(ctx, d1); err != nil {
		return zero, err
	}
	// Re-check: the link may have been cut while the request was in flight.
	n.mu.Lock()
	reachable = n.reachableLocked(from, to)
	n.mu.Unlock()
	if !reachable {
		<-ctx.Done()
		return zero, ErrUnreachable
	}
	reply, err := invoke(h)
	if err != nil {
		return zero, err
	}
	ev.Ok = ok(reply)
	n.mu.Lock()
	n.recordLocked(ev)
	n.mu.Unlock()
	if err := sleepCtx(ctx, d2); err != nil {
		return zero, err
	}
	n.mu.Lock()
	reachable = n.reachableLocked(from, to)
	n.mu.Unlock()
	if !reachable {
		return zero, ErrUnreachable
	}
	return reply, nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Endpoint returns a Transport that sends from node id over this network.
func (n *LocalNetwork) Endpoint(id string) Transport { return &localEndpoint{net: n, from: id} }

type localEndpoint struct {
	net  *LocalNetwork
	from string
}

func (e *localEndpoint) RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	kind := "vote"
	if args.PreVote {
		kind = "prevote"
	}
	return call(ctx, e.net, e.from, peer, kind, args.Term, 0,
		func(h Handler) (*RequestVoteReply, error) { return h.RequestVote(args) },
		func(r *RequestVoteReply) bool { return r.VoteGranted })
}

func (e *localEndpoint) AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	kind := "append"
	if len(args.Entries) == 0 {
		kind = "heartbeat"
	}
	return call(ctx, e.net, e.from, peer, kind, args.Term, len(args.Entries),
		func(h Handler) (*AppendEntriesReply, error) { return h.AppendEntries(args) },
		func(r *AppendEntriesReply) bool { return r.Success })
}

func (e *localEndpoint) InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return call(ctx, e.net, e.from, peer, "snapshot", args.Term, 0,
		func(h Handler) (*InstallSnapshotReply, error) { return h.InstallSnapshot(args) },
		func(r *InstallSnapshotReply) bool { return r.Term == args.Term })
}
