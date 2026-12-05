// Package cluster runs a whole Raft KV cluster inside one process on a
// simulated network. It powers the interactive demo (server and WebAssembly)
// and the end-to-end tests.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/ismailt04/raftkv/kv"
	"github.com/ismailt04/raftkv/raft"
)

// Timings controls how fast the cluster runs (and how often nodes compact
// their logs). The demo uses slow timings so that elections and replication
// are visible to a human.
type Timings struct {
	Heartbeat   time.Duration
	ElectionMin time.Duration
	ElectionMax time.Duration
	RPCTimeout  time.Duration
	NetMin      time.Duration
	NetMax      time.Duration
	// SnapshotEvery is how many applied entries a node keeps in its log
	// before snapshotting its state machine (0 = never).
	SnapshotEvery uint64
}

// Fast is close to production LAN timings.
var Fast = Timings{
	Heartbeat: 50 * time.Millisecond, ElectionMin: 300 * time.Millisecond, ElectionMax: 600 * time.Millisecond,
	RPCTimeout: 150 * time.Millisecond, NetMin: 1 * time.Millisecond, NetMax: 5 * time.Millisecond,
	SnapshotEvery: 64,
}

// Visual slows everything down roughly 15x so messages can be watched.
var Visual = Timings{
	Heartbeat: 900 * time.Millisecond, ElectionMin: 3000 * time.Millisecond, ElectionMax: 5000 * time.Millisecond,
	RPCTimeout: 1600 * time.Millisecond, NetMin: 250 * time.Millisecond, NetMax: 450 * time.Millisecond,
	SnapshotEvery: 10, // small, so compaction is visible in the log matrix
}

type node struct {
	id      string
	raft    *raft.Raft
	store   *kv.Store
	persist *raft.MemPersister
	stop    chan struct{}
	up      bool
}

// Cluster is an in-process Raft KV cluster.
type Cluster struct {
	mu      sync.Mutex
	ids     []string
	nodes   map[string]*node
	net     *raft.LocalNetwork
	timings Timings
}

// New starts a cluster of n nodes named n1..nN.
func New(n int, t Timings) (*Cluster, error) {
	if n < 1 || n > 9 {
		return nil, fmt.Errorf("cluster size must be 1..9, got %d", n)
	}
	c := &Cluster{nodes: map[string]*node{}, net: raft.NewLocalNetwork(), timings: t}
	c.net.SetDelay(t.NetMin, t.NetMax)
	c.net.RecordEvents(2000)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		c.ids = append(c.ids, id)
		c.nodes[id] = &node{id: id, persist: raft.NewMemPersister()}
	}
	for _, id := range c.ids {
		if err := c.startLocked(id); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) IDs() []string { return append([]string(nil), c.ids...) }

func (c *Cluster) startLocked(id string) error {
	nd := c.nodes[id]
	var peers []string
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	applyCh := make(chan raft.ApplyMsg, 128)
	store := kv.New(kv.Options{SnapshotEvery: c.timings.SnapshotEvery})
	r, err := raft.New(raft.Config{
		ID:                 id,
		Peers:              peers,
		HeartbeatInterval:  c.timings.Heartbeat,
		ElectionTimeoutMin: c.timings.ElectionMin,
		ElectionTimeoutMax: c.timings.ElectionMax,
		RPCTimeout:         c.timings.RPCTimeout,
		PreVote:            true,
		CheckQuorum:        true,
		Transport:          c.net.Endpoint(id),
		Persister:          nd.persist,
		ApplyCh:            applyCh,
	})
	if err != nil {
		return err
	}
	store.Attach(r)
	nd.raft, nd.store, nd.stop, nd.up = r, store, make(chan struct{}), true
	go store.Run(applyCh, nd.stop)
	c.net.Register(id, r)
	c.net.SetDown(id, false)
	return nil
}

// Crash stops a node. Its persisted Raft state (term, vote, log) survives,
// its in-memory KV map does not, exactly like a process crash.
func (c *Cluster) Crash(id string) error {
	c.mu.Lock()
	nd, ok := c.nodes[id]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("unknown node %q", id)
	}
	if !nd.up {
		c.mu.Unlock()
		return nil
	}
	nd.up = false
	c.net.SetDown(id, true)
	r, stop := nd.raft, nd.stop
	c.mu.Unlock()
	r.Stop()
	close(stop)
	return nil
}

// Restart brings a crashed node back from its persisted state.
func (c *Cluster) Restart(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	nd, ok := c.nodes[id]
	if !ok {
		return fmt.Errorf("unknown node %q", id)
	}
	if nd.up {
		return nil
	}
	return c.startLocked(id)
}

// Partition splits the network into groups. Nodes not listed form their own group.
func (c *Cluster) Partition(groups ...[]string) { c.net.Partition(groups...) }

// Heal removes all partitions.
func (c *Cluster) Heal() { c.net.Heal() }

// SetDropRate sets random message loss (0..1).
func (c *Cluster) SetDropRate(p float64) { c.net.SetDropRate(p) }

// Events returns RPC events recorded after seq.
func (c *Cluster) Events(since uint64) []raft.RPCEvent { return c.net.EventsSince(since) }

// Stop shuts every node down.
func (c *Cluster) Stop() {
	for _, id := range c.ids {
		_ = c.Crash(id)
	}
}

// ---------------------------------------------------------------------------
// Observation

type NodeView struct {
	raft.Status
	Up        bool              `json:"up"`
	Group     int               `json:"group"`
	Data      map[string]string `json:"data"`
	AppliedKV uint64            `json:"appliedKv"`
}

type View struct {
	Nodes    []NodeView `json:"nodes"`
	LeaderID string     `json:"leaderId"`
	Now      int64      `json:"now"`
	Timings  struct {
		HeartbeatMs   int64 `json:"heartbeatMs"`
		ElectionMinMs int64 `json:"electionMinMs"`
		ElectionMaxMs int64 `json:"electionMaxMs"`
	} `json:"timings"`
}

// View returns the state of every node for the visualizer.
func (c *Cluster) View(logTail int) View {
	c.mu.Lock()
	type snap struct {
		id    string
		r     *raft.Raft
		store *kv.Store
		up    bool
	}
	nodes := make([]snap, 0, len(c.ids))
	for _, id := range c.ids {
		nd := c.nodes[id]
		nodes = append(nodes, snap{id, nd.raft, nd.store, nd.up})
	}
	c.mu.Unlock()

	groups := c.net.Groups()
	v := View{Now: time.Now().UnixMilli()}
	v.Timings.HeartbeatMs = c.timings.Heartbeat.Milliseconds()
	v.Timings.ElectionMinMs = c.timings.ElectionMin.Milliseconds()
	v.Timings.ElectionMaxMs = c.timings.ElectionMax.Milliseconds()
	var bestTerm uint64
	for _, nd := range nodes {
		st := nd.r.Status(logTail)
		nv := NodeView{Status: st, Up: nd.up, Group: groups[nd.id], Data: nd.store.LocalSnapshot(), AppliedKV: nd.store.AppliedIndex()}
		if !nv.Up {
			// A crashed node has no volatile state; show what's on "disk".
			nv.Role = raft.Follower
			nv.LeaderID = ""
			nv.ElectionDeadline = 0
			nv.MatchIndex, nv.NextIndex = nil, nil
			nv.Data = nil
		}
		if nv.Up && st.Role == raft.Leader && st.Term >= bestTerm {
			bestTerm, v.LeaderID = st.Term, st.ID
		}
		v.Nodes = append(v.Nodes, nv)
	}
	return v
}

// ---------------------------------------------------------------------------
// Client operations

// OpRequest is a KV operation from the UI.
type OpRequest struct {
	Op       string  `json:"op"` // get | put | delete | cas
	Key      string  `json:"key"`
	Value    string  `json:"value,omitempty"`
	Expected *string `json:"expected,omitempty"`
	Node     string  `json:"node,omitempty"` // empty = follow leader redirects

	// Optional session, set by Client, that makes retried writes safe.
	ClientID string `json:"clientId,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

type OpResponse struct {
	OK       bool     `json:"ok"`
	Value    string   `json:"value,omitempty"`
	Found    bool     `json:"found"`
	Previous string   `json:"previous,omitempty"`
	Index    uint64   `json:"index,omitempty"`
	Node     string   `json:"node"` // node that served the request
	Hops     []string `json:"hops"` // nodes tried, in order
	Error    string   `json:"error,omitempty"`
	// Duplicate: a retry found the write already applied, and returned the
	// original result instead of applying it again.
	Duplicate bool  `json:"duplicate,omitempty"`
	TookMs    int64 `json:"tookMs"`
}

// Do executes op. Without a target node it behaves like a smart client:
// start anywhere and follow "not leader" redirects.
func (c *Cluster) Do(ctx context.Context, op OpRequest) OpResponse {
	start := time.Now()
	resp := c.do(ctx, op, "")
	resp.TookMs = time.Since(start).Milliseconds()
	return resp
}

func validate(op OpRequest) string {
	if op.Key == "" {
		return "key is required"
	}
	switch op.Op {
	case "get", "put", "delete", "cas":
		return ""
	}
	return fmt.Sprintf("unknown op %q", op.Op)
}

// do runs op. Following redirects, it starts at startAt (or the first live node).
func (c *Cluster) do(ctx context.Context, op OpRequest, startAt string) OpResponse {
	var resp OpResponse
	if msg := validate(op); msg != "" {
		resp.Error = msg
		return resp
	}
	target := op.Node
	follow := target == ""
	if follow {
		target = startAt
		if store, up := c.storeOf(target); store == nil || !up {
			target = c.firstUp()
		}
	}
	for attempt := 0; attempt < 10; attempt++ {
		if target == "" {
			resp.Error = "no live node to contact"
			return resp
		}
		resp.Hops = append(resp.Hops, target)
		resp.Node = target
		store, up := c.storeOf(target)
		if !up {
			resp.Error = fmt.Sprintf("%s is down", target)
			if !follow {
				return resp
			}
			target = c.nextUp(target)
			continue
		}
		err := c.exec(ctx, store, op, &resp)
		var nl *kv.NotLeaderError
		switch {
		case err == nil:
			resp.Error = ""
			return resp
		case errors.As(err, &nl) && follow:
			resp.Error = err.Error()
			if nl.LeaderID != "" && nl.LeaderID != target {
				target = nl.LeaderID
			} else {
				// Leader unknown (election in progress): wait and try another node.
				if sleep(ctx, c.timings.Heartbeat) != nil {
					return resp
				}
				target = c.nextUp(target)
			}
		case errors.Is(err, kv.ErrLostLeadership) && follow:
			// The write definitely did not happen (another entry took its
			// slot), so trying again on the new leader is always safe.
			resp.Error = err.Error()
			if sleep(ctx, c.timings.Heartbeat) != nil {
				return resp
			}
		default:
			resp.Error = err.Error()
			return resp
		}
	}
	return resp
}

func (c *Cluster) exec(ctx context.Context, s *kv.Store, op OpRequest, resp *OpResponse) error {
	switch op.Op {
	case "get":
		v, idx, err := s.Get(ctx, op.Key)
		if errors.Is(err, kv.ErrNotFound) {
			resp.OK, resp.Found, resp.Index = true, false, idx
			return nil
		}
		if err != nil {
			return err
		}
		resp.OK, resp.Found, resp.Value, resp.Index = true, true, v, idx
		return nil
	case "put", "delete", "cas":
		r, err := s.Submit(ctx, kv.Command{
			Op: kv.Op(op.Op), Key: op.Key, Value: op.Value, Expected: op.Expected,
			ClientID: op.ClientID, Seq: op.Seq,
		})
		if err != nil {
			return err
		}
		resp.OK, resp.Found, resp.Previous, resp.Index, resp.Duplicate = r.OK, r.Existed, r.Previous, r.Index, r.Duplicate
		return nil
	}
	return fmt.Errorf("unknown op %q", op.Op)
}

// Client is a smart client with a session. Each write gets the next sequence
// number, and the client retries it (with the same number) until it gets an
// answer or ctx ends. The store's session table makes the retries harmless,
// so every acknowledged write took effect exactly once.
// A Client sends one request at a time; it is not safe for concurrent use.
// Each attempt starts at a random node, like a client behind a load
// balancer, so requests also reach nodes that wrongly believe they lead.
type Client struct {
	c   *Cluster
	id  string
	seq uint64
	rng *rand.Rand
}

// NewClient returns a client with its own session. id must be unique.
func (c *Cluster) NewClient(id string) *Client {
	return &Client{c: c, id: id, rng: rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(id))))}
}

func (cl *Client) Do(ctx context.Context, op OpRequest) OpResponse {
	start := time.Now()
	if op.Op != "get" {
		cl.seq++
		op.ClientID, op.Seq = cl.id, cl.seq
	}
	var resp OpResponse
	if msg := validate(op); msg != "" {
		resp.Error = msg
		return resp
	}
	var hops []string
	for {
		attempt, cancel := context.WithTimeout(ctx, cl.c.timings.ElectionMax)
		ids := cl.c.IDs()
		resp = cl.c.do(attempt, op, ids[cl.rng.Intn(len(ids))])
		cancel()
		hops = append(hops, resp.Hops...)
		if resp.Error == "" || ctx.Err() != nil {
			break
		}
		if sleep(ctx, cl.c.timings.Heartbeat) != nil {
			break
		}
	}
	resp.Hops = hops
	resp.TookMs = time.Since(start).Milliseconds()
	return resp
}

func (c *Cluster) storeOf(id string) (*kv.Store, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	nd, ok := c.nodes[id]
	if !ok {
		return nil, false
	}
	return nd.store, nd.up
}

func (c *Cluster) firstUp() string { return c.nextUp("") }

// nextUp returns the next live node after `after` in a stable order.
func (c *Cluster) nextUp(after string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := append([]string(nil), c.ids...)
	sort.Strings(ids)
	startAt := 0
	for i, id := range ids {
		if id == after {
			startAt = i + 1
		}
	}
	for k := 0; k < len(ids); k++ {
		id := ids[(startAt+k)%len(ids)]
		if c.nodes[id].up && id != after {
			return id
		}
	}
	return ""
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
