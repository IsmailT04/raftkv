package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// harness runs an in-memory cluster and checks State Machine Safety: no two
// nodes ever apply different commands at the same index.
type harness struct {
	t         *testing.T
	ids       []string
	net       *LocalNetwork
	nodes     map[string]*Raft
	persist   map[string]*MemPersister
	mu        sync.Mutex
	committed map[uint64][]byte            // index -> command, as first applied anywhere
	applied   map[string]map[uint64]bool   // node -> indexes applied
	state     map[string]map[uint64][]byte // node -> its state machine (every command it applied)
	stops     map[string]chan struct{}
	opts      harnessOpts
}

type harnessOpts struct {
	snapEvery     uint64 // each node snapshots every snapEvery applied entries (0 = never)
	noPreVote     bool
	noCheckQuorum bool
}

func newHarness(t *testing.T, n int) *harness { return newHarnessWith(t, n, harnessOpts{}) }

func newHarnessWith(t *testing.T, n int, opts harnessOpts) *harness {
	t.Helper()
	h := &harness{
		t:         t,
		opts:      opts,
		state:     map[string]map[uint64][]byte{},
		net:       NewLocalNetwork(),
		nodes:     map[string]*Raft{},
		persist:   map[string]*MemPersister{},
		committed: map[uint64][]byte{},
		applied:   map[string]map[uint64]bool{},
		stops:     map[string]chan struct{}{},
	}
	h.net.SetDelay(0, 2*time.Millisecond)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		h.ids = append(h.ids, id)
		h.persist[id] = NewMemPersister()
	}
	for _, id := range h.ids {
		h.start(id)
	}
	t.Cleanup(h.stopAll)
	return h
}

func (h *harness) peersOf(id string) []string {
	var out []string
	for _, p := range h.ids {
		if p != id {
			out = append(out, p)
		}
	}
	return out
}

func (h *harness) start(id string) {
	applyCh := make(chan ApplyMsg, 64)
	stop := make(chan struct{})
	r, err := New(Config{
		ID:                 id,
		Peers:              h.peersOf(id),
		HeartbeatInterval:  20 * time.Millisecond,
		ElectionTimeoutMin: 120 * time.Millisecond,
		ElectionTimeoutMax: 250 * time.Millisecond,
		RPCTimeout:         40 * time.Millisecond,
		PreVote:            !h.opts.noPreVote,
		CheckQuorum:        !h.opts.noCheckQuorum,
		Transport:          h.net.Endpoint(id),
		Persister:          h.persist[id],
		ApplyCh:            applyCh,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.mu.Lock()
	h.nodes[id] = r
	h.applied[id] = map[uint64]bool{}
	h.state[id] = map[uint64][]byte{}
	h.stops[id] = stop
	h.mu.Unlock()
	h.net.Register(id, r)
	h.net.SetDown(id, false)
	go func() {
		for {
			select {
			case m := <-applyCh:
				h.recordApply(id, r, m)
			case <-stop:
				return
			}
		}
	}()
}

func (h *harness) recordApply(id string, r *Raft, m ApplyMsg) {
	h.mu.Lock()
	if m.IsSnapshot {
		// The snapshot replaces this node's state machine. Every command in
		// it must agree with what other nodes applied at the same index.
		var cmds map[uint64][]byte
		if err := json.Unmarshal(m.Snapshot, &cmds); err != nil {
			h.t.Errorf("node %s: bad snapshot: %v", id, err)
		}
		h.applied[id] = map[uint64]bool{}
		for i := uint64(1); i <= m.Index; i++ {
			c, ok := cmds[i]
			if !ok {
				h.t.Errorf("node %s: snapshot up to %d is missing index %d", id, m.Index, i)
			}
			h.checkLocked(id, i, c)
			h.applied[id][i] = true
		}
		h.state[id] = cmds
		h.mu.Unlock()
		return
	}
	h.checkLocked(id, m.Index, m.Command)
	// Entries must be applied in order without gaps.
	if m.Index > 1 && !h.applied[id][m.Index-1] {
		h.t.Errorf("node %s applied index %d before %d", id, m.Index, m.Index-1)
	}
	h.applied[id][m.Index] = true
	h.state[id][m.Index] = m.Command
	var snap []byte
	if h.opts.snapEvery > 0 && m.Index%h.opts.snapEvery == 0 {
		snap, _ = json.Marshal(h.state[id])
	}
	h.mu.Unlock()
	if snap != nil {
		if err := r.Snapshot(m.Index, snap); err != nil && err != ErrStopped {
			h.t.Errorf("node %s: snapshot at %d: %v", id, m.Index, err)
		}
	}
}

// checkLocked enforces State Machine Safety for one applied command.
func (h *harness) checkLocked(id string, index uint64, cmd []byte) {
	if prev, ok := h.committed[index]; ok {
		if !bytes.Equal(prev, cmd) {
			h.t.Errorf("SAFETY VIOLATION: index %d applied as %q and %q (node %s)", index, prev, cmd, id)
		}
	} else {
		h.committed[index] = cmd
	}
}

func (h *harness) crash(id string) {
	h.net.SetDown(id, true)
	h.mu.Lock()
	r, stop := h.nodes[id], h.stops[id]
	h.mu.Unlock()
	r.Stop()
	close(stop)
}

func (h *harness) restart(id string) { h.start(id) }

func (h *harness) stopAll() {
	for _, id := range h.ids {
		h.mu.Lock()
		r, stop := h.nodes[id], h.stops[id]
		h.mu.Unlock()
		if !r.stopped.Load() {
			r.Stop()
			close(stop)
		}
	}
}

// leader waits for exactly one leader among the reachable nodes in ids.
func (h *harness) leader(among ...string) string {
	h.t.Helper()
	if len(among) == 0 {
		among = h.ids
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		leaders := map[uint64][]string{}
		var maxTerm uint64
		for _, id := range among {
			r := h.node(id)
			if r.stopped.Load() {
				continue
			}
			term, isLeader, _ := r.State()
			if isLeader {
				leaders[term] = append(leaders[term], id)
				if term > maxTerm {
					maxTerm = term
				}
			}
		}
		for term, ls := range leaders {
			if len(ls) > 1 {
				h.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
		}
		if ls := leaders[maxTerm]; len(ls) == 1 {
			return ls[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatalf("no leader elected among %v", among)
	return ""
}

// propose submits cmd to whichever node is leader, retrying until it is
// applied on at least `want` nodes. Returns the committed index.
func (h *harness) propose(cmd string, want int) uint64 {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range h.ids {
			r := h.node(id)
			if r.stopped.Load() {
				continue
			}
			idx, _, err := r.Propose([]byte(cmd))
			if err != nil {
				continue
			}
			wait := time.Now().Add(1 * time.Second)
			for time.Now().Before(wait) {
				if n, got := h.appliedCount(idx); got != nil && string(got) == cmd && n >= want {
					return idx
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	h.t.Fatalf("command %q never committed on %d nodes", cmd, want)
	return 0
}

func (h *harness) appliedCount(idx uint64) (int, []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, a := range h.applied {
		if a[idx] {
			n++
		}
	}
	return n, h.committed[idx]
}

// ---------------------------------------------------------------------------

func TestInitialElection(t *testing.T) {
	h := newHarness(t, 3)
	l := h.leader()
	term1, _, _ := h.node(l).State()
	time.Sleep(500 * time.Millisecond)
	// With a healthy network the leader should stay put.
	term2, isLeader, _ := h.node(l).State()
	if !isLeader || term1 != term2 {
		t.Fatalf("leadership changed without failures: term %d -> %d", term1, term2)
	}
	for _, id := range h.ids {
		if term, _, leader := h.node(id).State(); term != term1 || leader != l {
			t.Errorf("%s sees term=%d leader=%q, want %d/%q", id, term, leader, term1, l)
		}
	}
}

func TestReElectionAfterLeaderFailure(t *testing.T) {
	h := newHarness(t, 3)
	old := h.leader()
	h.net.SetDown(old, true) // disconnect, don't crash
	var rest []string
	for _, id := range h.ids {
		if id != old {
			rest = append(rest, id)
		}
	}
	newL := h.leader(rest...)
	if newL == old {
		t.Fatal("old leader re-elected while disconnected")
	}
	h.net.SetDown(old, false)
	time.Sleep(300 * time.Millisecond)
	if _, isLeader, _ := h.node(old).State(); isLeader {
		// It may legitimately win a later election, but then there must still be one leader.
		h.leader()
	}
	h.propose("after-rejoin", 3)
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	h := newHarness(t, 3)
	l := h.leader()
	for _, id := range h.ids {
		if id != l {
			h.net.SetDown(id, true)
		}
	}
	time.Sleep(600 * time.Millisecond)
	for _, id := range h.ids {
		if id == l {
			continue
		}
		if _, isLeader, _ := h.node(id).State(); isLeader {
			t.Fatalf("%s became leader without a quorum", id)
		}
	}
}

func TestLogReplication(t *testing.T) {
	h := newHarness(t, 5)
	h.leader()
	for i := 0; i < 20; i++ {
		h.propose(fmt.Sprintf("cmd-%d", i), 5)
	}
}

func TestNoCommitWithoutMajority(t *testing.T) {
	h := newHarness(t, 5)
	l := h.leader()
	h.propose("before", 5)

	// Cut off 3 of 4 followers: the leader can append but not commit.
	cut := 0
	for _, id := range h.ids {
		if id != l && cut < 3 {
			h.net.SetDown(id, true)
			cut++
		}
	}
	idx, _, err := h.node(l).Propose([]byte("minority"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if n, _ := h.appliedCount(idx); n != 0 {
		t.Fatalf("entry committed on %d nodes without a majority", n)
	}

	for _, id := range h.ids {
		h.net.SetDown(id, false)
	}
	h.propose("after-heal", 5)
}

// An isolated leader keeps appending entries that must be discarded when it
// rejoins, because the majority side elected a new leader and moved on.
func TestDivergentLogIsRepaired(t *testing.T) {
	h := newHarness(t, 5)
	old := h.leader()
	h.propose("base", 5)

	var others []string
	for _, id := range h.ids {
		if id != old {
			others = append(others, id)
		}
	}
	h.net.Partition([]string{old}, others)
	for i := 0; i < 5; i++ {
		h.node(old).Propose([]byte(fmt.Sprintf("lost-%d", i)))
	}
	h.leader(others...)
	for i := 0; i < 5; i++ {
		h.propose(fmt.Sprintf("kept-%d", i), 4)
	}

	h.net.Heal()
	h.propose("final", 5)
	// The old leader must have the majority's history, not its own.
	st := h.node(old).Status(0)
	for _, e := range st.LogTail {
		if bytes.HasPrefix(e.Command, []byte("lost-")) {
			t.Fatalf("old leader still has discarded entry %q at %d", e.Command, e.Index)
		}
	}
}

func TestPersistenceAcrossFullRestart(t *testing.T) {
	h := newHarness(t, 3)
	h.leader()
	var last uint64
	for i := 0; i < 5; i++ {
		last = h.propose(fmt.Sprintf("p-%d", i), 3)
	}
	for _, id := range h.ids {
		h.crash(id)
	}
	for _, id := range h.ids {
		h.restart(id)
	}
	h.leader()
	// Every node re-applies the committed prefix after restart.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := h.appliedCount(last); n == 3 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.propose("after-restart", 3)
}

func TestReadIndex(t *testing.T) {
	h := newHarness(t, 3)
	l := h.leader()
	idx := h.propose("x", 3)
	ri, err := h.node(l).ReadIndex(ctxTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if ri < idx {
		t.Fatalf("read index %d < committed %d", ri, idx)
	}
	// A leader cut off from the majority must not serve reads.
	for _, id := range h.ids {
		if id != l {
			h.net.SetDown(id, true)
		}
	}
	if _, err := h.node(l).ReadIndex(ctxTimeout(300 * time.Millisecond)); err == nil {
		t.Fatal("isolated leader served a linearizable read")
	}
}

// TestChaos randomly crashes, restarts and partitions nodes while proposing.
// The harness checks safety on every apply; at the end the cluster must heal
// and make progress (liveness).
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	h := newHarnessWith(t, 5, harnessOpts{snapEvery: 7})
	h.net.SetDropRate(0.05)
	rng := rand.New(rand.NewSource(42))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, id := range h.ids {
				if r := h.node(id); !r.stopped.Load() {
					r.Propose([]byte(fmt.Sprintf("c-%d", i)))
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	for round := 0; round < 25; round++ {
		switch rng.Intn(3) {
		case 0:
			id := h.ids[rng.Intn(len(h.ids))]
			if !h.node(id).stopped.Load() {
				h.crash(id)
			}
		case 1:
			for _, id := range h.ids {
				if h.node(id).stopped.Load() {
					h.restart(id)
				}
			}
		case 2:
			perm := rng.Perm(len(h.ids))
			k := 1 + rng.Intn(2)
			var a, b []string
			for i, p := range perm {
				if i < k {
					a = append(a, h.ids[p])
				} else {
					b = append(b, h.ids[p])
				}
			}
			h.net.Partition(a, b)
		}
		time.Sleep(time.Duration(100+rng.Intn(200)) * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	h.net.SetDropRate(0)
	h.net.Heal()
	for _, id := range h.ids {
		if h.node(id).stopped.Load() {
			h.restart(id)
		}
	}
	h.propose("chaos-done", 5)
	h.mu.Lock()
	t.Logf("chaos: %d entries committed", len(h.committed))
	h.mu.Unlock()
}

func (h *harness) others(id string) []string {
	var out []string
	for _, x := range h.ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

func TestSnapshotCompactsLog(t *testing.T) {
	h := newHarnessWith(t, 3, harnessOpts{snapEvery: 10})
	h.leader()
	for i := 0; i < 45; i++ {
		h.propose(fmt.Sprintf("s-%d", i), 3)
	}
	for _, id := range h.ids {
		st := h.node(id).Status(0)
		if st.SnapshotIndex < 30 {
			t.Errorf("%s: snapshot index %d, want >= 30", id, st.SnapshotIndex)
		}
		if len(st.LogTail) > 20 {
			t.Errorf("%s: %d entries still in the log after compaction", id, len(st.LogTail))
		}
	}
}

// A follower that misses more entries than the leader still has in its log
// must be brought up to date with InstallSnapshot.
func TestInstallSnapshotCatchesUpFollower(t *testing.T) {
	h := newHarnessWith(t, 3, harnessOpts{snapEvery: 5})
	h.net.RecordEvents(100000)
	l := h.leader()
	h.propose("first", 3)
	f := h.others(l)[0]
	h.net.SetDown(f, true)
	for i := 0; i < 20; i++ {
		h.propose(fmt.Sprintf("missed-%d", i), 2)
	}
	if st := h.node(h.leader()).Status(0); st.SnapshotIndex <= h.node(f).Status(0).LastLogIndex {
		t.Fatalf("leader did not compact past the follower's log (snapshot %d)", st.SnapshotIndex)
	}
	h.net.SetDown(f, false)
	h.propose("final", 3)

	sent := false
	for _, e := range h.net.EventsSince(0) {
		if e.Kind == "snapshot" && e.To == f && !e.Dropped {
			sent = true
		}
	}
	if !sent {
		t.Fatalf("%s caught up without an InstallSnapshot", f)
	}
	if st := h.node(f).Status(0); st.SnapshotIndex == 0 {
		t.Fatalf("%s has no snapshot after catching up", f)
	}
}

func TestRestartFromSnapshot(t *testing.T) {
	h := newHarnessWith(t, 3, harnessOpts{snapEvery: 5})
	h.leader()
	for i := 0; i < 23; i++ {
		h.propose(fmt.Sprintf("r-%d", i), 3)
	}
	for _, id := range h.ids {
		h.crash(id)
	}
	for _, id := range h.ids {
		h.restart(id)
		if st := h.node(id).Status(0); st.SnapshotIndex < 20 {
			t.Errorf("%s restarted with snapshot index %d, want >= 20", id, st.SnapshotIndex)
		}
	}
	h.leader()
	h.propose("after-restart", 3)
}

// A crash between writing the snapshot and writing the compacted log leaves
// a snapshot that is newer than the log. Startup must finish the compaction.
func TestRecoverFromCrashBetweenSnapshotAndState(t *testing.T) {
	p, err := NewFilePersister(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log := []LogEntry{{Index: 0, Term: 0}}
	for i := uint64(1); i <= 10; i++ {
		log = append(log, LogEntry{Index: i, Term: 1, Command: []byte(fmt.Sprintf("c%d", i))})
	}
	if err := p.Save(PersistentState{CurrentTerm: 1, Log: log}); err != nil {
		t.Fatal(err)
	}
	if err := writeAtomic(p.snapPath(), Snapshot{Index: 6, Term: 1, Data: []byte("state@6")}); err != nil {
		t.Fatal(err)
	}

	applyCh := make(chan ApplyMsg, 16)
	r, err := New(Config{ID: "n1", Transport: NewLocalNetwork().Endpoint("n1"), Persister: p, ApplyCh: applyCh})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Stop()
	if m := <-applyCh; !m.IsSnapshot || m.Index != 6 || string(m.Snapshot) != "state@6" {
		t.Fatalf("first message = %+v, want the snapshot at 6", m)
	}
	if m := <-applyCh; m.IsSnapshot || m.Index != 7 || string(m.Command) != "c7" {
		t.Fatalf("second message = %+v, want entry 7", m)
	}
	if st := r.Status(0); st.SnapshotIndex != 6 {
		t.Fatalf("snapshot index %d, want 6", st.SnapshotIndex)
	}
}

// With PreVote, a follower that is cut off keeps failing its pre-vote and
// never raises its term, so it rejoins without deposing the leader.
func TestPreVotePreventsDisruption(t *testing.T) {
	h := newHarness(t, 3)
	l := h.leader()
	term0, _, _ := h.node(l).State()
	f := h.others(l)[0]
	h.net.SetDown(f, true)
	time.Sleep(time.Second) // several election timeouts
	if term, _, _ := h.node(f).State(); term != term0 {
		t.Fatalf("isolated follower raised its term %d -> %d", term0, term)
	}
	h.net.SetDown(f, false)
	time.Sleep(500 * time.Millisecond)
	if term, isLeader, _ := h.node(l).State(); !isLeader || term != term0 {
		t.Fatalf("leader disrupted by rejoining node: leader=%v term %d -> %d", isLeader, term0, term)
	}
	h.propose("still-stable", 3)
}

// The control experiment for TestPreVotePreventsDisruption: without PreVote,
// the isolated follower's term runs ahead and the leader has to step down
// when it comes back.
func TestWithoutPreVoteRejoiningNodeDisrupts(t *testing.T) {
	h := newHarnessWith(t, 3, harnessOpts{noPreVote: true, noCheckQuorum: true})
	l := h.leader()
	term0, _, _ := h.node(l).State()
	f := h.others(l)[0]
	h.net.SetDown(f, true)
	time.Sleep(time.Second)
	if term, _, _ := h.node(f).State(); term <= term0+1 {
		t.Fatalf("expected the isolated follower's term to run ahead, got %d (leader %d)", term, term0)
	}
	h.net.SetDown(f, false)
	time.Sleep(500 * time.Millisecond)
	if term, _, _ := h.node(l).State(); term == term0 {
		t.Fatalf("leader kept term %d; expected it to be deposed", term0)
	}
}

// With CheckQuorum, a leader that can no longer reach a majority steps down
// on its own instead of believing it is leader indefinitely.
func TestCheckQuorumLeaderStepsDown(t *testing.T) {
	h := newHarness(t, 5)
	l := h.leader()
	h.net.Partition([]string{l}, h.others(l))
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, isLeader, _ := h.node(l).State(); !isLeader {
			h.leader(h.others(l)...)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("isolated leader never stepped down")
}

func (h *harness) node(id string) *Raft {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.nodes[id]
}
