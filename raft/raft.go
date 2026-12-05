package raft

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Raft is a single consensus node.
type Raft struct {
	mu  sync.Mutex
	cfg Config

	// Persistent state (Figure 2). log[0] is a sentinel {Term, Index} for the
	// last entry covered by the snapshot, so the entry with index i lives at
	// log[i-log[0].Index]. Use the *At helpers instead of indexing directly.
	currentTerm uint64
	votedFor    string
	log         []LogEntry
	snapshot    []byte // state machine snapshot covering log[0].Index (never mutated)

	// Durability. Every change to the persistent state bumps stateVersion.
	// Term and vote changes, follower appends and compaction are written
	// synchronously. A leader's own appends are written by the flusher in
	// batches (group commit); durableIndex says how far its log is on disk,
	// and the leader only counts itself towards a majority up to there.
	// persistMu serializes disk writes; writtenVersion stops a slow batch
	// write from overwriting newer state written in the meantime.
	persistMu      sync.Mutex
	stateVersion   uint64
	writtenVersion uint64 // guarded by persistMu
	durableIndex   uint64
	flushCh        chan struct{}

	// Volatile state.
	role            Role
	leaderID        string
	commitIndex     uint64
	lastApplied     uint64
	pendingSnap     *Snapshot // installed or loaded, not yet delivered on ApplyCh
	lastHeardLeader time.Time
	nextReadRound   *readRound // ReadIndex calls waiting for the next confirmation round
	readLoopRunning bool

	// Leader state, reinitialized after each election.
	nextIndex     map[string]uint64
	matchIndex    map[string]uint64
	lastAck       map[string]time.Time // last reply from each peer in this term (CheckQuorum)
	sendingSnapTo map[string]bool      // an InstallSnapshot to this peer is in flight
	appendingTo   map[string]bool      // an AppendEntries with entries to this peer is in flight

	electionDeadline time.Time
	nextHeartbeat    time.Time

	applyCond *sync.Cond
	stopCh    chan struct{}
	stopped   atomic.Bool
	wg        sync.WaitGroup
	rng       *rand.Rand
}

// New creates a node, restores persisted state and starts its background loops.
func New(cfg Config) (*Raft, error) {
	cfg.DefaultTimings()
	if cfg.Transport == nil || cfg.Persister == nil || cfg.ApplyCh == nil {
		return nil, fmt.Errorf("raft: Transport, Persister and ApplyCh are required")
	}
	r := &Raft{
		cfg:     cfg,
		log:     []LogEntry{{Term: 0, Index: 0}},
		stopCh:  make(chan struct{}),
		flushCh: make(chan struct{}, 1),
		rng:     rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(hashString(cfg.ID)))),
	}
	r.applyCond = sync.NewCond(&r.mu)

	st, ok, err := cfg.Persister.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load state: %w", err)
	}
	if ok {
		r.currentTerm = st.CurrentTerm
		r.votedFor = st.VotedFor
		if len(st.Log) > 0 {
			r.log = st.Log
		}
	}
	snap, hasSnap, err := cfg.Persister.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: load snapshot: %w", err)
	}
	switch {
	case hasSnap && snap.Index > r.log[0].Index:
		// We crashed after writing the snapshot but before writing the
		// compacted state. The snapshot only covers committed entries, so
		// finishing the compaction now is safe.
		r.compactLogLocked(snap.Index, snap.Term)
		r.snapshot = snap.Data
	case hasSnap && snap.Index == r.log[0].Index:
		r.snapshot = snap.Data
	case r.log[0].Index > 0:
		return nil, fmt.Errorf("raft: log starts at index %d but there is no snapshot for it", r.log[0].Index)
	}
	if base := r.log[0]; base.Index > 0 {
		// Everything in the snapshot is committed. Hand it to the state
		// machine before any entry that follows it.
		r.commitIndex = base.Index
		r.pendingSnap = &Snapshot{Index: base.Index, Term: base.Term, Data: r.snapshot}
	}

	r.mu.Lock()
	r.durableIndex = r.lastLogIndexLocked()
	r.resetElectionTimerLocked()
	r.mu.Unlock()

	r.wg.Add(3)
	go r.ticker()
	go r.applier()
	go r.flusher()
	return r, nil
}

// Stop simulates a crash: background loops exit and RPCs are refused.
// Persisted state is kept by the Persister.
func (r *Raft) Stop() {
	if r.stopped.Swap(true) {
		return
	}
	close(r.stopCh)
	// Taking the lock here also waits for any handler that is mid-way
	// through a state change. Every handler re-checks `stopped` under the
	// lock, so nothing writes to the Persister after Stop returns (which
	// matters when a new node is started on the same Persister).
	r.mu.Lock()
	r.applyCond.Broadcast()
	r.mu.Unlock()
	r.wg.Wait()
}

func (r *Raft) ID() string { return r.cfg.ID }

func (r *Raft) logf(format string, args ...any) {
	if r.cfg.Logf != nil {
		r.cfg.Logf("[%s] "+format, append([]any{r.cfg.ID}, args...)...)
	}
}

// ---------------------------------------------------------------------------
// Helpers (all *Locked helpers require r.mu)

func (r *Raft) baseIndexLocked() uint64    { return r.log[0].Index }
func (r *Raft) lastLogIndexLocked() uint64 { return r.log[len(r.log)-1].Index }
func (r *Raft) lastLogTermLocked() uint64  { return r.log[len(r.log)-1].Term }
func (r *Raft) clusterSize() int           { return len(r.cfg.Peers) + 1 }
func (r *Raft) majority() int              { return r.clusterSize()/2 + 1 }

// termAtLocked returns the term of entry i. i must be >= the snapshot index
// (the snapshot's own index returns the sentinel's term).
func (r *Raft) termAtLocked(i uint64) uint64 { return r.log[i-r.log[0].Index].Term }

// entriesLocked returns a copy of entries [from, to].
func (r *Raft) entriesLocked(from, to uint64) []LogEntry {
	base := r.log[0].Index
	return cloneEntries(r.log[from-base : to-base+1])
}

// compactLogLocked drops every entry up to and including index, keeping a
// sentinel for it. Entries after index are kept only if our entry at index
// matches term (otherwise the rest of our log is from a dead branch).
func (r *Raft) compactLogLocked(index, term uint64) {
	base := r.log[0].Index
	newLog := []LogEntry{{Index: index, Term: term}}
	if index >= base && index <= r.lastLogIndexLocked() && r.termAtLocked(index) == term {
		newLog = append(newLog, r.log[index-base+1:]...)
	}
	r.log = newLog // a fresh slice, so the old entries can be garbage collected
}

func (r *Raft) stateLocked() PersistentState {
	return PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.log}
}

// persistLocked writes the persistent state synchronously.
func (r *Raft) persistLocked() {
	r.writeLocked(func(st PersistentState) error { return r.cfg.Persister.Save(st) })
}

func (r *Raft) persistWithSnapshotLocked() {
	snap := Snapshot{Index: r.log[0].Index, Term: r.log[0].Term, Data: r.snapshot}
	r.writeLocked(func(st PersistentState) error { return r.cfg.Persister.SaveWithSnapshot(st, snap) })
}

func (r *Raft) writeLocked(save func(PersistentState) error) {
	r.stateVersion++
	v := r.stateVersion
	r.persistMu.Lock()
	err := save(r.stateLocked())
	if err == nil && v > r.writtenVersion {
		r.writtenVersion = v
	}
	r.persistMu.Unlock()
	if err != nil {
		// Continuing without durable state would violate Raft's safety
		// guarantees, so a persistence failure is fatal.
		panic(fmt.Sprintf("raft %s: persist failed: %v", r.cfg.ID, err))
	}
	r.durableIndex = r.lastLogIndexLocked()
}

// appendedLocked records a leader append that the flusher will write.
func (r *Raft) appendedLocked() {
	r.stateVersion++
	select {
	case r.flushCh <- struct{}{}:
	default: // a flush is already pending and will include this entry
	}
}

// flusher writes the leader's new entries to disk in batches, outside the
// main lock, then lets them count towards the commit index.
func (r *Raft) flusher() {
	defer r.wg.Done()
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.flushCh:
		}
		r.mu.Lock()
		if r.stopped.Load() || r.durableIndex >= r.lastLogIndexLocked() {
			r.mu.Unlock()
			continue
		}
		v := r.stateVersion
		st := cloneState(r.stateLocked())
		last, lastTerm := r.lastLogIndexLocked(), r.lastLogTermLocked()
		r.mu.Unlock()

		r.persistMu.Lock()
		written := false
		if v > r.writtenVersion {
			if err := r.cfg.Persister.Save(st); err != nil {
				r.persistMu.Unlock()
				panic(fmt.Sprintf("raft %s: persist failed: %v", r.cfg.ID, err))
			}
			r.writtenVersion = v
			written = true
		}
		r.persistMu.Unlock()

		r.mu.Lock()
		// If the entry at `last` was replaced meanwhile, a synchronous
		// write already updated durableIndex.
		if written && last > r.durableIndex && last >= r.baseIndexLocked() &&
			last <= r.lastLogIndexLocked() && r.termAtLocked(last) == lastTerm {
			r.durableIndex = last
			r.advanceCommitLocked()
		}
		r.mu.Unlock()
	}
}

func (r *Raft) resetElectionTimerLocked() {
	min, max := r.cfg.ElectionTimeoutMin, r.cfg.ElectionTimeoutMax
	d := min
	if max > min {
		d += time.Duration(r.rng.Int63n(int64(max - min)))
	}
	r.electionDeadline = time.Now().Add(d)
}

// becomeFollowerLocked steps down. A higher term always wins (§5.1).
func (r *Raft) becomeFollowerLocked(term uint64) {
	if term > r.currentTerm {
		r.currentTerm = term
		r.votedFor = ""
		r.leaderID = ""
		r.persistLocked()
	}
	if r.role != Follower {
		r.logf("step down to follower (term %d)", r.currentTerm)
	}
	r.role = Follower
}

// inLeaseLocked reports whether this node believes a leader is alive: it is
// the leader itself, or it heard from one less than a minimum election
// timeout ago. With CheckQuorum on, such a node ignores vote requests, so a
// node that rejoins after a partition cannot depose a working leader.
func (r *Raft) inLeaseLocked() bool {
	if !r.cfg.CheckQuorum {
		return false
	}
	if r.role == Leader {
		return true
	}
	return r.leaderID != "" && time.Since(r.lastHeardLeader) < r.cfg.ElectionTimeoutMin
}

// quorumActiveLocked reports whether the leader heard from a majority
// (counting itself) within the last maximum election timeout.
func (r *Raft) quorumActiveLocked(now time.Time) bool {
	n := 1
	for _, p := range r.cfg.Peers {
		if now.Sub(r.lastAck[p]) <= r.cfg.ElectionTimeoutMax {
			n++
		}
	}
	return n >= r.majority()
}

// ---------------------------------------------------------------------------
// Background loops

func (r *Raft) ticker() {
	defer r.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case now := <-t.C:
			r.mu.Lock()
			switch {
			case r.role == Leader && r.cfg.CheckQuorum && !r.quorumActiveLocked(now):
				r.logf("no reply from a majority in %v; stepping down (CheckQuorum)", r.cfg.ElectionTimeoutMax)
				r.becomeFollowerLocked(r.currentTerm)
				r.leaderID = ""
				r.resetElectionTimerLocked()
			case r.role == Leader && !now.Before(r.nextHeartbeat):
				r.broadcastAppendLocked()
			case r.role != Leader && now.After(r.electionDeadline):
				if r.cfg.PreVote {
					r.startPreVoteLocked()
				} else {
					r.startElectionLocked()
				}
			}
			r.mu.Unlock()
		}
	}
}

// applier delivers snapshots and committed entries in order. It never holds
// the lock while sending on ApplyCh, so a slow consumer cannot block RPC
// handling.
func (r *Raft) applier() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		for r.pendingSnap == nil && r.lastApplied >= r.commitIndex && !r.stopped.Load() {
			r.applyCond.Wait()
		}
		if r.stopped.Load() {
			r.mu.Unlock()
			return
		}
		if snap := r.pendingSnap; snap != nil {
			r.pendingSnap = nil
			r.mu.Unlock()
			select {
			case r.cfg.ApplyCh <- ApplyMsg{IsSnapshot: true, Index: snap.Index, Term: snap.Term, Snapshot: snap.Data}:
			case <-r.stopCh:
				return
			}
			r.mu.Lock()
			if snap.Index > r.lastApplied {
				r.lastApplied = snap.Index
			}
			r.mu.Unlock()
			continue
		}
		// lastApplied >= log[0].Index here: a snapshot only ever covers
		// entries that were applied, or it is delivered first (above).
		batch := r.entriesLocked(r.lastApplied+1, r.commitIndex)
		r.mu.Unlock()

		for _, e := range batch {
			select {
			case r.cfg.ApplyCh <- ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Command}:
			case <-r.stopCh:
				return
			}
			r.mu.Lock()
			if e.Index > r.lastApplied {
				r.lastApplied = e.Index
			}
			r.mu.Unlock()
		}
	}
}

// ---------------------------------------------------------------------------
// Leader election (§5.2), PreVote (§9.6)

// startPreVoteLocked asks peers whether they would vote for us in the next
// term, without raising our own term. Only a majority of "yes" answers starts
// a real election.
func (r *Raft) startPreVoteLocked() {
	r.role = PreCandidate
	r.leaderID = ""
	r.resetElectionTimerLocked()

	term := r.currentTerm
	args := &RequestVoteArgs{
		Term:         term + 1,
		CandidateID:  r.cfg.ID,
		LastLogIndex: r.lastLogIndexLocked(),
		LastLogTerm:  r.lastLogTermLocked(),
		PreVote:      true,
	}
	r.logf("start pre-vote for term %d", term+1)

	votes := 1
	if votes >= r.majority() {
		r.startElectionLocked()
		return
	}
	for _, peer := range r.cfg.Peers {
		go func(peer string) {
			ctx, cancel := context.WithTimeout(context.Background(), r.cfg.RPCTimeout)
			defer cancel()
			reply, err := r.cfg.Transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.stopped.Load() {
				return
			}
			if reply.Term > r.currentTerm {
				r.becomeFollowerLocked(reply.Term)
				r.resetElectionTimerLocked()
				return
			}
			if r.role != PreCandidate || r.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes == r.majority() {
				r.startElectionLocked()
			}
		}(peer)
	}
}

func (r *Raft) startElectionLocked() {
	r.role = Candidate
	r.currentTerm++
	r.votedFor = r.cfg.ID
	r.leaderID = ""
	r.persistLocked()
	r.resetElectionTimerLocked()

	term := r.currentTerm
	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  r.cfg.ID,
		LastLogIndex: r.lastLogIndexLocked(),
		LastLogTerm:  r.lastLogTermLocked(),
	}
	r.logf("start election for term %d", term)

	votes := 1
	if votes >= r.majority() { // single-node cluster
		r.becomeLeaderLocked()
		return
	}
	for _, peer := range r.cfg.Peers {
		go func(peer string) {
			ctx, cancel := context.WithTimeout(context.Background(), r.cfg.RPCTimeout)
			defer cancel()
			reply, err := r.cfg.Transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.stopped.Load() {
				return
			}
			if reply.Term > r.currentTerm {
				r.becomeFollowerLocked(reply.Term)
				r.resetElectionTimerLocked()
				return
			}
			if r.role != Candidate || r.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes == r.majority() {
				r.becomeLeaderLocked()
			}
		}(peer)
	}
}

func (r *Raft) becomeLeaderLocked() {
	r.role = Leader
	r.leaderID = r.cfg.ID
	r.nextIndex = make(map[string]uint64, len(r.cfg.Peers))
	r.matchIndex = make(map[string]uint64, len(r.cfg.Peers))
	r.lastAck = make(map[string]time.Time, len(r.cfg.Peers))
	r.sendingSnapTo = make(map[string]bool, len(r.cfg.Peers))
	r.appendingTo = make(map[string]bool, len(r.cfg.Peers))
	// Append a no-op so entries from earlier terms can be committed
	// (§5.4.2 / Figure 8) and so ReadIndex has a current-term commit.
	r.log = append(r.log, LogEntry{Term: r.currentTerm, Index: r.lastLogIndexLocked() + 1})
	r.persistLocked()
	now := time.Now()
	for _, p := range r.cfg.Peers {
		r.nextIndex[p] = r.lastLogIndexLocked()
		r.matchIndex[p] = 0
		r.lastAck[p] = now // grace period: the voters just answered us
	}
	r.logf("became leader for term %d", r.currentTerm)
	r.advanceCommitLocked()
	r.broadcastAppendLocked()
}

// RequestVote handles an incoming vote or pre-vote request.
func (r *Raft) RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped.Load() {
		return nil, ErrStopped
	}

	reply := &RequestVoteReply{Term: r.currentTerm}
	if r.inLeaseLocked() {
		// We believe a leader is alive. Ignore the request entirely, even
		// its term, so a server that was partitioned away cannot force a
		// working leader to step down (§4.2.3).
		return reply, nil
	}
	// Election restriction (§5.4.1): only vote for candidates whose log is
	// at least as up to date as ours.
	upToDate := args.LastLogTerm > r.lastLogTermLocked() ||
		(args.LastLogTerm == r.lastLogTermLocked() && args.LastLogIndex >= r.lastLogIndexLocked())

	if args.PreVote {
		// Answer as if the election were real, but change nothing.
		reply.VoteGranted = args.Term > r.currentTerm && upToDate
		return reply, nil
	}

	if args.Term > r.currentTerm {
		r.becomeFollowerLocked(args.Term)
		reply.Term = r.currentTerm
	}
	if args.Term < r.currentTerm {
		return reply, nil
	}
	if (r.votedFor == "" || r.votedFor == args.CandidateID) && upToDate {
		r.votedFor = args.CandidateID
		r.persistLocked()
		r.resetElectionTimerLocked()
		reply.VoteGranted = true
	}
	return reply, nil
}

// ---------------------------------------------------------------------------
// Log replication (§5.3) and snapshots (§7)

func (r *Raft) broadcastAppendLocked() {
	r.nextHeartbeat = time.Now().Add(r.cfg.HeartbeatInterval)
	term := r.currentTerm
	for _, peer := range r.cfg.Peers {
		go r.replicateTo(peer, term)
	}
}

// replicateTo sends one AppendEntries (or, if the peer needs entries we have
// already compacted, an InstallSnapshot) to peer. It returns true if the
// peer acknowledged us as leader of term (used by ReadIndex).
func (r *Raft) replicateTo(peer string, term uint64) bool {
	r.mu.Lock()
	if r.role != Leader || r.currentTerm != term || r.stopped.Load() {
		r.mu.Unlock()
		return false
	}
	base := r.baseIndexLocked()
	last := r.lastLogIndexLocked()
	next := r.nextIndex[peer]
	if next > last+1 {
		next = last + 1
	}
	heartbeatOnly := false
	if next <= base {
		switch {
		case r.appendingTo[peer]:
			// Entries to this peer are still in flight; their reply will
			// probably move nextIndex past the snapshot. Wait for it rather
			// than ship the whole snapshot to a follower that is only a
			// round trip behind.
			r.mu.Unlock()
			return false
		case r.sendingSnapTo[peer]:
			// A snapshot is in transit (it can take a while). Keep sending
			// empty heartbeats anchored at the snapshot index so the
			// follower's election timer doesn't fire in the meantime.
			next, heartbeatOnly = base+1, true
		default:
			r.sendingSnapTo[peer] = true
			args := &InstallSnapshotArgs{
				Term:              term,
				LeaderID:          r.cfg.ID,
				LastIncludedIndex: base,
				LastIncludedTerm:  r.log[0].Term,
				Data:              r.snapshot,
			}
			r.mu.Unlock()
			return r.sendSnapshot(peer, term, args)
		}
	}
	prev := next - 1
	end := last
	if max := uint64(r.cfg.MaxEntriesPerRPC); end-prev > max {
		end = prev + max
	}
	// Keep at most one batch of entries in flight per peer. Meanwhile new
	// entries pile up and go out together when it is answered, and other
	// calls (heartbeats, ReadIndex rounds) send no entries.
	var entries []LogEntry
	carrying := false
	if next <= end && !r.appendingTo[peer] && !heartbeatOnly {
		entries = r.entriesLocked(next, end)
		r.appendingTo[peer] = true
		carrying = true
	}
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     r.cfg.ID,
		PrevLogIndex: prev,
		PrevLogTerm:  r.termAtLocked(prev),
		Entries:      entries,
		LeaderCommit: r.commitIndex,
	}
	r.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.RPCTimeout)
	defer cancel()
	reply, err := r.cfg.Transport.AppendEntries(ctx, peer, args)

	r.mu.Lock()
	defer r.mu.Unlock()
	if carrying && r.role == Leader && r.currentTerm == term {
		r.appendingTo[peer] = false
	}
	if err != nil || r.stopped.Load() {
		return false
	}
	if reply.Term > r.currentTerm {
		r.becomeFollowerLocked(reply.Term)
		r.resetElectionTimerLocked()
		return false
	}
	if r.role != Leader || r.currentTerm != term {
		return false
	}
	r.lastAck[peer] = time.Now()
	if reply.Success {
		match := prev + uint64(len(args.Entries))
		if match > r.matchIndex[peer] {
			r.matchIndex[peer] = match
		}
		r.nextIndex[peer] = r.matchIndex[peer] + 1
		r.advanceCommitLocked()
		// Only the reply to a batch schedules the next one. (If a
		// heartbeat's reply did, heartbeats sent while a batch is in flight
		// would ping-pong as fast as the network allows.)
		if carrying && r.nextIndex[peer] <= r.lastLogIndexLocked() {
			go r.replicateTo(peer, term) // more to send
		}
		return true
	}

	// Fast log backup: jump over the whole conflicting term. If the new
	// nextIndex falls inside our snapshot, the next round sends the snapshot.
	newNext := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for i := r.lastLogIndexLocked(); i > r.baseIndexLocked(); i-- {
			t := r.termAtLocked(i)
			if t == reply.ConflictTerm {
				newNext = i + 1
				break
			}
			if t < reply.ConflictTerm {
				break
			}
		}
	}
	if newNext < 1 {
		newNext = 1
	}
	if newNext < r.nextIndex[peer] {
		r.nextIndex[peer] = newNext
		go r.replicateTo(peer, term)
	}
	return true // the peer accepted our term even though logs differ
}

func (r *Raft) sendSnapshot(peer string, term uint64, args *InstallSnapshotArgs) bool {
	// A snapshot can be much bigger than a heartbeat; give it more time.
	ctx, cancel := context.WithTimeout(context.Background(), 4*r.cfg.RPCTimeout)
	defer cancel()
	reply, err := r.cfg.Transport.InstallSnapshot(ctx, peer, args)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.currentTerm == term && r.sendingSnapTo != nil {
		r.sendingSnapTo[peer] = false
	}
	if err != nil || r.stopped.Load() {
		return false
	}
	if reply.Term > r.currentTerm {
		r.becomeFollowerLocked(reply.Term)
		r.resetElectionTimerLocked()
		return false
	}
	if r.role != Leader || r.currentTerm != term {
		return false
	}
	r.lastAck[peer] = time.Now()
	if args.LastIncludedIndex > r.matchIndex[peer] {
		r.matchIndex[peer] = args.LastIncludedIndex
	}
	r.nextIndex[peer] = r.matchIndex[peer] + 1
	r.advanceCommitLocked()
	if r.nextIndex[peer] <= r.lastLogIndexLocked() {
		go r.replicateTo(peer, term)
	}
	return true
}

// advanceCommitLocked commits the highest index replicated on a majority,
// but only for entries from the current term (§5.4.2).
func (r *Raft) advanceCommitLocked() {
	if r.role != Leader {
		return
	}
	matches := make([]uint64, 0, r.clusterSize())
	matches = append(matches, r.durableIndex) // our own copy counts once it is on disk
	for _, p := range r.cfg.Peers {
		matches = append(matches, r.matchIndex[p])
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	n := matches[r.majority()-1] // replicated on at least a majority
	if n > r.commitIndex && r.termAtLocked(n) == r.currentTerm {
		r.commitIndex = n
		r.applyCond.Broadcast()
	}
}

// acceptLeaderLocked is the common part of handling AppendEntries and
// InstallSnapshot from a leader whose term is at least ours.
func (r *Raft) acceptLeaderLocked(term uint64, leader string) {
	if term > r.currentTerm || r.role != Follower {
		r.becomeFollowerLocked(term)
	}
	r.leaderID = leader
	r.lastHeardLeader = time.Now()
	r.resetElectionTimerLocked()
}

// AppendEntries handles an incoming AppendEntries (also used as heartbeat).
func (r *Raft) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped.Load() {
		return nil, ErrStopped
	}

	reply := &AppendEntriesReply{Term: r.currentTerm}
	if args.Term < r.currentTerm {
		return reply, nil
	}
	r.acceptLeaderLocked(args.Term, args.LeaderID)
	reply.Term = r.currentTerm

	base := r.baseIndexLocked()
	prevIndex, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if prevIndex < base {
		// The start of this RPC is already inside our snapshot. Those
		// entries are committed, so they match the leader's: skip them.
		skip := base - prevIndex
		if uint64(len(entries)) <= skip {
			entries = nil
		} else {
			entries = entries[skip:]
		}
		prevIndex, prevTerm = base, r.log[0].Term
	}

	last := r.lastLogIndexLocked()
	if prevIndex > last {
		reply.ConflictIndex = last + 1
		return reply, nil
	}
	if t := r.termAtLocked(prevIndex); t != prevTerm {
		reply.ConflictTerm = t
		i := prevIndex
		for i > base+1 && r.termAtLocked(i-1) == t {
			i--
		}
		reply.ConflictIndex = i
		return reply, nil
	}

	// Append new entries, truncating only on a real conflict so that a
	// stale, reordered RPC can never shorten our log.
	changed := false
	for i, e := range entries {
		if e.Index <= r.lastLogIndexLocked() {
			if r.termAtLocked(e.Index) == e.Term {
				continue
			}
			r.log = r.log[:e.Index-base]
		}
		r.log = append(r.log, entries[i:]...)
		changed = true
		break
	}
	if changed {
		r.persistLocked()
	}

	if args.LeaderCommit > r.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		c := args.LeaderCommit
		if lastNew < c {
			c = lastNew
		}
		if c > r.commitIndex {
			r.commitIndex = c
			r.applyCond.Broadcast()
		}
	}
	reply.Success = true
	return reply, nil
}

// InstallSnapshot replaces this follower's state with the leader's snapshot.
func (r *Raft) InstallSnapshot(args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped.Load() {
		return nil, ErrStopped
	}

	reply := &InstallSnapshotReply{Term: r.currentTerm}
	if args.Term < r.currentTerm {
		return reply, nil
	}
	r.acceptLeaderLocked(args.Term, args.LeaderID)
	reply.Term = r.currentTerm

	if args.LastIncludedIndex <= r.commitIndex {
		// We already have (and will apply) everything it covers.
		return reply, nil
	}
	r.compactLogLocked(args.LastIncludedIndex, args.LastIncludedTerm)
	r.snapshot = append([]byte(nil), args.Data...)
	r.commitIndex = args.LastIncludedIndex
	r.persistWithSnapshotLocked()
	r.pendingSnap = &Snapshot{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm, Data: r.snapshot}
	r.applyCond.Broadcast()
	r.logf("installed snapshot up to index %d from %s", args.LastIncludedIndex, args.LeaderID)
	return reply, nil
}

// ---------------------------------------------------------------------------
// Client-facing API

// Propose appends a command to the leader's log. It returns the index and
// term the entry will occupy if it commits. The entry is committed only once
// it appears on ApplyCh with the same term.
func (r *Raft) Propose(cmd []byte) (index, term uint64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped.Load() {
		return 0, 0, ErrStopped
	}
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	e := LogEntry{Term: r.currentTerm, Index: r.lastLogIndexLocked() + 1, Command: cmd}
	r.log = append(r.log, e)
	r.appendedLocked()
	// Replicate while our own disk write is in progress (§10.2.1): the
	// entry commits once a majority of nodes, possibly without us, have it
	// on disk. Peers with a batch already in flight pick the entry up when
	// that batch is answered.
	for _, p := range r.cfg.Peers {
		if !r.appendingTo[p] && !r.sendingSnapTo[p] {
			go r.replicateTo(p, r.currentTerm)
		}
	}
	return e.Index, e.Term, nil
}

// Snapshot tells Raft that the state machine has captured every entry up to
// and including index in data. Raft discards those entries from its log and
// sends data to followers that fall too far behind. index must be committed.
func (r *Raft) Snapshot(index uint64, data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped.Load() {
		return ErrStopped
	}
	if index <= r.baseIndexLocked() {
		return nil // already covered by a newer snapshot
	}
	if index > r.commitIndex {
		return fmt.Errorf("raft: cannot snapshot index %d beyond commit index %d", index, r.commitIndex)
	}
	r.compactLogLocked(index, r.termAtLocked(index))
	r.snapshot = append([]byte(nil), data...)
	r.persistWithSnapshotLocked()
	return nil
}

// ReadIndex implements linearizable reads without writing to the log:
// record the commit index, confirm we are still leader by hearing from a
// majority, then the caller waits until the state machine has applied
// at least the returned index before reading.
//
// Concurrent calls share confirmation rounds: a call joins the next round
// that has not started yet. Every heartbeat of that round is sent after the
// call recorded its index, so a majority of acks still proves that no newer
// leader existed at that moment. Under load this turns one heartbeat round
// per read into one round per batch of reads.
func (r *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	r.mu.Lock()
	if r.stopped.Load() {
		r.mu.Unlock()
		return 0, ErrStopped
	}
	if r.role != Leader {
		r.mu.Unlock()
		return 0, ErrNotLeader
	}
	if r.termAtLocked(r.commitIndex) != r.currentTerm {
		r.mu.Unlock()
		return 0, ErrNotReady
	}
	readIndex, term := r.commitIndex, r.currentTerm
	b := r.nextReadRound
	if b == nil || b.term != term {
		b = &readRound{term: term, done: make(chan struct{})}
		r.nextReadRound = b
	}
	if !r.readLoopRunning {
		r.readLoopRunning = true
		go r.readLoop()
	}
	r.mu.Unlock()

	select {
	case <-b.done:
		if b.err != nil {
			return 0, b.err
		}
		return readIndex, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// readRound is one leadership confirmation shared by many ReadIndex calls.
type readRound struct {
	term uint64
	done chan struct{}
	err  error
}

// readLoop runs confirmation rounds back to back while reads are waiting.
func (r *Raft) readLoop() {
	for {
		r.mu.Lock()
		b := r.nextReadRound
		r.nextReadRound = nil
		if b == nil || r.stopped.Load() {
			r.readLoopRunning = false
			r.mu.Unlock()
			if b != nil {
				b.err = ErrStopped
				close(b.done)
			}
			return
		}
		peers := r.cfg.Peers
		r.mu.Unlock()

		b.err = r.confirmLeadership(b.term, peers)
		close(b.done)
	}
}

// confirmLeadership sends one round of AppendEntries and waits for a
// majority to accept us as leader of term.
func (r *Raft) confirmLeadership(term uint64, peers []string) error {
	acks := make(chan bool, len(peers))
	for _, p := range peers {
		go func(p string) { acks <- r.replicateTo(p, term) }(p)
	}
	got := 1
	for range peers {
		if got >= r.majority() {
			break
		}
		if <-acks {
			got++
		}
	}
	if got < r.majority() {
		return ErrNoQuorum
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.role != Leader || r.currentTerm != term {
		return ErrNotLeader
	}
	return nil
}

// State returns (term, isLeader, leaderID).
func (r *Raft) State() (uint64, bool, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.currentTerm, r.role == Leader, r.leaderID
}

// Status returns a snapshot for monitoring. tail limits the log entries returned.
func (r *Raft) Status(tail int) Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Status{
		ID:            r.cfg.ID,
		Role:          r.role,
		Term:          r.currentTerm,
		VotedFor:      r.votedFor,
		LeaderID:      r.leaderID,
		CommitIndex:   r.commitIndex,
		LastApplied:   r.lastApplied,
		LastLogIndex:  r.lastLogIndexLocked(),
		LastLogTerm:   r.lastLogTermLocked(),
		SnapshotIndex: r.log[0].Index,
		SnapshotTerm:  r.log[0].Term,
		SnapshotBytes: len(r.snapshot),
	}
	if r.role != Leader {
		s.ElectionDeadline = time.Until(r.electionDeadline).Milliseconds()
	} else {
		s.MatchIndex = make(map[string]uint64, len(r.matchIndex))
		s.NextIndex = make(map[string]uint64, len(r.nextIndex))
		for k, v := range r.matchIndex {
			s.MatchIndex[k] = v
		}
		for k, v := range r.nextIndex {
			s.NextIndex[k] = v
		}
	}
	start := 1
	if tail > 0 && len(r.log)-tail > start {
		start = len(r.log) - tail
	}
	s.LogTail = cloneEntries(r.log[start:])
	return s
}

func hashString(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}
