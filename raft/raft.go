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

	// Persistent state (Figure 2). log[0] is a sentinel {Term:0, Index:0},
	// so log[i].Index == i (no compaction yet).
	currentTerm uint64
	votedFor    string
	log         []LogEntry

	// Volatile state.
	role        Role
	leaderID    string
	commitIndex uint64
	lastApplied uint64

	// Leader state, reinitialized after each election.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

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
		cfg:    cfg,
		log:    []LogEntry{{Term: 0, Index: 0}},
		stopCh: make(chan struct{}),
		rng:    rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(hashString(cfg.ID)))),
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

	r.mu.Lock()
	r.resetElectionTimerLocked()
	r.mu.Unlock()

	r.wg.Add(2)
	go r.ticker()
	go r.applier()
	return r, nil
}

// Stop simulates a crash: background loops exit and RPCs are refused.
// Persisted state is kept by the Persister.
func (r *Raft) Stop() {
	if r.stopped.Swap(true) {
		return
	}
	close(r.stopCh)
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

func (r *Raft) lastLogIndexLocked() uint64 { return r.log[len(r.log)-1].Index }
func (r *Raft) lastLogTermLocked() uint64  { return r.log[len(r.log)-1].Term }
func (r *Raft) clusterSize() int           { return len(r.cfg.Peers) + 1 }
func (r *Raft) majority() int              { return r.clusterSize()/2 + 1 }

func (r *Raft) persistLocked() {
	if err := r.cfg.Persister.Save(PersistentState{CurrentTerm: r.currentTerm, VotedFor: r.votedFor, Log: r.log}); err != nil {
		// Continuing without durable state would violate Raft's safety
		// guarantees, so a persistence failure is fatal.
		panic(fmt.Sprintf("raft %s: persist failed: %v", r.cfg.ID, err))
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
			case r.role == Leader && !now.Before(r.nextHeartbeat):
				r.broadcastAppendLocked()
			case r.role != Leader && now.After(r.electionDeadline):
				r.startElectionLocked()
			}
			r.mu.Unlock()
		}
	}
}

// applier delivers committed entries in order. It never holds the lock while
// sending on ApplyCh, so a slow consumer cannot block RPC handling.
func (r *Raft) applier() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		for r.lastApplied >= r.commitIndex && !r.stopped.Load() {
			r.applyCond.Wait()
		}
		if r.stopped.Load() {
			r.mu.Unlock()
			return
		}
		start, end := r.lastApplied+1, r.commitIndex
		batch := cloneEntries(r.log[start : end+1])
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
// Leader election (§5.2)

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
	// Append a no-op so entries from earlier terms can be committed
	// (§5.4.2 / Figure 8) and so ReadIndex has a current-term commit.
	r.log = append(r.log, LogEntry{Term: r.currentTerm, Index: r.lastLogIndexLocked() + 1})
	r.persistLocked()
	for _, p := range r.cfg.Peers {
		r.nextIndex[p] = r.lastLogIndexLocked()
		r.matchIndex[p] = 0
	}
	r.logf("became leader for term %d", r.currentTerm)
	r.advanceCommitLocked()
	r.broadcastAppendLocked()
}

// RequestVote handles an incoming vote request.
func (r *Raft) RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	if r.stopped.Load() {
		return nil, ErrStopped
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if args.Term > r.currentTerm {
		r.becomeFollowerLocked(args.Term)
	}
	reply := &RequestVoteReply{Term: r.currentTerm}
	if args.Term < r.currentTerm {
		return reply, nil
	}
	// Election restriction (§5.4.1): only vote for candidates whose log is
	// at least as up to date as ours.
	upToDate := args.LastLogTerm > r.lastLogTermLocked() ||
		(args.LastLogTerm == r.lastLogTermLocked() && args.LastLogIndex >= r.lastLogIndexLocked())
	if (r.votedFor == "" || r.votedFor == args.CandidateID) && upToDate {
		r.votedFor = args.CandidateID
		r.persistLocked()
		r.resetElectionTimerLocked()
		reply.VoteGranted = true
	}
	return reply, nil
}

// ---------------------------------------------------------------------------
// Log replication (§5.3)

func (r *Raft) broadcastAppendLocked() {
	r.nextHeartbeat = time.Now().Add(r.cfg.HeartbeatInterval)
	term := r.currentTerm
	for _, peer := range r.cfg.Peers {
		go r.replicateTo(peer, term)
	}
}

// replicateTo sends one AppendEntries to peer. It returns true if the peer
// acknowledged us as leader of term (used by ReadIndex).
func (r *Raft) replicateTo(peer string, term uint64) bool {
	r.mu.Lock()
	if r.role != Leader || r.currentTerm != term || r.stopped.Load() {
		r.mu.Unlock()
		return false
	}
	next := r.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	last := r.lastLogIndexLocked()
	if next > last+1 {
		next = last + 1
	}
	prev := next - 1
	end := last
	if max := uint64(r.cfg.MaxEntriesPerRPC); end-prev > max {
		end = prev + max
	}
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     r.cfg.ID,
		PrevLogIndex: prev,
		PrevLogTerm:  r.log[prev].Term,
		Entries:      cloneEntries(r.log[next : end+1]),
		LeaderCommit: r.commitIndex,
	}
	r.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.RPCTimeout)
	defer cancel()
	reply, err := r.cfg.Transport.AppendEntries(ctx, peer, args)
	if err != nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped.Load() {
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
	if reply.Success {
		match := prev + uint64(len(args.Entries))
		if match > r.matchIndex[peer] {
			r.matchIndex[peer] = match
		}
		r.nextIndex[peer] = r.matchIndex[peer] + 1
		r.advanceCommitLocked()
		if r.nextIndex[peer] <= r.lastLogIndexLocked() {
			go r.replicateTo(peer, term) // more to send
		}
		return true
	}

	// Fast log backup: jump over the whole conflicting term.
	newNext := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for i := r.lastLogIndexLocked(); i > 0; i-- {
			if r.log[i].Term == reply.ConflictTerm {
				newNext = i + 1
				break
			}
			if r.log[i].Term < reply.ConflictTerm {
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

// advanceCommitLocked commits the highest index replicated on a majority,
// but only for entries from the current term (§5.4.2).
func (r *Raft) advanceCommitLocked() {
	if r.role != Leader {
		return
	}
	matches := make([]uint64, 0, r.clusterSize())
	matches = append(matches, r.lastLogIndexLocked())
	for _, p := range r.cfg.Peers {
		matches = append(matches, r.matchIndex[p])
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	n := matches[r.majority()-1] // replicated on at least a majority
	if n > r.commitIndex && r.log[n].Term == r.currentTerm {
		r.commitIndex = n
		r.applyCond.Broadcast()
	}
}

// AppendEntries handles an incoming AppendEntries (also used as heartbeat).
func (r *Raft) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if r.stopped.Load() {
		return nil, ErrStopped
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	reply := &AppendEntriesReply{Term: r.currentTerm}
	if args.Term < r.currentTerm {
		return reply, nil
	}
	if args.Term > r.currentTerm || r.role != Follower {
		r.becomeFollowerLocked(args.Term)
	}
	reply.Term = r.currentTerm
	r.leaderID = args.LeaderID
	r.resetElectionTimerLocked()

	last := r.lastLogIndexLocked()
	if args.PrevLogIndex > last {
		reply.ConflictIndex = last + 1
		return reply, nil
	}
	if t := r.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		reply.ConflictTerm = t
		i := args.PrevLogIndex
		for i > 1 && r.log[i-1].Term == t {
			i--
		}
		reply.ConflictIndex = i
		return reply, nil
	}

	// Append new entries, truncating only on a real conflict so that a
	// stale, reordered RPC can never shorten our log.
	changed := false
	for i, e := range args.Entries {
		if e.Index <= r.lastLogIndexLocked() {
			if r.log[e.Index].Term == e.Term {
				continue
			}
			r.log = r.log[:e.Index]
		}
		r.log = append(r.log, args.Entries[i:]...)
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

// ---------------------------------------------------------------------------
// Client-facing API

// Propose appends a command to the leader's log. It returns the index and
// term the entry will occupy if it commits. The entry is committed only once
// it appears on ApplyCh with the same term.
func (r *Raft) Propose(cmd []byte) (index, term uint64, err error) {
	if r.stopped.Load() {
		return 0, 0, ErrStopped
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	e := LogEntry{Term: r.currentTerm, Index: r.lastLogIndexLocked() + 1, Command: cmd}
	r.log = append(r.log, e)
	r.persistLocked()
	r.advanceCommitLocked() // single-node cluster commits immediately
	r.broadcastAppendLocked()
	return e.Index, e.Term, nil
}

// ReadIndex implements linearizable reads without writing to the log:
// record the commit index, confirm we are still leader by hearing from a
// majority, then the caller waits until the state machine has applied
// at least the returned index before reading.
func (r *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	if r.stopped.Load() {
		return 0, ErrStopped
	}
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return 0, ErrNotLeader
	}
	if r.log[r.commitIndex].Term != r.currentTerm {
		r.mu.Unlock()
		return 0, ErrNotReady
	}
	readIndex, term := r.commitIndex, r.currentTerm
	peers := r.cfg.Peers
	r.mu.Unlock()

	acks := make(chan bool, len(peers))
	for _, p := range peers {
		go func(p string) { acks <- r.replicateTo(p, term) }(p)
	}
	got := 1
	for range peers {
		if got >= r.majority() {
			break
		}
		select {
		case ok := <-acks:
			if ok {
				got++
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if got < r.majority() {
		return 0, ErrNoQuorum
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.role != Leader || r.currentTerm != term {
		return 0, ErrNotLeader
	}
	return readIndex, nil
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
		ID:           r.cfg.ID,
		Role:         r.role,
		Term:         r.currentTerm,
		VotedFor:     r.votedFor,
		LeaderID:     r.leaderID,
		CommitIndex:  r.commitIndex,
		LastApplied:  r.lastApplied,
		LastLogIndex: r.lastLogIndexLocked(),
		LastLogTerm:  r.lastLogTermLocked(),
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
