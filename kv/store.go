// Package kv is a linearizable key-value state machine on top of Raft.
//
// Writes (put, delete, compare-and-swap) go through the replicated log.
// Reads use Raft's ReadIndex: the leader confirms it still holds a quorum,
// then serves the read locally once its state machine has caught up, so reads
// never return stale data even though they are not written to the log.
//
// Commands may carry a client session (ClientID, Seq). The store remembers
// the last sequence number and result per client, so a request that is
// retried after a timeout is applied at most once: the retry gets the
// original result instead of running again. Together with a client that
// retries until it gets an answer, every write takes effect exactly once.
//
// The store snapshots its map and session table every Options.SnapshotEvery
// applied entries, which lets Raft discard the log behind it.
package kv

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/ismailt04/raftkv/raft"
)

type Op string

const (
	OpPut    Op = "put"
	OpDelete Op = "delete"
	OpCAS    Op = "cas"
)

// Command is the payload stored in each Raft log entry.
type Command struct {
	Op       Op      `json:"op"`
	Key      string  `json:"key"`
	Value    string  `json:"value,omitempty"`
	Expected *string `json:"expected,omitempty"` // CAS: nil means "key must not exist"

	// Optional client session for exactly-once writes. A client must use
	// increasing Seq values and send one request at a time.
	ClientID string `json:"clientId,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

// Result of applying a command.
type Result struct {
	OK       bool   `json:"ok"`                 // CAS succeeded / delete found the key
	Previous string `json:"previous,omitempty"` // value before the write
	Existed  bool   `json:"existed"`
	Index    uint64 `json:"index"` // log index the write committed at
	// Duplicate is set when this request had already been applied (a
	// retry); the result is the one recorded the first time.
	Duplicate bool `json:"duplicate,omitempty"`
}

// session is the latest request seen from one client.
type session struct {
	Seq    uint64 `json:"seq"`
	Result Result `json:"result"`
}

// snapshotState is what the store writes into a Raft snapshot.
type snapshotState struct {
	Data     map[string]string  `json:"data"`
	Sessions map[string]session `json:"sessions"`
}

// Options configures a Store.
type Options struct {
	// SnapshotEvery makes the store snapshot after this many applied
	// entries so Raft can compact its log. 0 disables snapshots.
	SnapshotEvery uint64
}

var (
	ErrLostLeadership = errors.New("kv: leadership lost before the write committed; retry")
	ErrNotFound       = errors.New("kv: key not found")
	// ErrUnknownOutcome means a snapshot replaced the log before we saw
	// whether our entry committed. Retry with the same session to find out.
	ErrUnknownOutcome = errors.New("kv: outcome unknown (state was replaced by a snapshot); retry")
)

// NotLeaderError tells the client where to go instead.
type NotLeaderError struct{ LeaderID string }

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return "kv: not the leader (leader unknown)"
	}
	return "kv: not the leader, try " + e.LeaderID
}

type waiter struct {
	term uint64
	ch   chan applied
}

type applied struct {
	term    uint64
	result  Result
	unknown bool
}

// Store applies committed commands to an in-memory map.
type Store struct {
	raft *raft.Raft
	opts Options

	mu           sync.Mutex
	data         map[string]string
	sessions     map[string]session
	applied      uint64
	lastSnapshot uint64
	waiters      map[uint64]waiter
	progress     chan struct{} // closed and replaced whenever applied advances
}

// New creates the store. Call Run with the node's apply channel.
func New(opts Options) *Store {
	return &Store{
		opts:     opts,
		data:     map[string]string{},
		sessions: map[string]session{},
		waiters:  map[uint64]waiter{},
		progress: make(chan struct{}),
	}
}

// Attach wires the Raft node used for proposals and reads.
func (s *Store) Attach(r *raft.Raft) { s.raft = r }

// Run consumes committed entries until applyCh is closed or stop fires.
func (s *Store) Run(applyCh <-chan raft.ApplyMsg, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			s.failWaiters()
			return
		case msg, ok := <-applyCh:
			if !ok {
				s.failWaiters()
				return
			}
			s.apply(msg)
		}
	}
}

func (s *Store) apply(msg raft.ApplyMsg) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg.Index <= s.applied {
		return // already applied
	}
	if msg.IsSnapshot {
		s.restoreLocked(msg)
		return
	}
	var res Result
	if msg.Command != nil {
		var cmd Command
		if err := json.Unmarshal(msg.Command, &cmd); err == nil {
			res = s.applyCommandLocked(cmd, msg.Index)
		}
	}
	if res.Index == 0 {
		res.Index = msg.Index // a duplicate keeps the index it first committed at
	}
	s.applied = msg.Index
	if w, ok := s.waiters[msg.Index]; ok {
		w.ch <- applied{term: msg.Term, result: res}
		delete(s.waiters, msg.Index)
	}
	s.signalLocked()
	s.maybeSnapshotLocked()
}

// applyCommandLocked runs cmd unless its session shows it already ran.
func (s *Store) applyCommandLocked(cmd Command, index uint64) Result {
	if cmd.ClientID == "" {
		return s.execLocked(cmd)
	}
	if sess, ok := s.sessions[cmd.ClientID]; ok && cmd.Seq <= sess.Seq {
		// A retry of a request that already committed (or an even older
		// one whose client has since moved on). Don't run it again.
		r := sess.Result
		if cmd.Seq != sess.Seq {
			r = Result{}
		}
		r.Duplicate = true
		return r
	}
	r := s.execLocked(cmd)
	r.Index = index
	s.sessions[cmd.ClientID] = session{Seq: cmd.Seq, Result: r}
	return r
}

func (s *Store) restoreLocked(msg raft.ApplyMsg) {
	var st snapshotState
	if err := json.Unmarshal(msg.Snapshot, &st); err != nil {
		// Raft only hands us snapshots we produced; this is a bug.
		panic("kv: corrupt snapshot: " + err.Error())
	}
	if st.Data == nil {
		st.Data = map[string]string{}
	}
	if st.Sessions == nil {
		st.Sessions = map[string]session{}
	}
	s.data, s.sessions = st.Data, st.Sessions
	s.applied, s.lastSnapshot = msg.Index, msg.Index
	// Proposals we were waiting on at or below the snapshot index may or
	// may not be in it; we can no longer tell which.
	for idx, w := range s.waiters {
		if idx <= msg.Index {
			w.ch <- applied{unknown: true}
			delete(s.waiters, idx)
		}
	}
	s.signalLocked()
}

func (s *Store) maybeSnapshotLocked() {
	if s.opts.SnapshotEvery == 0 || s.raft == nil || s.applied-s.lastSnapshot < s.opts.SnapshotEvery {
		return
	}
	data, err := json.Marshal(snapshotState{Data: s.data, Sessions: s.sessions})
	if err != nil {
		return
	}
	if err := s.raft.Snapshot(s.applied, data); err == nil {
		s.lastSnapshot = s.applied
	}
}

func (s *Store) signalLocked() {
	close(s.progress)
	s.progress = make(chan struct{})
}

func (s *Store) execLocked(c Command) Result {
	prev, existed := s.data[c.Key]
	r := Result{Previous: prev, Existed: existed}
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
		r.OK = true
	case OpDelete:
		delete(s.data, c.Key)
		r.OK = existed
	case OpCAS:
		match := (c.Expected == nil && !existed) || (c.Expected != nil && existed && *c.Expected == prev)
		if match {
			s.data[c.Key] = c.Value
		}
		r.OK = match
	}
	return r
}

func (s *Store) failWaiters() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for idx, w := range s.waiters {
		close(w.ch)
		delete(s.waiters, idx)
	}
}

// ---------------------------------------------------------------------------
// Client API

func (s *Store) Put(ctx context.Context, key, value string) (Result, error) {
	return s.Submit(ctx, Command{Op: OpPut, Key: key, Value: value})
}

func (s *Store) Delete(ctx context.Context, key string) (Result, error) {
	return s.Submit(ctx, Command{Op: OpDelete, Key: key})
}

// CAS sets key to value only if its current value equals expected
// (expected == nil means the key must not exist).
func (s *Store) CAS(ctx context.Context, key string, expected *string, value string) (Result, error) {
	return s.Submit(ctx, Command{Op: OpCAS, Key: key, Expected: expected, Value: value})
}

// Submit replicates a write and waits until it is applied. Set ClientID and
// Seq on cmd to make retries safe (see the package comment).
func (s *Store) Submit(ctx context.Context, cmd Command) (Result, error) {
	switch cmd.Op {
	case OpPut, OpDelete, OpCAS:
	default:
		return Result{}, errors.New("kv: unknown op " + string(cmd.Op))
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return Result{}, err
	}
	// Register the waiter under s.mu so the entry cannot be applied before
	// we start listening for it.
	s.mu.Lock()
	idx, term, err := s.raft.Propose(data)
	if err != nil {
		s.mu.Unlock()
		return Result{}, s.wrap(err)
	}
	ch := make(chan applied, 1)
	if old, ok := s.waiters[idx]; ok {
		// A stale proposal from an earlier term at the same index can never
		// commit now; tell its caller.
		old.ch <- applied{term: 0}
	}
	s.waiters[idx] = waiter{term: term, ch: ch}
	s.mu.Unlock()

	select {
	case a, ok := <-ch:
		if !ok {
			return Result{}, raft.ErrStopped
		}
		if a.unknown {
			return Result{}, ErrUnknownOutcome
		}
		if a.term != term {
			// A different entry was committed at our index: our write was
			// overwritten by a new leader and did not happen.
			return Result{}, ErrLostLeadership
		}
		return a.result, nil
	case <-ctx.Done():
		s.mu.Lock()
		if w, ok := s.waiters[idx]; ok && w.ch == ch {
			delete(s.waiters, idx)
		}
		s.mu.Unlock()
		// Outcome unknown: the write may still commit later.
		return Result{}, ctx.Err()
	}
}

// Get performs a linearizable read.
func (s *Store) Get(ctx context.Context, key string) (string, uint64, error) {
	idx, err := s.readBarrier(ctx)
	if err != nil {
		return "", 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	if !ok {
		return "", idx, ErrNotFound
	}
	return v, idx, nil
}

// Snapshot returns a linearizable copy of the whole map (small datasets only).
func (s *Store) Snapshot(ctx context.Context) (map[string]string, error) {
	if _, err := s.readBarrier(ctx); err != nil {
		return nil, err
	}
	return s.LocalSnapshot(), nil
}

// LocalSnapshot returns this replica's current state without any consistency
// guarantee (it may be stale on followers). Useful for debugging/visualizing.
func (s *Store) LocalSnapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}

// Keys returns sorted local keys.
func (s *Store) Keys() []string {
	snap := s.LocalSnapshot()
	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (s *Store) AppliedIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

func (s *Store) readBarrier(ctx context.Context) (uint64, error) {
	var idx uint64
	for {
		var err error
		idx, err = s.raft.ReadIndex(ctx)
		if err == nil {
			break
		}
		if errors.Is(err, raft.ErrNotReady) {
			// New leader hasn't committed its no-op yet; give it a moment.
			select {
			case <-time.After(10 * time.Millisecond):
				continue
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return 0, s.wrap(err)
	}
	for {
		s.mu.Lock()
		if s.applied >= idx {
			s.mu.Unlock()
			return idx, nil
		}
		ch := s.progress
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (s *Store) wrap(err error) error {
	if errors.Is(err, raft.ErrNotLeader) {
		_, _, leader := s.raft.State()
		return &NotLeaderError{LeaderID: leader}
	}
	return err
}
