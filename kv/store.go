// Package kv is a linearizable key-value state machine on top of Raft.
//
// Writes (put, delete, compare-and-swap) go through the replicated log.
// Reads use Raft's ReadIndex: the leader confirms it still holds a quorum,
// then serves the read locally once its state machine has caught up, so reads
// never return stale data even though they are not written to the log.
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
}

// Result of applying a command.
type Result struct {
	OK       bool   `json:"ok"`                 // CAS succeeded / delete found the key
	Previous string `json:"previous,omitempty"` // value before the write
	Existed  bool   `json:"existed"`
	Index    uint64 `json:"index"` // log index the write committed at
}

var (
	ErrLostLeadership = errors.New("kv: leadership lost before the write committed; retry")
	ErrNotFound       = errors.New("kv: key not found")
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
	term   uint64
	result Result
}

// Store applies committed commands to an in-memory map.
type Store struct {
	raft *raft.Raft

	mu       sync.Mutex
	data     map[string]string
	applied  uint64
	waiters  map[uint64]waiter
	progress chan struct{} // closed and replaced whenever applied advances
}

// New creates the store. Call Run with the node's apply channel.
func New() *Store {
	return &Store{
		data:     map[string]string{},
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
		return // already applied (cannot happen without snapshots, but be safe)
	}
	var res Result
	if msg.Command != nil {
		var cmd Command
		if err := json.Unmarshal(msg.Command, &cmd); err == nil {
			res = s.execLocked(cmd)
		}
	}
	res.Index = msg.Index
	s.applied = msg.Index
	if w, ok := s.waiters[msg.Index]; ok {
		w.ch <- applied{term: msg.Term, result: res}
		delete(s.waiters, msg.Index)
	}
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
	return s.submit(ctx, Command{Op: OpPut, Key: key, Value: value})
}

func (s *Store) Delete(ctx context.Context, key string) (Result, error) {
	return s.submit(ctx, Command{Op: OpDelete, Key: key})
}

// CAS sets key to value only if its current value equals expected
// (expected == nil means the key must not exist).
func (s *Store) CAS(ctx context.Context, key string, expected *string, value string) (Result, error) {
	return s.submit(ctx, Command{Op: OpCAS, Key: key, Expected: expected, Value: value})
}

func (s *Store) submit(ctx context.Context, cmd Command) (Result, error) {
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
