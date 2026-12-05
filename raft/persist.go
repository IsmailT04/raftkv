package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState is the state Raft must keep on stable storage before
// answering any RPC (Figure 2 of the paper). Log[0] is a sentinel holding the
// index and term of the last entry covered by the snapshot.
type PersistentState struct {
	CurrentTerm uint64     `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

// Snapshot is the state machine's state after applying every entry up to and
// including Index.
type Snapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data"`
}

// Persister stores and restores PersistentState and the latest snapshot.
//
// SaveWithSnapshot must make the snapshot durable before the state that
// refers to it. A crash between the two writes then leaves a snapshot that is
// newer than the log's sentinel, which New repairs on startup. The opposite
// order could leave a log that was compacted with no snapshot to replace it.
type Persister interface {
	Save(PersistentState) error
	SaveWithSnapshot(PersistentState, Snapshot) error
	Load() (PersistentState, bool, error)
	LoadSnapshot() (Snapshot, bool, error)
}

// MemPersister keeps state in memory. It survives a node "crash" in tests and
// in the demo cluster (it plays the role of the disk).
type MemPersister struct {
	mu    sync.Mutex
	state *PersistentState
	snap  *Snapshot
}

func NewMemPersister() *MemPersister { return &MemPersister{} }

func (m *MemPersister) Save(s PersistentState) error {
	cp := cloneState(s)
	m.mu.Lock()
	m.state = &cp
	m.mu.Unlock()
	return nil
}

func (m *MemPersister) SaveWithSnapshot(s PersistentState, snap Snapshot) error {
	cp, sn := cloneState(s), cloneSnapshot(snap)
	m.mu.Lock()
	m.state, m.snap = &cp, &sn
	m.mu.Unlock()
	return nil
}

func (m *MemPersister) Load() (PersistentState, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == nil {
		return PersistentState{}, false, nil
	}
	return cloneState(*m.state), true, nil
}

func (m *MemPersister) LoadSnapshot() (Snapshot, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.snap == nil {
		return Snapshot{}, false, nil
	}
	return cloneSnapshot(*m.snap), true, nil
}

// FilePersister writes state and snapshot as JSON files, each atomically
// (write temp + fsync + rename + fsync dir). Rewriting the whole log on every
// change is O(log length); snapshots keep the log short, and a real system
// would use an append-only segment file instead.
type FilePersister struct {
	dir string
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FilePersister{dir: dir}, nil
}

func (f *FilePersister) statePath() string { return filepath.Join(f.dir, "raft-state.json") }
func (f *FilePersister) snapPath() string  { return filepath.Join(f.dir, "snapshot.json") }

func (f *FilePersister) Save(s PersistentState) error { return writeAtomic(f.statePath(), s) }

func (f *FilePersister) SaveWithSnapshot(s PersistentState, snap Snapshot) error {
	if err := writeAtomic(f.snapPath(), snap); err != nil {
		return err
	}
	return writeAtomic(f.statePath(), s)
}

func (f *FilePersister) Load() (PersistentState, bool, error) {
	var s PersistentState
	ok, err := readJSON(f.statePath(), &s)
	return s, ok, err
}

func (f *FilePersister) LoadSnapshot() (Snapshot, bool, error) {
	var s Snapshot
	ok, err := readJSON(f.snapPath(), &s)
	return s, ok, err
}

func writeAtomic(path string, v any) error {
	tmp := path + ".tmp"
	file, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(file).Encode(v); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	// The rename itself is only durable once the directory is synced.
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func readJSON(path string, v any) (bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return false, err
	}
	return true, nil
}

func cloneEntries(in []LogEntry) []LogEntry {
	out := make([]LogEntry, len(in))
	copy(out, in)
	return out
}

func cloneState(s PersistentState) PersistentState {
	return PersistentState{CurrentTerm: s.CurrentTerm, VotedFor: s.VotedFor, Log: cloneEntries(s.Log)}
}

func cloneSnapshot(s Snapshot) Snapshot {
	return Snapshot{Index: s.Index, Term: s.Term, Data: append([]byte(nil), s.Data...)}
}
