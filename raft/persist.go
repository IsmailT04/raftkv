package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState is the state Raft must keep on stable storage before
// answering any RPC (Figure 2 of the paper).
type PersistentState struct {
	CurrentTerm uint64     `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

// Persister stores and restores PersistentState.
type Persister interface {
	Save(PersistentState) error
	Load() (PersistentState, bool, error)
}

// MemPersister keeps state in memory. It survives a node "crash" in tests and
// in the demo cluster (it plays the role of the disk).
type MemPersister struct {
	mu    sync.Mutex
	state *PersistentState
}

func NewMemPersister() *MemPersister { return &MemPersister{} }

func (m *MemPersister) Save(s PersistentState) error {
	cp := PersistentState{CurrentTerm: s.CurrentTerm, VotedFor: s.VotedFor, Log: cloneEntries(s.Log)}
	m.mu.Lock()
	m.state = &cp
	m.mu.Unlock()
	return nil
}

func (m *MemPersister) Load() (PersistentState, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == nil {
		return PersistentState{}, false, nil
	}
	return PersistentState{CurrentTerm: m.state.CurrentTerm, VotedFor: m.state.VotedFor, Log: cloneEntries(m.state.Log)}, true, nil
}

// FilePersister writes state as JSON, atomically (write temp + fsync + rename).
// Rewriting the whole log on every change is O(n); fine for a teaching
// implementation, a real system would use an append-only segment file.
type FilePersister struct {
	path string
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FilePersister{path: filepath.Join(dir, "raft-state.json")}, nil
}

func (f *FilePersister) Save(s PersistentState) error {
	tmp := f.path + ".tmp"
	file, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(file).Encode(s); err != nil {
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
	return os.Rename(tmp, f.path)
}

func (f *FilePersister) Load() (PersistentState, bool, error) {
	data, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return PersistentState{}, false, nil
	}
	if err != nil {
		return PersistentState{}, false, err
	}
	var s PersistentState
	if err := json.Unmarshal(data, &s); err != nil {
		return PersistentState{}, false, err
	}
	return s, true, nil
}

func cloneEntries(in []LogEntry) []LogEntry {
	out := make([]LogEntry, len(in))
	copy(out, in)
	return out
}
