// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014).
//
// Implemented: leader election, log replication with fast conflict backup,
// commitment rules (§5.4.2), persistence of term/vote/log, a leader no-op on
// election, and ReadIndex-based linearizable reads (§6.4 of the dissertation).
// Not implemented (yet): log compaction/snapshots and membership changes.
package raft

import (
	"context"
	"errors"
	"time"
)

// Role is the current role of a Raft node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// MarshalText makes roles render as strings in JSON.
func (r Role) MarshalText() ([]byte, error) { return []byte(r.String()), nil }

// LogEntry is a single entry in the replicated log. A nil Command is a
// leader no-op appended at the start of each term.
type LogEntry struct {
	Term    uint64 `json:"term"`
	Index   uint64 `json:"index"`
	Command []byte `json:"command,omitempty"`
}

type RequestVoteArgs struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidateId"`
	LastLogIndex uint64 `json:"lastLogIndex"`
	LastLogTerm  uint64 `json:"lastLogTerm"`
}

type RequestVoteReply struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"voteGranted"`
}

type AppendEntriesArgs struct {
	Term         uint64     `json:"term"`
	LeaderID     string     `json:"leaderId"`
	PrevLogIndex uint64     `json:"prevLogIndex"`
	PrevLogTerm  uint64     `json:"prevLogTerm"`
	Entries      []LogEntry `json:"entries,omitempty"`
	LeaderCommit uint64     `json:"leaderCommit"`
}

// AppendEntriesReply carries conflict hints so the leader can skip a whole
// conflicting term per round trip instead of one index at a time.
type AppendEntriesReply struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictIndex uint64 `json:"conflictIndex,omitempty"`
	ConflictTerm  uint64 `json:"conflictTerm,omitempty"`
}

// Transport delivers RPCs to peers. Implementations: HTTPTransport (real
// network) and LocalNetwork (in-memory, with fault injection).
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}

// ApplyMsg is delivered on the apply channel once an entry is committed.
type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command []byte // nil for leader no-ops
}

// Config configures a Raft node.
type Config struct {
	ID    string
	Peers []string // IDs of the other members (excluding ID)

	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
	MaxEntriesPerRPC   int

	Transport Transport
	Persister Persister
	ApplyCh   chan<- ApplyMsg
	Logf      func(format string, args ...any) // optional
}

// DefaultTimings fills unset timing fields with sensible values for a LAN.
func (c *Config) DefaultTimings() {
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = 300 * time.Millisecond
	}
	if c.ElectionTimeoutMax == 0 {
		c.ElectionTimeoutMax = 2 * c.ElectionTimeoutMin
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = c.HeartbeatInterval * 2
	}
	if c.MaxEntriesPerRPC == 0 {
		c.MaxEntriesPerRPC = 128
	}
}

var (
	ErrNotLeader = errors.New("raft: not the leader")
	ErrNotReady  = errors.New("raft: leader has not committed an entry in its term yet")
	ErrStopped   = errors.New("raft: node stopped")
	ErrNoQuorum  = errors.New("raft: could not confirm leadership with a quorum")
)

// Status is a point-in-time snapshot of a node, used by tooling and the UI.
type Status struct {
	ID               string            `json:"id"`
	Role             Role              `json:"role"`
	Term             uint64            `json:"term"`
	VotedFor         string            `json:"votedFor"`
	LeaderID         string            `json:"leaderId"`
	CommitIndex      uint64            `json:"commitIndex"`
	LastApplied      uint64            `json:"lastApplied"`
	LastLogIndex     uint64            `json:"lastLogIndex"`
	LastLogTerm      uint64            `json:"lastLogTerm"`
	MatchIndex       map[string]uint64 `json:"matchIndex,omitempty"`
	NextIndex        map[string]uint64 `json:"nextIndex,omitempty"`
	ElectionDeadline int64             `json:"electionDeadlineMs"` // ms until election timeout fires
	LogTail          []LogEntry        `json:"logTail"`
}
