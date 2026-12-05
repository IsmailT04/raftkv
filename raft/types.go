// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014).
//
// Implemented: leader election with PreVote and CheckQuorum (§9.6 and §6.2 of
// Ongaro's dissertation), log replication with fast conflict backup,
// commitment rules (§5.4.2), persistence of term/vote/log, a leader no-op on
// election, log compaction with InstallSnapshot (§7), and ReadIndex-based
// linearizable reads (§6.4). Not implemented: membership changes.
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
	// PreCandidate is a follower whose election timer fired and that is
	// asking its peers whether it could win before it raises its term.
	PreCandidate
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	case PreCandidate:
		return "pre-candidate"
	}
	return "unknown"
}

// MarshalText makes roles render as strings in JSON.
func (r Role) MarshalText() ([]byte, error) { return []byte(r.String()), nil }

// LogEntry is a single entry in the replicated log. A nil Command is a
// leader no-op appended at the start of each term. The first entry of a
// node's in-memory log is a sentinel holding the index and term of the last
// entry covered by the snapshot (0/0 when nothing has been compacted).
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
	// PreVote asks "would you vote for me in term Term?" without changing
	// any state on the receiver. A node only starts a real election (and
	// raises its term) after a majority says yes, so a node that was cut
	// off cannot disrupt a healthy cluster when it comes back.
	PreVote bool `json:"preVote,omitempty"`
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

// InstallSnapshotArgs carries the leader's whole snapshot to a follower that
// is so far behind that the entries it needs were already compacted away.
// The snapshot is sent in one piece (no chunking).
type InstallSnapshotArgs struct {
	Term              uint64 `json:"term"`
	LeaderID          string `json:"leaderId"`
	LastIncludedIndex uint64 `json:"lastIncludedIndex"`
	LastIncludedTerm  uint64 `json:"lastIncludedTerm"`
	Data              []byte `json:"data"`
}

type InstallSnapshotReply struct {
	Term uint64 `json:"term"`
}

// Transport delivers RPCs to peers. Implementations: HTTPTransport (real
// network) and LocalNetwork (in-memory, with fault injection).
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// ApplyMsg is delivered on the apply channel once an entry is committed, or
// when the state machine must be replaced by a snapshot (IsSnapshot). For a
// snapshot, Index and Term are those of the last entry it covers.
type ApplyMsg struct {
	Index   uint64
	Term    uint64
	Command []byte // nil for leader no-ops

	IsSnapshot bool
	Snapshot   []byte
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

	// PreVote makes a node check that it could win an election before it
	// raises its term (§9.6 of the dissertation).
	PreVote bool
	// CheckQuorum makes a leader step down when it has not heard from a
	// majority within an election timeout, and makes every node ignore
	// vote requests while it believes a leader is alive (§6.2, §4.2.3).
	CheckQuorum bool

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
	SnapshotIndex    uint64            `json:"snapshotIndex"`
	SnapshotTerm     uint64            `json:"snapshotTerm"`
	SnapshotBytes    int               `json:"snapshotBytes"`
	MatchIndex       map[string]uint64 `json:"matchIndex,omitempty"`
	NextIndex        map[string]uint64 `json:"nextIndex,omitempty"`
	ElectionDeadline int64             `json:"electionDeadlineMs"` // ms until election timeout fires
	LogTail          []LogEntry        `json:"logTail"`
}
