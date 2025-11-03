package raft

import "sync"

// LogEntry represents a single entry in the Raft log
type LogEntry struct {
	Term    int // The term when the entry was created
	Command interface{} // The command for the entry from the application
}

// PersistentState contains state that must survive server crashes
type PersistentState struct {
	CurrentTerm int  // The current term of the server
	VotedFor    *int // The candidate ID that received the server's vote in the current term or Nil if the server has not voted yet
	Log         []LogEntry // The replicated log of the server
}

// VolatileState contains volatile state on all servers
type VolatileState struct {
	CommitIndex int // The index of the highest log entry known to be committed by the leader
	LastApplied int // The index of the highest log entry applied to state machine
}

// LeaderVolatileState contains volatile state on leaders only
type LeaderVolatileState struct {
	NextIndex  []int // The next index to send other servers
	MatchIndex []int // The index of the highest log entry known to be replicated on other servers
}

type RequestVoteArgs struct {
	Term int // The new term for the candidate who sent the request vote
	CandidateId int // The ID of the candidate who sent the request vote
	LastLogIndex int // The index of the last log entry in the candidate's log
	LastLogTerm int // The term of the last log entry in the candidate's log
}

type RequestVoteReply struct {
	Term int // The term of the server who replied to the request vote ( Used to update the candidate's term if this field is greater )
	VoteGranted bool // True if the server voted for the candidate who sent the request vote
}

// ServerRole represents the current role of the server
type ServerRole int

const (
	Follower ServerRole = iota
	Candidate
	Leader
)

// RaftServer represents a single Raft server instance
type RaftServer struct {
	mu sync.Mutex

	id    int //The index of the server in the peers array
	peers []int //The IDs of all the servers in the cluster
	peerAddresses map[int]string // Maps peer ID to network address (e.g., 0 -> "localhost:8001")

	role ServerRole //The current role of the server ( by default, a server starts as a follower)

	persistent  PersistentState
	volatile    VolatileState
	leaderState *LeaderVolatileState

	resetElectionTimer chan struct{} // Channel to reset the election timer
}

