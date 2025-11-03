package raft

import (
	"Dhruv_RAFT/rpc"
	"log"
)

// NewRaftServer creates and initializes a new RAFT server instance
// id: the unique ID of this server
// peers: list of all peer IDs in the cluster (including this server)
// peerAddresses: map of peer ID to network address (e.g., 0 -> "localhost:8001")
// port: the port this server should listen on
func NewRaftServer(id int, peers []int, peerAddresses map[int]string, port string) (*RaftServer, error) {
	rs := &RaftServer{
		id:            id,
		peers:         peers,
		peerAddresses: peerAddresses,
		role:          Follower, // All servers start as followers
		persistent: PersistentState{
			CurrentTerm: 0,
			VotedFor:    nil,
			Log:         []LogEntry{}, // Empty log initially
		},
		volatile: VolatileState{
			CommitIndex: 0,
			LastApplied: 0,
		},
		leaderState:        nil, // Only initialized when becoming leader
		resetElectionTimer: make(chan struct{}, 1),
	}

	// Start the RPC server
	_, err := rpc.StartRPCServer(port, rs)
	if err != nil {
		return nil, err
	}

	// Start the election timer in a goroutine
	go rs.runElectionTimer()

	log.Printf("RaftServer %d started on port %s", id, port)
	return rs, nil
}

// GetState returns the current role and term of the server
// This is useful for monitoring and testing
func (rs *RaftServer) GetState() (ServerRole, int) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.role, rs.persistent.CurrentTerm
}
