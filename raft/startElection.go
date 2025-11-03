package raft

import (
	"Dhruv_RAFT/rpc"
	"sync"
)

// This function is called when the election timer expires and is initiated by a follower or candidate
func (rs *RaftServer) startElection() {
	// Step 1: Transition to candidate and increment term
	rs.persistent.CurrentTerm++
	rs.role = Candidate
	rs.persistent.VotedFor = &rs.id // Vote for self

	currentTerm := rs.persistent.CurrentTerm
	candidateId := rs.id

	// Log election start
	println("Server", candidateId, "starting election for term", currentTerm)

	// Get last log information for RequestVote RPCs
	lastLogIndex := len(rs.persistent.Log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = rs.persistent.Log[lastLogIndex].Term
	}

	// Step 2: Initialize vote counting
	votesReceived := 1 // Vote for self
	var voteMu sync.Mutex

	// Calculate majority needed
	majority := len(rs.peers)/2 + 1

	// Step 3: Send RequestVote RPCs to all other servers in parallel
	for _, peerId := range rs.peers {
		if peerId == rs.id {
			continue // Skip self
		}

		//A seperate go routine is used to send the RequestVote RPC to each peer in parallel
		go func(peer int) {
			// Prepare RequestVote arguments
			args := RequestVoteArgs{
				Term:         currentTerm,
				CandidateId:  candidateId,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			reply := RequestVoteReply{}

			// TODO: Send RPC to peer (need RPC mechanism)
			// For now, we'll set up the structure
			ok := rs.sendRequestVote(peer, &args, &reply)

			if !ok {
				// RPC failed, ignore this peer
				return
			}

			rs.mu.Lock()
			defer rs.mu.Unlock()

			// Check if we're still a candidate and in the same term
			if rs.role != Candidate || rs.persistent.CurrentTerm != currentTerm {
				return
			}

			// If reply term is greater, step down to follower
			if reply.Term > rs.persistent.CurrentTerm {
				rs.persistent.CurrentTerm = reply.Term
				rs.role = Follower
				rs.persistent.VotedFor = nil
				return
			}

			// Count the vote if granted
			if reply.VoteGranted {
				voteMu.Lock()
				votesReceived++
				votes := votesReceived
				voteMu.Unlock()

				// Check if we have majority
				if votes >= majority {
					// Won the election, become leader
					rs.becomeLeader()
				}
			}
		}(peerId)
	}
}

// becomeLeader transitions the server to leader state
func (rs *RaftServer) becomeLeader() {
	// Only become leader if still a candidate
	if rs.role != Candidate {
		return
	}

	rs.role = Leader
	println("Server", rs.id, "became LEADER in term", rs.persistent.CurrentTerm)

	// Initialize leader state
	rs.leaderState = &LeaderVolatileState{
		NextIndex:  make([]int, len(rs.peers)),
		MatchIndex: make([]int, len(rs.peers)),
	}

	// Initialize NextIndex to last log index + 1 for all servers
	lastLogIndex := len(rs.persistent.Log)
	for i := range rs.peers {
		rs.leaderState.NextIndex[i] = lastLogIndex
		rs.leaderState.MatchIndex[i] = 0
	}

	// TODO: Start sending heartbeats to all followers
}

// sendRequestVote sends a RequestVote RPC to a peer
// It looks up the peer's address and makes the RPC call
func (rs *RaftServer) sendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	// Get the peer's address from the address map
	address, ok := rs.peerAddresses[peer]
	if !ok {
		// Peer address not found
		return false
	}

	// Call the RPC client function to send the request
	return rpc.CallRequestVote(address, args, reply)
}
