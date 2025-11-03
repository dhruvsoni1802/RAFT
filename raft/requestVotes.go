package raft

// RequestVote is the RPC handler that processes vote requests from candidates
// This method is called remotely by other RAFT peers via RPC
func (rs *RaftServer) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()

	// Initialize reply with current term
	reply.Term = rs.persistent.CurrentTerm
	reply.VoteGranted = false

	// Rule 1: Reply false if candidate's term is less than our current term
	if args.Term < rs.persistent.CurrentTerm {
		return nil
	}

	// Rule 2: If candidate's term is greater, update our term and step down to follower
	if args.Term > rs.persistent.CurrentTerm {
		rs.persistent.CurrentTerm = args.Term
		rs.role = Follower
		rs.persistent.VotedFor = nil
		reply.Term = rs.persistent.CurrentTerm
	}

	// Rule 3: Check if we can grant vote
	// We grant vote if:
	// 1. We haven't voted yet (votedFor is nil) OR we already voted for this candidate
	// 2. AND the candidate's log is at least as up-to-date as ours

	canGrantVote := false

	// Check if we can vote for this candidate
	if rs.persistent.VotedFor == nil || *rs.persistent.VotedFor == args.CandidateId {
		// Check if candidate's log is at least as up-to-date as ours
		if rs.isLogUpToDate(args.LastLogTerm, args.LastLogIndex) {
			canGrantVote = true
		}
	}

	if canGrantVote {
		reply.VoteGranted = true
		rs.persistent.VotedFor = &args.CandidateId
		println("Server", rs.id, "granted vote to Server", args.CandidateId, "for term", args.Term)

		// Reset election timer since we granted a vote
		select {
		case rs.resetElectionTimer <- struct{}{}:
		default:
		}
	}

	return nil
}

// isLogUpToDate checks if the candidate's log is at least as up-to-date as ours
// According to RAFT: if logs have different terms, the one with later term is more up-to-date
// If logs end with same term, the longer log is more up-to-date
func (rs *RaftServer) isLogUpToDate(candidateLastLogTerm, candidateLastLogIndex int) bool {
	myLastLogIndex := len(rs.persistent.Log) - 1
	myLastLogTerm := 0

	if myLastLogIndex >= 0 {
		myLastLogTerm = rs.persistent.Log[myLastLogIndex].Term
	}

	// If candidate's last log term is greater, their log is more up-to-date
	if candidateLastLogTerm > myLastLogTerm {
		return true
	}

	// If candidate's last log term is less, their log is not up-to-date
	if candidateLastLogTerm < myLastLogTerm {
		return false
	}

	// Same term: check log length
	// Candidate's log is up-to-date if it's at least as long as ours
	return candidateLastLogIndex >= myLastLogIndex
}
