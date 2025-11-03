package raft

import (
	"math/rand"
	"time"
)

//This function generates a random election timeout between 150ms and 300ms
func (rs *RaftServer) electionTimeout() time.Duration {
	min := 150
	max := 300
	return time.Duration(rand.Intn(max-min)+min) * time.Millisecond
}

//This function keeps running the election timer on a seperate go routine
func (rs *RaftServer) runElectionTimer() {

	// Get initial random timeout
	timeoutDuration := rs.electionTimeout()
	
	// Start the timer
	timer := time.NewTimer(timeoutDuration)
	defer timer.Stop()
	
	for {
		select {
		case <-timer.C:
			// Election timeout elapsed
			rs.mu.Lock()
			
			// Only start election if we're a follower or candidate
			if rs.role == Follower || rs.role == Candidate {
				rs.startElection()
			}
			
			rs.mu.Unlock()
			
			// Reset timer with new random timeout
			timer.Reset(rs.electionTimeout())
			
		case <-rs.resetElectionTimer:
			//This means we either received a heartbeat from the leader
			//Or we have voted for a candidate. Give them some time to win or complete the election
			if !timer.Stop() {
				<-timer.C
			}
			
			// Reset with new random timeout
			timer.Reset(rs.electionTimeout())
		}
	}
}
