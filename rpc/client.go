package rpc

import (
	"log"
	"net/rpc"
	"time"
)

// CallRequestVote sends a RequestVote RPC to a peer RAFT server
// address: the address of the peer (e.g., "localhost:8001")
// args: the RequestVote arguments
// reply: pointer to store the reply
// Returns true if the RPC succeeded, false otherwise
func CallRequestVote(address string, args interface{}, reply interface{}) bool {
	// Dial the peer
	client, err := rpc.Dial("tcp", address)
	if err != nil {
		log.Printf("Failed to connect to %s: %v", address, err)
		return false
	}
	defer client.Close()

	// Make the RPC call with a timeout
	// The method name should match the RAFT server's method
	call := client.Go("RaftServer.RequestVote", args, reply, nil)

	// Wait for the call to complete with timeout
	select {
	case <-call.Done:
		if call.Error != nil {
			log.Printf("RequestVote RPC to %s failed: %v", address, call.Error)
			return false
		}
		return true
	case <-time.After(2 * time.Second):
		log.Printf("RequestVote RPC to %s timed out", address)
		return false
	}
}
