package main

import (
	"Dhruv_RAFT/raft"
	"fmt"
	"log"
	"time"
)

func main() {
	// Define cluster configuration
	// We'll create 3 RAFT servers for testing
	numServers := 3
	peers := []int{0, 1, 2}

	// Map peer IDs to network addresses
	peerAddresses := map[int]string{
		0: "localhost:8001",
		1: "localhost:8002",
		2: "localhost:8003",
	}

	// Ports for each server
	ports := []string{"8001", "8002", "8003"}

	// Create and start all RAFT servers
	servers := make([]*raft.RaftServer, numServers)

	fmt.Println("=== Starting RAFT Cluster ===")
	for i := 0; i < numServers; i++ {
		server, err := raft.NewRaftServer(i, peers, peerAddresses, ports[i])
		if err != nil {
			log.Fatalf("Failed to create server %d: %v", i, err)
		}
		servers[i] = server
		fmt.Printf("✓ Server %d started on port %s\n", i, ports[i])
	}

	fmt.Println("\n=== Cluster Running - Observing Elections ===")
	fmt.Println("Election timeout is between 150-300ms")
	fmt.Println("Watching for 10 seconds...\n")

	// Monitor the servers for 10 seconds
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	startTime := time.Now()
	for {
		select {
		case <-ticker.C:
			elapsed := time.Since(startTime).Seconds()
			fmt.Printf("\n[%.0fs] Cluster Status:\n", elapsed)

			// Print status of each server
			for i, server := range servers {
				role, term := server.GetState()
				roleStr := getRoleString(role)
				fmt.Printf("  Server %d: %s (Term %d)\n", i, roleStr, term)
			}

			// Stop after 10 seconds
			if elapsed >= 10 {
				fmt.Println("\n=== Test Complete ===")
				return
			}
		}
	}
}

// Helper function to convert role enum to string
func getRoleString(role raft.ServerRole) string {
	switch role {
	case raft.Follower:
		return "FOLLOWER"
	case raft.Candidate:
		return "CANDIDATE"
	case raft.Leader:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}
