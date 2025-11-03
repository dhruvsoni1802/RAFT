package rpc

import (
	"log"
	"net"
	"net/rpc"
)

// RaftRPCServer wraps the RPC server for a RAFT node
type RaftRPCServer struct {
	port     string
	listener net.Listener
	server   *rpc.Server
}

// StartRPCServer starts an RPC server on the specified port
// This function listens for incoming RPC calls from other RAFT peers
func StartRPCServer(port string, raftNode interface{}) (*RaftRPCServer, error) {
	// Create a new RPC server
	server := rpc.NewServer()

	// Register the RAFT node as an RPC service. This makes methods of RAFT node callable via RPC
	err := server.Register(raftNode)
	if err != nil {
		return nil, err
	}

	// Start listening on the specified port
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Printf("Failed to listen on port %s: %v", port, err)
		return nil, err
	}

	rpcServer := &RaftRPCServer{
		port:     port,
		listener: listener,
		server:   server,
	}

	// Accept connections in a goroutine
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				log.Printf("RPC server accept error: %v", err)
				return
			}
			// Handle each connection in a separate goroutine
			go server.ServeConn(conn)
		}
	}()

	log.Printf("RPC Server started on port %s", port)
	return rpcServer, nil
}
