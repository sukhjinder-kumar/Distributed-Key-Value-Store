package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"distributed-kv-store/raft"
	"distributed-kv-store/server"
)

func main() {
	idFlag := flag.String("id", "", "Unique ID for this Raft node")
	portFlag := flag.Int("port", 50051, "gRPC port to listen on")
	peersFlag := flag.String("peers", "", "Comma-separated list of peer ID=address mappings (e.g. node-0=addr0,node-1=addr1)")
	storageFlag := flag.String("storage-path", "", "Path to the local persistent storage file")
	flag.Parse()

	if *idFlag == "" {
		log.Fatal("Error: --id flag is required")
	}
	if *storageFlag == "" {
		log.Fatal("Error: --storage-path flag is required")
	}

	// Parse peers mapping
	peers := make(map[string]string)
	if *peersFlag != "" {
		pairStrings := strings.Split(*peersFlag, ",")
		for _, pairStr := range pairStrings {
			parts := strings.SplitN(pairStr, "=", 2)
			if len(parts) == 2 {
				peers[parts[0]] = parts[1]
			}
		}
	}

	// Ensure our own ID is mapped in the peers map for self-address lookups
	if _, selfExists := peers[*idFlag]; !selfExists {
		// Default self address to localhost:port if not specified
		peers[*idFlag] = fmt.Sprintf("localhost:%d", *portFlag)
	}

	log.Printf("[Main] Initializing Node: %s", *idFlag)
	log.Printf("[Main] Port: %d", *portFlag)
	log.Printf("[Main] Peers: %v", peers)
	log.Printf("[Main] Storage file: %s", *storageFlag)

	// 1. Initialize our In-Memory KV state machine
	kvStore := raft.NewInMemoryKVStore()

	// 2. Create the Raft Node
	node, err := raft.NewRaftNode(*idFlag, peers, *storageFlag, kvStore)
	if err != nil {
		log.Fatalf("[Main] Failed to initialize Raft node: %v", err)
	}

	// 3. Start Raft election and replication routines
	node.Start()
	defer node.Stop()

	// 4. Create and start the gRPC Server wrapping the Raft node
	srv := server.NewServer(node)

	// Listen for OS signals to execute a graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Printf("[Main] Received termination signal. Stopping Node %s gracefully...", *idFlag)
		node.Stop()
		os.Exit(0)
	}()

	if err := srv.Start(*portFlag); err != nil {
		log.Fatalf("[Main] Server execution error: %v", err)
	}
}
