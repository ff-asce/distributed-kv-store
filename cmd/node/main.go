package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/ff-asce/distributed-kv-store/internal/api"
	"github.com/ff-asce/distributed-kv-store/internal/raft"
	"github.com/ff-asce/distributed-kv-store/internal/rpc"
	pb "github.com/ff-asce/distributed-kv-store/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	// Parse flags
	var (
		nodeID    = flag.Int("id", 1, "Node ID")
		httpAddr  = flag.String("http", ":8080", "HTTP API address")
		rpcAddr   = flag.String("rpc", ":9001", "RPC address")
		peersStr  = flag.String("peers", "", "Comma-separated list of peer RPC addresses")
		dataDir   = flag.String("data", "", "Data directory (default: ./data/node-{id})")
	)
	flag.Parse()

	// Set default data directory
	if *dataDir == "" {
		*dataDir = filepath.Join(".", "data", fmt.Sprintf("node-%d", *nodeID))
	}

	// Create data directory
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("Failed to create data directory: %v", err)
	}

	// Parse peers
	var peers []string
	if *peersStr != "" {
		peers = strings.Split(*peersStr, ",")
	}

	// Create Raft configuration
	config := raft.Config{
		NodeID:              *nodeID,
		Peers:               peers,
		ElectionTimeoutMin:  150 * time.Millisecond,
		ElectionTimeoutMax:  300 * time.Millisecond,
		HeartbeatInterval:   50 * time.Millisecond,
		SnapshotThreshold:   1000,
	}

	// Create Raft node
	node, err := raft.NewNode(config, *dataDir)
	if err != nil {
		log.Fatalf("Failed to create Raft node: %v", err)
	}

	// Create RPC server
	rpcServer, err := rpc.NewServer(node, *rpcAddr)
	if err != nil {
		log.Fatalf("Failed to create RPC server: %v", err)
	}

	// Start RPC server in background
	go func() {
		if err := rpcServer.Start(); err != nil {
			log.Fatalf("RPC server failed: %v", err)
		}
	}()

	// Connect to peers
	rpcClients := make(map[int]pb.RaftClient)
	for i, peerAddr := range peers {
		peerID := i + 1
		if peerID >= *nodeID {
			peerID++ // Skip our own ID
		}

		conn, err := grpc.Dial(peerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("Warning: Failed to connect to peer %d at %s: %v", peerID, peerAddr, err)
			continue
		}
		defer conn.Close()

		rpcClients[peerID] = pb.NewRaftClient(conn)
		log.Printf("Connected to peer %d at %s", peerID, peerAddr)
	}

	// Set RPC clients on node
	node.SetRPCClients(rpcClients)

	// Start Raft node
	node.Start()

	// Create HTTP API handler
	handler := api.NewHandler(node)

	// Create HTTP server
	httpServer := &http.Server{
		Addr:    *httpAddr,
		Handler: handler,
	}

	// Start HTTP server in background
	go func() {
		log.Printf("HTTP API listening on %s", *httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	log.Printf("Node %d started successfully", *nodeID)
	log.Printf("  HTTP API: %s", *httpAddr)
	log.Printf("  RPC: %s", *rpcAddr)
	log.Printf("  Data: %s", *dataDir)
	log.Printf("  Peers: %v", peers)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down...")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	rpcServer.Stop()
	node.Shutdown()

	log.Println("Shutdown complete")
}

// Made with Bob
