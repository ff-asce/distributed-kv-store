package rpc

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/ff-asce/distributed-kv-store/internal/raft"
	pb "github.com/ff-asce/distributed-kv-store/proto"
	"google.golang.org/grpc"
)

// Server wraps a gRPC server for Raft RPCs
type Server struct {
	pb.UnimplementedRaftServer
	node       *raft.Node
	grpcServer *grpc.Server
	listener   net.Listener
}

// NewServer creates a new RPC server
func NewServer(node *raft.Node, addr string) (*Server, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}

	grpcServer := grpc.NewServer()
	
	server := &Server{
		node:       node,
		grpcServer: grpcServer,
		listener:   listener,
	}

	pb.RegisterRaftServer(grpcServer, server)

	return server, nil
}

// Start starts the RPC server
func (s *Server) Start() error {
	log.Printf("RPC server listening on %s", s.listener.Addr())
	return s.grpcServer.Serve(s.listener)
}

// Stop stops the RPC server
func (s *Server) Stop() {
	s.grpcServer.GracefulStop()
}

// RequestVote forwards to Raft node
func (s *Server) RequestVote(ctx context.Context, req *pb.VoteRequest) (*pb.VoteResponse, error) {
	return s.node.RequestVote(ctx, req)
}

// AppendEntries forwards to Raft node
func (s *Server) AppendEntries(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	return s.node.AppendEntries(ctx, req)
}

// InstallSnapshot forwards to Raft node
func (s *Server) InstallSnapshot(ctx context.Context, req *pb.SnapshotRequest) (*pb.SnapshotResponse, error) {
	return s.node.InstallSnapshot(ctx, req)
}

// Made with Bob
