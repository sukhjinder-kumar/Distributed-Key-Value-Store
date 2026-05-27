package server

import (
	"context"
	"fmt"
	"log"
	"net"

	"distributed-kv-store/pb"
	"distributed-kv-store/raft"
	"google.golang.org/grpc"
)

// Server implements both the RaftService and KVService gRPC interfaces.
type Server struct {
	pb.UnimplementedRaftServiceServer
	pb.UnimplementedKVServiceServer
	node *raft.RaftNode
}

// NewServer creates a new gRPC server wrapping the RaftNode.
func NewServer(node *raft.RaftNode) *Server {
	return &Server{
		node: node,
	}
}

// Start runs the gRPC server on the specified port.
func (s *Server) Start(port int) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return fmt.Errorf("failed to listen on port %d: %w", port, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRaftServiceServer(grpcServer, s)
	pb.RegisterKVServiceServer(grpcServer, s)

	log.Printf("[Server %s] gRPC Server listening on port %d", s.node.GetID(), port)
	return grpcServer.Serve(lis)
}

// ==========================================
// RaftService Consensus RPCs
// ==========================================

func (s *Server) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	return s.node.RequestVote(ctx, req)
}

func (s *Server) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	return s.node.AppendEntries(ctx, req)
}

// ==========================================
// KVService Client RPCs
// ==========================================

func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	_, isLeader := s.node.GetState()
	if !isLeader {
		return &pb.GetResponse{
			Value:      "",
			Success:    false,
			LeaderHint: s.node.GetLeaderAddress(),
		}, nil
	}

	// Leader read (local state machine).
	val, exists := s.node.GetKVStore().Get(req.Key)
	return &pb.GetResponse{
		Value:      val,
		Success:    exists,
		LeaderHint: "",
	}, nil
}

func (s *Server) Set(ctx context.Context, req *pb.SetRequest) (*pb.SetResponse, error) {
	_, isLeader := s.node.GetState()
	if !isLeader {
		return &pb.SetResponse{
			Success:    false,
			LeaderHint: s.node.GetLeaderAddress(),
		}, nil
	}

	// Propose set operation to Raft log
	cmd := fmt.Sprintf("SET:%s:%s", req.Key, req.Value)
	success := s.node.Propose(cmd)

	return &pb.SetResponse{
		Success:    success,
		LeaderHint: "",
	}, nil
}

func (s *Server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	_, isLeader := s.node.GetState()
	if !isLeader {
		return &pb.DeleteResponse{
			Success:    false,
			LeaderHint: s.node.GetLeaderAddress(),
		}, nil
	}

	// Propose delete operation to Raft log
	cmd := fmt.Sprintf("DEL:%s", req.Key)
	success := s.node.Propose(cmd)

	return &pb.DeleteResponse{
		Success:    success,
		LeaderHint: "",
	}, nil
}
