package raft

import (
	"context"
	"net"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
	"google.golang.org/grpc"
)

// Server wraps a Raft node and exposes it as a gRPC service.
type Server struct {
	pb.UnimplementedRaftServiceServer
	rf *Raft
}

func NewServer(rf *Raft) *Server {
	return &Server{rf: rf}
}

func (s *Server) RequestVote(ctx context.Context, args *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	return s.rf.RequestVote(ctx, args)
}

func (s *Server) AppendEntries(ctx context.Context, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	return s.rf.AppendEntries(ctx, args)
}

func (s *Server) InstallSnapshot(ctx context.Context, args *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	return s.rf.InstallSnapshot(ctx, args)
}

// ListenAndServe starts a gRPC server on addr and blocks until the server stops.
func (s *Server) ListenAndServe(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	grpcServer := grpc.NewServer()
	pb.RegisterRaftServiceServer(grpcServer, s)
	return grpcServer.Serve(lis)
}
