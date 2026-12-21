package kvserver

import (
	"net"

	kvpb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
	"google.golang.org/grpc"
)

// ListenAndServe starts a gRPC server for the KV service on addr.
func (kv *KVServer) ListenAndServe(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s := grpc.NewServer()
	kvpb.RegisterKVServiceServer(s, kv)
	return s.Serve(lis)
}
