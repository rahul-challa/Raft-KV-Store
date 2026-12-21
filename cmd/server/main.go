package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	"github.com/rahul-challa/Raft-KV-Store/internal/transport"
	raftpb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
)

func main() {
	var (
		id       = flag.Int("id", 0, "Node ID (0-based index in the peers list)")
		raftAddr = flag.String("raft-addr", "", "Address for this node's Raft gRPC server")
		kvAddr   = flag.String("kv-addr", "", "Address for this node's KV gRPC server")
		dataDir  = flag.String("data-dir", "./data", "Directory for persistent state")
	)
	flag.Var(&peerFlag, "peer", "Peer raft addresses (repeat for each peer, in order of node ID)")
	flag.Parse()

	if *raftAddr == "" || *kvAddr == "" {
		log.Fatal("--raft-addr and --kv-addr are required")
	}
	if len(peerFlag) == 0 {
		log.Fatal("at least one --peer address is required")
	}

	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("mkdir %s: %v", *dataDir, err)
	}

	// Dial all peers.
	pool := transport.NewPool()
	defer pool.Close()

	peers := make([]raftpb.RaftServiceClient, len(peerFlag))
	for i, addr := range peerFlag {
		client, err := pool.Dial(addr)
		if err != nil {
			log.Fatalf("dial peer %d (%s): %v", i, addr, err)
		}
		peers[i] = client
	}

	persister := raft.NewFilePersister(fmt.Sprintf("%s/node%d", *dataDir, *id))
	applyCh := make(chan raft.ApplyMsg, 128)

	rf := raft.NewRaft(peers, *id, persister, applyCh)
	kv := kvserver.NewKVServer(rf, persister, applyCh)

	// Start Raft gRPC server.
	raftSrv := raft.NewServer(rf)
	go func() {
		log.Printf("Raft server listening on %s", *raftAddr)
		if err := raftSrv.ListenAndServe(*raftAddr); err != nil {
			log.Fatalf("raft server: %v", err)
		}
	}()

	// Start KV gRPC server.
	go func() {
		log.Printf("KV server listening on %s", *kvAddr)
		if err := kv.ListenAndServe(*kvAddr); err != nil {
			log.Fatalf("kv server: %v", err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Println("shutting down")
	rf.Kill()
}

// peerFlag is a string-slice flag for --peer repetitions.
type stringSlice []string

var peerFlag stringSlice

func (s *stringSlice) String() string     { return fmt.Sprintf("%v", *s) }
func (s *stringSlice) Set(v string) error { *s = append(*s, v); return nil }
