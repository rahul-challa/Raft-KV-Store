package benchmarks

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	kvpb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
	raftpb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// benchCluster mirrors tests.Cluster but lives in the benchmarks package.
type benchCluster struct {
	nodes      []*benchNode
	kvClients  []kvpb.KVServiceClient
	peerClient [][]raftpb.RaftServiceClient
	n          int
}

type benchNode struct {
	rf       *raft.Raft
	kv       *kvserver.KVServer
	raftGrpc *grpc.Server
	kvGrpc   *grpc.Server
}

func newBenchCluster(b *testing.B, n int) *benchCluster {
	b.Helper()
	bc := &benchCluster{n: n}
	raftAddrs := make([]string, n)
	kvAddrs := make([]string, n)
	raftLis := make([]net.Listener, n)
	kvLis := make([]net.Listener, n)
	for i := 0; i < n; i++ {
		raftLis[i], kvLis[i] = listen(b), listen(b)
		raftAddrs[i], kvAddrs[i] = raftLis[i].Addr().String(), kvLis[i].Addr().String()
	}

	bc.peerClient = make([][]raftpb.RaftServiceClient, n)
	bc.kvClients = make([]kvpb.KVServiceClient, n)

	for i := 0; i < n; i++ {
		bc.peerClient[i] = make([]raftpb.RaftServiceClient, n)
		for j := 0; j < n; j++ {
			conn, _ := grpc.NewClient(raftAddrs[j], grpc.WithTransportCredentials(insecure.NewCredentials()))
			bc.peerClient[i][j] = raftpb.NewRaftServiceClient(conn)
		}
		kvConn, _ := grpc.NewClient(kvAddrs[i], grpc.WithTransportCredentials(insecure.NewCredentials()))
		bc.kvClients[i] = kvpb.NewKVServiceClient(kvConn)
	}

	bc.nodes = make([]*benchNode, n)
	for i := 0; i < n; i++ {
		p := raft.NewPersister()
		ch := make(chan raft.ApplyMsg, 512)
		rf := raft.NewRaft(bc.peerClient[i], i, p, ch)
		kv := kvserver.NewKVServer(rf, p, ch)

		raftGrpc := grpc.NewServer()
		raftpb.RegisterRaftServiceServer(raftGrpc, raft.NewServer(rf))
		kvGrpc := grpc.NewServer()
		kvpb.RegisterKVServiceServer(kvGrpc, kv)

		go raftGrpc.Serve(raftLis[i])
		go kvGrpc.Serve(kvLis[i])

		bc.nodes[i] = &benchNode{rf: rf, kv: kv, raftGrpc: raftGrpc, kvGrpc: kvGrpc}
	}

	// Wait for leader.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, nd := range bc.nodes {
			if _, ok := nd.rf.GetState(); ok {
				goto ready
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	b.Fatal("no leader elected")
ready:
	return bc
}

func (bc *benchCluster) client() *kvserver.Client {
	return kvserver.NewClient(bc.kvClients)
}

func (bc *benchCluster) leader() int {
	for i, nd := range bc.nodes {
		if _, ok := nd.rf.GetState(); ok {
			return i
		}
	}
	return -1
}

func (bc *benchCluster) shutdown() {
	for _, nd := range bc.nodes {
		nd.rf.Kill()
		nd.raftGrpc.Stop()
		nd.kvGrpc.Stop()
	}
}

// BenchmarkPut1Node measures single-node throughput.
func BenchmarkPut1Node(b *testing.B) {
	bc := newBenchCluster(b, 1)
	defer bc.shutdown()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		cl := bc.client()
		i := 0
		for pb.Next() {
			cl.Put(fmt.Sprintf("k%d", i), "v")
			i++
		}
	})
	b.ReportAllocs()
}

// BenchmarkPut3Node measures 3-node cluster throughput.
func BenchmarkPut3Node(b *testing.B) {
	bc := newBenchCluster(b, 3)
	defer bc.shutdown()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		cl := bc.client()
		i := 0
		for pb.Next() {
			cl.Put(fmt.Sprintf("k%d", i), "v")
			i++
		}
	})
	b.ReportAllocs()
}

// BenchmarkFailover measures leader failover latency.
func BenchmarkFailover(b *testing.B) {
	for i := 0; i < b.N; i++ {
		bc := newBenchCluster(b, 5)
		l := bc.leader()
		start := time.Now()
		bc.nodes[l].rf.Kill()
		bc.nodes[l].raftGrpc.Stop()

		// Wait for new leader.
		deadline := time.Now().Add(2 * time.Second)
		elected := false
		for time.Now().Before(deadline) {
			for j, nd := range bc.nodes {
				if j == l {
					continue
				}
				if _, ok := nd.rf.GetState(); ok {
					elapsed := time.Since(start)
					b.ReportMetric(float64(elapsed.Milliseconds()), "failover_ms")
					elected = true
					break
				}
			}
			if elected {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		bc.shutdown()
		if !elected {
			b.Fatal("no new leader elected")
		}
	}
}

func listen(b *testing.B) net.Listener {
	b.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	return l
}
