package tests

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/yourname/raft-kv/internal/kvserver"
	"github.com/yourname/raft-kv/internal/raft"
	kvpb "github.com/yourname/raft-kv/proto/kvpb"
	raftpb "github.com/yourname/raft-kv/proto/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// node is one cluster member: a Raft instance + KV server.
type node struct {
	rf        *raft.Raft
	kv        *kvserver.KVServer
	raftSrv   *raft.Server
	raftGrpc  *grpc.Server
	kvGrpc    *grpc.Server
	raftAddr  string
	kvAddr    string
	persister *raft.Persister
}

// Cluster is an in-process Raft+KV cluster for testing.
type Cluster struct {
	t     *testing.T
	mu    sync.Mutex
	nodes []*node
	n     int

	// per-node peer clients; peerClients[i][j] = gRPC client from i to j
	peerClients [][]raftpb.RaftServiceClient
	kvClients   []kvpb.KVServiceClient
}

func startCluster(t *testing.T, n int) *Cluster {
	t.Helper()
	c := &Cluster{t: t, n: n}

	// Pre-allocate addresses.
	raftAddrs := make([]string, n)
	kvAddrs := make([]string, n)
	for i := 0; i < n; i++ {
		raftAddrs[i] = freeAddr(t)
		kvAddrs[i] = freeAddr(t)
	}

	c.nodes = make([]*node, n)
	c.peerClients = make([][]raftpb.RaftServiceClient, n)
	c.kvClients = make([]kvpb.KVServiceClient, n)

	// Dial all peer connections before creating any Raft instances so gRPC
	// reconnects automatically once listeners are up.
	for i := 0; i < n; i++ {
		c.peerClients[i] = make([]raftpb.RaftServiceClient, n)
		for j := 0; j < n; j++ {
			conn, err := grpc.NewClient(raftAddrs[j],
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatalf("dial peer %d->%d: %v", i, j, err)
			}
			c.peerClients[i][j] = raftpb.NewRaftServiceClient(conn)
		}

		kvConn, err := grpc.NewClient(kvAddrs[i],
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("dial kv %d: %v", i, err)
		}
		c.kvClients[i] = kvpb.NewKVServiceClient(kvConn)
	}

	// Start each node.
	for i := 0; i < n; i++ {
		c.nodes[i] = c.startNode(i, raftAddrs[i], kvAddrs[i])
	}

	// Wait for a leader to be elected.
	c.waitForLeader(3 * time.Second)
	return c
}

func (c *Cluster) startNode(id int, raftAddr, kvAddr string) *node {
	persister := raft.NewPersister()
	applyCh := make(chan raft.ApplyMsg, 256)

	rf := raft.NewRaft(c.peerClients[id], id, persister, applyCh)
	kv := kvserver.NewKVServer(rf, persister, applyCh)

	raftSrv := raft.NewServer(rf)
	raftGrpc := grpc.NewServer()
	raftpb.RegisterRaftServiceServer(raftGrpc, raftSrv)

	kvGrpc := grpc.NewServer()
	kvpb.RegisterKVServiceServer(kvGrpc, kv)

	startGRPC(c.t, raftGrpc, raftAddr)
	startGRPC(c.t, kvGrpc, kvAddr)

	return &node{
		rf:        rf,
		kv:        kv,
		raftSrv:   raftSrv,
		raftGrpc:  raftGrpc,
		kvGrpc:    kvGrpc,
		raftAddr:  raftAddr,
		kvAddr:    kvAddr,
		persister: persister,
	}
}

func startGRPC(t *testing.T, s *grpc.Server, addr string) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen %s: %v", addr, err)
	}
	go s.Serve(lis)
}

func (c *Cluster) client() *kvserver.Client {
	return kvserver.NewClient(c.kvClients)
}

// leader returns the node index that believes it is the current leader.
// Returns -1 if no leader found within 3 s.
func (c *Cluster) leader() int {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for i, nd := range c.nodes {
			if nd == nil {
				continue
			}
			_, isLeader := nd.rf.GetState()
			if isLeader {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return -1
}

func (c *Cluster) waitForLeader(timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i, nd := range c.nodes {
			if nd == nil {
				continue
			}
			_, isLeader := nd.rf.GetState()
			if isLeader {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected within timeout")
	return -1
}

// kill stops node i.
func (c *Cluster) kill(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	nd := c.nodes[i]
	if nd == nil {
		return
	}
	nd.rf.Kill()
	nd.raftGrpc.Stop()
	nd.kvGrpc.Stop()
	c.nodes[i] = nil
}

func (c *Cluster) shutdown() {
	for i := range c.nodes {
		if c.nodes[i] != nil {
			c.kill(i)
		}
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeAddr: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

// waitForNewLeader waits until a different leader than `old` is elected.
func (c *Cluster) waitForNewLeader(old int, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i, nd := range c.nodes {
			if nd == nil || i == old {
				continue
			}
			_, isLeader := nd.rf.GetState()
			if isLeader {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no new leader after killing node %d within %v", old, timeout)
	return -1
}

// checkNoLeader asserts that no node believes it is leader.
func (c *Cluster) checkNoLeader() {
	for i, nd := range c.nodes {
		if nd == nil {
			continue
		}
		_, isLeader := nd.rf.GetState()
		if isLeader {
			c.t.Fatalf("node %d is leader but should not be", i)
		}
	}
}

// nLeaders returns the count of nodes that believe they are leader.
func (c *Cluster) nLeaders() int {
	count := 0
	for _, nd := range c.nodes {
		if nd == nil {
			continue
		}
		_, ok := nd.rf.GetState()
		if ok {
			count++
		}
	}
	return count
}

// unused helper kept for compilation.
var _ = fmt.Sprintf
