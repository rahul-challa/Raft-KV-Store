package tests

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	kvpb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
	raftpb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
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

	// Bind every port up front so nothing else can take one before the node starts.
	raftLis := make([]net.Listener, n)
	kvLis := make([]net.Listener, n)
	raftAddrs := make([]string, n)
	kvAddrs := make([]string, n)
	for i := 0; i < n; i++ {
		raftLis[i], kvLis[i] = listen(t, "127.0.0.1:0"), listen(t, "127.0.0.1:0")
		raftAddrs[i], kvAddrs[i] = raftLis[i].Addr().String(), kvLis[i].Addr().String()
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
		c.nodes[i] = c.startNode(i, raftLis[i], kvLis[i], raft.NewPersister())
	}

	// Wait for a leader to be elected.
	c.waitForLeader(3 * time.Second)
	return c
}

func (c *Cluster) startNode(id int, raftLis, kvLis net.Listener, persister *raft.Persister) *node {
	applyCh := make(chan raft.ApplyMsg, 256)

	rf := raft.NewRaft(c.peerClients[id], id, persister, applyCh)
	kv := kvserver.NewKVServer(rf, persister, applyCh)

	raftSrv := raft.NewServer(rf)
	raftGrpc := grpc.NewServer()
	raftpb.RegisterRaftServiceServer(raftGrpc, raftSrv)

	kvGrpc := grpc.NewServer()
	kvpb.RegisterKVServiceServer(kvGrpc, kv)

	go raftGrpc.Serve(raftLis)
	go kvGrpc.Serve(kvLis)

	return &node{
		rf:        rf,
		kv:        kv,
		raftSrv:   raftSrv,
		raftGrpc:  raftGrpc,
		kvGrpc:    kvGrpc,
		raftAddr:  raftLis.Addr().String(),
		kvAddr:    kvLis.Addr().String(),
		persister: persister,
	}
}

// listen retries because a restarted node reclaims the port it just released.
func listen(t *testing.T, addr string) net.Listener {
	t.Helper()
	var err error
	for i := 0; i < 50; i++ {
		var lis net.Listener
		if lis, err = net.Listen("tcp", addr); err == nil {
			return lis
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("listen %s: %v", addr, err)
	return nil
}

// restart brings a killed node back with only what it had persisted.
func (c *Cluster) restart(i int, killed *node) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes[i] = c.startNode(i, listen(c.t, killed.raftAddr), listen(c.t, killed.kvAddr), killed.persister.Clone())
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
