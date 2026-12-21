// Package sim runs a complete cluster in one process over an in-memory network
// that can drop links. It uses the same Raft and KV code as the gRPC server; only
// the transport differs.
package sim

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	kvpb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
	raftpb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
	"google.golang.org/grpc"
)

var errUnreachable = errors.New("sim: node unreachable")

// Cluster is a simulated Raft KV cluster.
type Cluster struct {
	mu        sync.Mutex
	nodes     []*node
	maxDelay  time.Duration
	threshold int
}

type node struct {
	rf        *raft.Raft
	kv        *kvserver.KVServer
	persister *raft.Persister
	up        bool
	isolated  bool
}

// NewCluster starts n nodes. Each message is delayed by up to maxDelay, and logs
// are compacted once they reach snapshotThreshold bytes.
func NewCluster(n int, maxDelay time.Duration, snapshotThreshold int) *Cluster {
	c := &Cluster{maxDelay: maxDelay, threshold: snapshotThreshold}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := 0; i < n; i++ {
		c.nodes = append(c.nodes, &node{persister: raft.NewPersister()})
	}
	for i := range c.nodes {
		c.start(i)
	}
	return c
}

func (c *Cluster) start(i int) {
	peers := make([]raftpb.RaftServiceClient, len(c.nodes))
	for j := range peers {
		peers[j] = link{c, i, j}
	}
	nd := c.nodes[i]
	ch := make(chan raft.ApplyMsg, 256)
	nd.rf = raft.NewRaft(peers, i, nd.persister, ch)
	nd.kv = kvserver.NewKVServer(nd.rf, nd.persister, ch)
	nd.kv.SetSnapshotThreshold(c.threshold)
	nd.up = true
}

// Kill crashes node i. Only its persisted state survives.
func (c *Cluster) Kill(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if nd := c.nodes[i]; nd.up {
		nd.up = false
		nd.rf.Kill()
		nd.persister = nd.persister.Clone()
	}
}

// Restart brings node i back from its persisted state.
func (c *Cluster) Restart(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.nodes[i].up {
		c.start(i)
	}
}

// Isolate cuts node i off from its peers, or reconnects it. Clients still reach it.
func (c *Cluster) Isolate(i int, isolated bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes[i].isolated = isolated
}

// Stop kills every node.
func (c *Cluster) Stop() {
	for i := range c.nodes {
		c.Kill(i)
	}
}

// Client returns a new client. Use one per goroutine.
func (c *Cluster) Client() *kvserver.Client {
	servers := make([]kvpb.KVServiceClient, len(c.nodes))
	for i := range servers {
		servers[i] = kvLink{c, i}
	}
	return kvserver.NewClient(servers)
}

// NodeStatus describes one node.
type NodeStatus struct {
	raft.Status
	Up       bool
	Isolated bool
	Store    map[string]string
}

// Status returns the state of every node, with up to tail recent log entries each.
func (c *Cluster) Status(tail int) []NodeStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]NodeStatus, len(c.nodes))
	for i, nd := range c.nodes {
		out[i] = NodeStatus{Status: nd.rf.Status(tail), Up: nd.up, Isolated: nd.isolated, Store: nd.kv.Snapshot()}
	}
	return out
}

// Leader returns the running leader with the highest term, or -1.
func (c *Cluster) Leader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	leader, best := -1, int64(-1)
	for i, nd := range c.nodes {
		if term, ok := nd.rf.GetState(); ok && nd.up && term > best {
			leader, best = i, term
		}
	}
	return leader
}

func (c *Cluster) delay() {
	if c.maxDelay > 0 {
		time.Sleep(time.Duration(rand.Int63n(int64(c.maxDelay))))
	}
}

// link carries Raft RPCs from one node to another.
type link struct {
	c        *Cluster
	from, to int
}

// target returns the receiving node if the link is currently usable.
func (l link) target() (*raft.Raft, error) {
	l.c.mu.Lock()
	defer l.c.mu.Unlock()
	a, b := l.c.nodes[l.from], l.c.nodes[l.to]
	if !a.up || !b.up || a.isolated || b.isolated {
		return nil, errUnreachable
	}
	return b.rf, nil
}

func send[A, R any](ctx context.Context, l link, args A, handler func(*raft.Raft, context.Context, A) (R, error)) (R, error) {
	var none R
	l.c.delay()
	rf, err := l.target()
	if err != nil {
		return none, err
	}
	reply, err := handler(rf, ctx, args)
	if err != nil {
		return none, err
	}
	l.c.delay()
	if _, err := l.target(); err != nil {
		return none, err // the reply was lost
	}
	return reply, ctx.Err()
}

func (l link) RequestVote(ctx context.Context, a *raftpb.RequestVoteArgs, _ ...grpc.CallOption) (*raftpb.RequestVoteReply, error) {
	return send(ctx, l, a, (*raft.Raft).RequestVote)
}

func (l link) AppendEntries(ctx context.Context, a *raftpb.AppendEntriesArgs, _ ...grpc.CallOption) (*raftpb.AppendEntriesReply, error) {
	return send(ctx, l, a, (*raft.Raft).AppendEntries)
}

func (l link) InstallSnapshot(ctx context.Context, a *raftpb.InstallSnapshotArgs, _ ...grpc.CallOption) (*raftpb.InstallSnapshotReply, error) {
	return send(ctx, l, a, (*raft.Raft).InstallSnapshot)
}

// kvLink carries client requests to one node.
type kvLink struct {
	c  *Cluster
	to int
}

func ask[A, R any](ctx context.Context, l kvLink, args A, handler func(*kvserver.KVServer, context.Context, A) (R, error)) (R, error) {
	var none R
	l.c.mu.Lock()
	nd := l.c.nodes[l.to]
	up, kv := nd.up, nd.kv
	l.c.mu.Unlock()
	if !up {
		return none, errUnreachable
	}
	return handler(kv, ctx, args)
}

func (l kvLink) Get(ctx context.Context, r *kvpb.GetRequest, _ ...grpc.CallOption) (*kvpb.GetResponse, error) {
	return ask(ctx, l, r, (*kvserver.KVServer).Get)
}

func (l kvLink) Put(ctx context.Context, r *kvpb.PutRequest, _ ...grpc.CallOption) (*kvpb.PutResponse, error) {
	return ask(ctx, l, r, (*kvserver.KVServer).Put)
}

func (l kvLink) Delete(ctx context.Context, r *kvpb.DeleteRequest, _ ...grpc.CallOption) (*kvpb.DeleteResponse, error) {
	return ask(ctx, l, r, (*kvserver.KVServer).Delete)
}
