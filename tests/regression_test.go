package tests

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	kvpb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
	raftpb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
	"google.golang.org/grpc"
)

// votePeer grants every vote but never acknowledges log entries, so the leader
// it elects can accept writes and never commit them.
type votePeer struct{ raftpb.RaftServiceClient }

func (votePeer) RequestVote(_ context.Context, a *raftpb.RequestVoteArgs, _ ...grpc.CallOption) (*raftpb.RequestVoteReply, error) {
	return &raftpb.RequestVoteReply{Term: a.Term, VoteGranted: true}, nil
}

func (votePeer) AppendEntries(context.Context, *raftpb.AppendEntriesArgs, ...grpc.CallOption) (*raftpb.AppendEntriesReply, error) {
	return nil, context.DeadlineExceeded
}

// A write that a new leader overwrote must not be acknowledged as successful.
func TestOverwrittenWriteIsNotAcknowledged(t *testing.T) {
	p := raft.NewPersister()
	ch := make(chan raft.ApplyMsg, 16)
	rf := raft.NewRaft([]raftpb.RaftServiceClient{votePeer{}, votePeer{}, votePeer{}}, 0, p, ch)
	defer rf.Kill()
	kv := kvserver.NewKVServer(rf, p, ch)

	var term int64
	for ok := false; !ok; time.Sleep(time.Millisecond) {
		term, ok = rf.GetState()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan *kvpb.PutResponse, 1)
	go func() {
		r, _ := kv.Put(ctx, &kvpb.PutRequest{Key: "mine", Value: "v", ClientId: 77, RequestId: "77-1"})
		done <- r
	}()
	time.Sleep(50 * time.Millisecond)

	// A leader from a later term replaces index 1 and commits its own entry there.
	rf.AppendEntries(ctx, &raftpb.AppendEntriesArgs{Term: term + 5, LeaderId: 1, LeaderCommit: 1,
		Entries: []*raftpb.LogEntry{{Term: term + 5, Index: 1}}})
	if r := <-done; r.Error == "" {
		t.Fatal("client was told an overwritten write succeeded")
	}
}

func TestSingleNodeCluster(t *testing.T) {
	c := startCluster(t, 1)
	defer c.shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r, err := c.kvClients[0].Put(ctx, &kvpb.PutRequest{Key: "a", Value: "b", ClientId: 1, RequestId: "1-1"})
	if err != nil || r.Error != "" {
		t.Fatalf("single-node put: %v %v", r, err)
	}
}

// Each CLI invocation is a new process. Its requests must not be mistaken for
// retries of an earlier invocation's requests.
func TestSeparateCLIProcessesAreNotDeduplicated(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	if runtime.GOOS == "windows" {
		t.Skip("Smart App Control can block freshly built executables")
	}
	bin := filepath.Join(t.TempDir(), "client")
	if out, err := exec.Command("go", "build", "-o", bin, "../cmd/client").CombinedOutput(); err != nil {
		t.Fatalf("build client: %v\n%s", err, out)
	}
	var addrs []string
	for _, nd := range c.nodes {
		addrs = append(addrs, nd.kvAddr)
	}
	run := func(args ...string) string {
		cmd := exec.Command(bin, append([]string{"-servers", strings.Join(addrs, ",")}, args...)...)
		cmd.Stderr = os.Stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("client %v: %v", args, err)
		}
		return strings.TrimSpace(string(out))
	}
	run("put", "k", "first")
	run("put", "k", "second")
	if got := run("get", "k"); got != "second" {
		t.Fatalf("got %q after two writes, want \"second\"", got)
	}
	run("delete", "k")
	if got := run("get", "k"); got != "(not found)" {
		t.Fatalf("got %q after delete", got)
	}
}
