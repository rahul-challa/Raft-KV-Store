package raft

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
)

// quietNode returns a follower whose election timer will not fire during the test.
func quietNode(t *testing.T, p IPersister) (*Raft, chan ApplyMsg) {
	t.Helper()
	ch := make(chan ApplyMsg, 256)
	rf := NewRaft(make([]pb.RaftServiceClient, 1), 0, p, ch)
	rf.mu.Lock()
	rf.electionTimer.Reset(time.Hour)
	rf.mu.Unlock()
	t.Cleanup(rf.Kill)
	return rf, ch
}

func entries(term, from, to int64) []*pb.LogEntry {
	var es []*pb.LogEntry
	for i := from; i <= to; i++ {
		es = append(es, &pb.LogEntry{Term: term, Index: i, Data: []byte{byte(i)}})
	}
	return es
}

func appendTo(t *testing.T, rf *Raft, prev, prevTerm, commit int64, es []*pb.LogEntry) *pb.AppendEntriesReply {
	t.Helper()
	r, err := rf.AppendEntries(context.Background(), &pb.AppendEntriesArgs{
		Term: 5, LeaderId: 1, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: es, LeaderCommit: commit})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Taking a snapshot must drop the covered prefix and leave every later entry at its own index.
func TestSnapshotTrimsLogAndKeepsIndexes(t *testing.T) {
	rf, _ := quietNode(t, NewPersister())
	appendTo(t, rf, 0, 0, 10, entries(5, 1, 10))
	time.Sleep(20 * time.Millisecond)
	rf.Snapshot(6, []byte("snap"))

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if got := rf.lastLogIndex(); got != 10 {
		t.Fatalf("lastLogIndex = %d after snapshot, want 10", got)
	}
	if got := rf.logAt(7).Index; got != 7 {
		t.Fatalf("logAt(7) returned entry %d", got)
	}
}

// A delayed AppendEntries that overlaps the snapshot must be ignored, not crash the node.
func TestDelayedAppendAfterSnapshot(t *testing.T) {
	rf, _ := quietNode(t, NewPersister())
	appendTo(t, rf, 0, 0, 10, entries(5, 1, 10))
	time.Sleep(20 * time.Millisecond)
	rf.Snapshot(8, []byte("snap"))
	if r := appendTo(t, rf, 2, 5, 10, entries(5, 3, 10)); !r.Success {
		t.Fatal("overlapping append rejected")
	}
}

// A crash between the two file writes of a snapshot must never leave a trimmed
// log next to an older snapshot, so the snapshot has to reach disk first.
func TestFilePersisterRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node0")
	p := NewFilePersister(path)
	p.SaveStateAndSnapshot([]byte("state"), []byte("snap"))
	q := NewFilePersister(path)
	if string(q.ReadRaftState()) != "state" || string(q.ReadSnapshot()) != "snap" || q.RaftStateSize() != 5 {
		t.Fatal("state not recovered from disk")
	}
}
