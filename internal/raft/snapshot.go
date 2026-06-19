package raft

import (
	"context"
	"time"

	pb "github.com/yourname/raft-kv/proto/raftpb"
)

const snapshotRPCTimeout = 500 * time.Millisecond

// Snapshot is called by the KV server to compact the log.
func (rf *Raft) Snapshot(index int64, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastSnapshotIndex {
		return
	}
	rf.lastSnapshotTerm = rf.logAt(index).Term
	rf.lastSnapshotIndex = index
	rf.trimLogBefore(index)
	rf.persister.SaveStateAndSnapshot(rf.encodeState(), snapshot)
}

func (rf *Raft) sendInstallSnapshot(peer int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	args := &pb.InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderId:          int32(rf.me),
		LastIncludedIndex: rf.lastSnapshotIndex,
		LastIncludedTerm:  rf.lastSnapshotTerm,
		Data:              rf.persister.ReadSnapshot(),
	}
	term := rf.currentTerm
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), snapshotRPCTimeout)
	reply, err := rf.peers[peer].InstallSnapshot(ctx, args)
	cancel()
	if err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
		rf.nextIndex[peer] = args.LastIncludedIndex + 1
	}
}

// InstallSnapshot is the RPC handler for receiving snapshots from the leader.
// IMPORTANT: must release rf.mu before sending on applyCh to avoid deadlock
// with the KV server applier calling rf.Snapshot while we're holding the lock.
func (rf *Raft) InstallSnapshot(ctx context.Context, args *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	rf.mu.Lock()

	reply := &pb.InstallSnapshotReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		rf.mu.Unlock()
		return reply, nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	rf.resetElectionTimer()

	if args.LastIncludedIndex <= rf.lastSnapshotIndex {
		rf.mu.Unlock()
		return reply, nil
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() &&
		rf.logAt(args.LastIncludedIndex).Term == args.LastIncludedTerm {
		rf.trimLogBefore(args.LastIncludedIndex)
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm, Index: args.LastIncludedIndex}}
	}

	rf.lastSnapshotIndex = args.LastIncludedIndex
	rf.lastSnapshotTerm = args.LastIncludedTerm
	rf.commitIndex = max64(rf.commitIndex, args.LastIncludedIndex)
	rf.lastApplied = max64(rf.lastApplied, args.LastIncludedIndex)
	rf.persister.SaveStateAndSnapshot(rf.encodeState(), args.Data)

	msg := ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.mu.Unlock() // release before sending to avoid deadlock with kv.Snapshot -> rf.Snapshot

	rf.applyCh <- msg
	return reply, nil
}
