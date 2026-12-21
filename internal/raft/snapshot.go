package raft

import (
	"context"
	"time"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
)

const snapshotRPCTimeout = 500 * time.Millisecond

// Snapshot is called by the KV server to compact the log.
func (rf *Raft) Snapshot(index int64, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastSnapshotIndex || rf.killed() {
		return
	}
	rf.compactTo(index, rf.logAt(index).Term)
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
	rf.lastAck[peer] = time.Now()
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
		rf.nextIndex[peer] = args.LastIncludedIndex + 1
	}
}

// InstallSnapshot is the RPC handler for receiving snapshots from the leader.
// The snapshot is handed to the applier goroutine rather than sent from here, so
// it cannot be reordered with commands the applier is already delivering.
func (rf *Raft) InstallSnapshot(ctx context.Context, args *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := &pb.InstallSnapshotReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		return reply, nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		reply.Term = rf.currentTerm
	}
	rf.state = Follower
	rf.resetElectionTimer()

	if args.LastIncludedIndex <= rf.lastSnapshotIndex {
		return reply, nil
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() &&
		rf.logAt(args.LastIncludedIndex).Term != args.LastIncludedTerm {
		rf.log = rf.log[:1] // our suffix conflicts with the leader's: drop it all
	}
	rf.compactTo(args.LastIncludedIndex, args.LastIncludedTerm)
	rf.commitIndex = max64(rf.commitIndex, args.LastIncludedIndex)
	rf.persister.SaveStateAndSnapshot(rf.encodeState(), args.Data)

	if args.LastIncludedIndex > rf.lastApplied {
		rf.pendingSnapshot = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      args.Data,
			SnapshotTerm:  args.LastIncludedTerm,
			SnapshotIndex: args.LastIncludedIndex,
		}
		rf.signalApplier()
	}
	return reply, nil
}
