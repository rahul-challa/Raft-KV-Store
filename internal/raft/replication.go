package raft

import (
	"context"
	"time"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
)

const rpcTimeout = 150 * time.Millisecond

func (rf *Raft) sendHeartbeats() {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()
	for range ticker.C {
		rf.mu.Lock()
		if rf.state != Leader || rf.killed() {
			rf.mu.Unlock()
			return
		}
		if !rf.hasQuorumContact() {
			// Cut off from the majority: stop claiming leadership so clients move on.
			rf.state = Follower
			rf.resetElectionTimer()
			rf.mu.Unlock()
			return
		}
		rf.sendAppendEntriesToAll()
		rf.mu.Unlock()
	}
}

func (rf *Raft) sendAppendEntriesToAll() {
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.sendAppendEntries(i)
	}
}

func (rf *Raft) sendAppendEntries(peer int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	prevIndex := rf.nextIndex[peer] - 1

	if prevIndex < rf.lastSnapshotIndex {
		go rf.sendInstallSnapshot(peer)
		rf.mu.Unlock()
		return
	}

	var prevTerm int64
	if prevIndex == rf.lastSnapshotIndex {
		prevTerm = rf.lastSnapshotTerm
	} else {
		prevTerm = rf.logAt(prevIndex).Term
	}

	entries := rf.logSlice(rf.nextIndex[peer], rf.lastLogIndex()+1)
	pbEntries := make([]*pb.LogEntry, len(entries))
	for i, e := range entries {
		pbEntries[i] = &pb.LogEntry{Term: e.Term, Index: e.Index, Data: e.Command}
	}

	args := &pb.AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     int32(rf.me),
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      pbEntries,
		LeaderCommit: rf.commitIndex,
	}
	term := rf.currentTerm
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	reply, err := rf.peers[peer].AppendEntries(ctx, args)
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

	if reply.Success {
		newMatch := args.PrevLogIndex + int64(len(args.Entries))
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
			rf.nextIndex[peer] = newMatch + 1
		}
		rf.advanceCommitIndex()
	} else {
		if reply.ConflictTerm == 0 {
			rf.nextIndex[peer] = reply.ConflictIndex
		} else {
			idx := args.PrevLogIndex
			for idx > rf.lastSnapshotIndex && rf.logAt(idx).Term > reply.ConflictTerm {
				idx--
			}
			if idx > rf.lastSnapshotIndex && rf.logAt(idx).Term == reply.ConflictTerm {
				rf.nextIndex[peer] = idx + 1
			} else {
				rf.nextIndex[peer] = reply.ConflictIndex
			}
		}
		// A reordered reply must not move nextIndex behind what the peer already has.
		rf.nextIndex[peer] = max64(rf.nextIndex[peer], rf.matchIndex[peer]+1)
	}
}

// advanceCommitIndex advances commitIndex to the highest N where a majority
// have matchIndex >= N and log[N].term == currentTerm.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if n <= rf.lastSnapshotIndex {
			break
		}
		if rf.logAt(n).Term != rf.currentTerm {
			continue
		}
		count := 1
		for i, m := range rf.matchIndex {
			if i != rf.me && m >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.signalApplier()
			break
		}
	}
}

// AppendEntries is the RPC handler for log replication and heartbeats.
func (rf *Raft) AppendEntries(ctx context.Context, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := &pb.AppendEntriesReply{Term: rf.currentTerm}

	if args.Term < rf.currentTerm {
		return reply, nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		reply.Term = rf.currentTerm
	}
	rf.state = Follower
	rf.resetElectionTimer()

	// Log consistency check.
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return reply, nil
	}
	if args.PrevLogIndex > rf.lastSnapshotIndex {
		localTerm := rf.logAt(args.PrevLogIndex).Term
		if localTerm != args.PrevLogTerm {
			reply.ConflictTerm = localTerm
			idx := args.PrevLogIndex
			for idx > rf.lastSnapshotIndex && rf.logAt(idx-1).Term == localTerm {
				idx--
			}
			reply.ConflictIndex = idx
			return reply, nil
		}
	}

	// Append / overwrite entries.
	changed := false
	for i, entry := range args.Entries {
		absIdx := args.PrevLogIndex + int64(i) + 1
		if absIdx <= rf.lastSnapshotIndex {
			continue // already committed and compacted here
		}
		if absIdx <= rf.lastLogIndex() {
			if rf.logAt(absIdx).Term != entry.Term {
				// Truncate conflicting suffix.
				offset := absIdx - rf.lastSnapshotIndex
				rf.log = rf.log[:offset]
				changed = true
				rf.log = append(rf.log, LogEntry{Term: entry.Term, Index: absIdx, Command: entry.Data})
			}
		} else {
			changed = true
			rf.log = append(rf.log, LogEntry{Term: entry.Term, Index: absIdx, Command: entry.Data})
		}
	}
	if changed { // heartbeats and duplicates leave nothing new to save
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		// Only entries known to match the leader may be committed.
		lastNew := args.PrevLogIndex + int64(len(args.Entries))
		rf.commitIndex = max64(rf.commitIndex, min64(args.LeaderCommit, lastNew))
		rf.signalApplier()
	}

	reply.Success = true
	reply.Term = rf.currentTerm
	return reply, nil
}
