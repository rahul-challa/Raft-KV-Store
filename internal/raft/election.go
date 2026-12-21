package raft

import (
	"context"
	"math/rand"
	"sync/atomic"
	"time"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
)

// ticker drives election timeouts. Heartbeats are sent from a separate goroutine
// that is started inside becomeLeader.
func (rf *Raft) ticker() {
	for !rf.killed() {
		<-rf.electionTimer.C
		rf.mu.Lock()
		if rf.killed() {
			rf.mu.Unlock()
			return
		}
		if rf.state != Leader {
			rf.startElection()
		}
		rf.resetElectionTimer()
		rf.mu.Unlock()
	}
}

func (rf *Raft) resetElectionTimer() {
	timeout := ElectionTimeoutMin + time.Duration(rand.Int63n(int64(ElectionTimeoutRange)))
	if rf.electionTimer == nil {
		rf.electionTimer = time.NewTimer(timeout)
	} else {
		if !rf.electionTimer.Stop() {
			select {
			case <-rf.electionTimer.C:
			default:
			}
		}
		rf.electionTimer.Reset(timeout)
	}
}

func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = int32(rf.me)
	rf.persist()

	term := rf.currentTerm
	args := &pb.RequestVoteArgs{
		Term:         term,
		CandidateId:  int32(rf.me),
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}

	votes := int32(1)
	if int(votes) > len(rf.peers)/2 { // single-node cluster: our own vote is a majority
		rf.becomeLeader()
		return
	}
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(peer int) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
			reply, err := rf.peers[peer].RequestVote(ctx, args)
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
			if rf.state != Candidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				if atomic.AddInt32(&votes, 1) > int32(len(rf.peers)/2) {
					rf.becomeLeader()
				}
			}
		}(i)
	}
}

// RequestVote is the RPC handler called by the gRPC server.
func (rf *Raft) RequestVote(ctx context.Context, args *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := &pb.RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}

	if args.Term < rf.currentTerm {
		return reply, nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}

	alreadyVoted := rf.votedFor != -1 && rf.votedFor != args.CandidateId
	candidateLogOk := args.LastLogTerm > rf.lastLogTerm() ||
		(args.LastLogTerm == rf.lastLogTerm() && args.LastLogIndex >= rf.lastLogIndex())

	if !alreadyVoted && candidateLogOk {
		rf.votedFor = args.CandidateId
		rf.persist()
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
	reply.Term = rf.currentTerm
	return reply, nil
}

func (rf *Raft) becomeFollower(term int64) {
	rf.state = Follower
	rf.currentTerm = term
	rf.votedFor = -1
	rf.persist()
}

func (rf *Raft) becomeLeader() {
	if rf.state == Leader {
		return
	}
	rf.state = Leader
	for i := range rf.peers {
		rf.nextIndex[i] = rf.lastLogIndex() + 1
		rf.matchIndex[i] = 0
		rf.lastAck[i] = time.Now()
	}
	// A leader may only commit entries from its own term directly. An empty entry
	// lets it commit everything earlier terms left behind (Raft §8).
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Index: rf.lastLogIndex() + 1})
	rf.persist()
	rf.sendAppendEntriesToAll()
	rf.advanceCommitIndex()
	go rf.sendHeartbeats()
}

// hasQuorumContact reports whether a majority (including this node) answered
// within the longest election timeout.
func (rf *Raft) hasQuorumContact() bool {
	count := 1
	for i, t := range rf.lastAck {
		if i != rf.me && time.Since(t) <= ElectionTimeoutMin+ElectionTimeoutRange {
			count++
		}
	}
	return count > len(rf.peers)/2
}
