package raft

import (
	"bytes"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/raftpb"
)

type RaftState int32

const (
	Follower RaftState = iota
	Candidate
	Leader
)

const (
	HeartbeatInterval    = 50 * time.Millisecond
	ElectionTimeoutMin   = 150 * time.Millisecond
	ElectionTimeoutRange = 150 * time.Millisecond
)

type LogEntry struct {
	Term    int64
	Index   int64
	Command []byte
}

// ApplyMsg is sent on applyCh when a log entry is committed or a snapshot arrives.
type ApplyMsg struct {
	CommandValid  bool
	Command       []byte
	CommandIndex  int64
	CommandTerm   int64
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int64
	SnapshotIndex int64
}

type persistState struct {
	CurrentTerm       int64
	VotedFor          int32
	Log               []LogEntry
	LastSnapshotIndex int64
	LastSnapshotTerm  int64
}

type Raft struct {
	mu        sync.Mutex
	peers     []pb.RaftServiceClient
	persister IPersister
	me        int
	dead      int32

	// Persistent
	currentTerm       int64
	votedFor          int32
	log               []LogEntry
	lastSnapshotIndex int64
	lastSnapshotTerm  int64

	// Volatile (all nodes)
	commitIndex int64
	lastApplied int64

	// Volatile (leader only)
	nextIndex  []int64
	matchIndex []int64

	state     RaftState
	applyCh   chan ApplyMsg
	applyCond *sync.Cond

	// Snapshot received from the leader, waiting for the applier to deliver it.
	pendingSnapshot *ApplyMsg

	// Leader only: when each peer last answered. Used to step down on lost quorum.
	lastAck []time.Time

	electionTimer   *time.Timer
	heartbeatTicker *time.Ticker
}

func NewRaft(peers []pb.RaftServiceClient, me int, persister IPersister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:      peers,
		persister:  persister,
		me:         me,
		applyCh:    applyCh,
		votedFor:   -1,
		log:        []LogEntry{{Term: 0, Index: 0}}, // sentinel
		nextIndex:  make([]int64, len(peers)),
		matchIndex: make([]int64, len(peers)),
		lastAck:    make([]time.Time, len(peers)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(persister.ReadRaftState())

	// If restarting after a snapshot, restore commitIndex / lastApplied.
	if rf.lastSnapshotIndex > 0 {
		rf.commitIndex = rf.lastSnapshotIndex
		rf.lastApplied = rf.lastSnapshotIndex
	}

	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

// Start proposes a command. Returns (logIndex, term, isLeader).
func (rf *Raft) Start(command []byte) (int64, int64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	index := rf.lastLogIndex() + 1
	entry := LogEntry{Term: rf.currentTerm, Index: index, Command: command}
	rf.log = append(rf.log, entry)
	rf.persist()
	rf.sendAppendEntriesToAll()
	rf.advanceCommitIndex() // commits immediately in a single-node cluster
	return index, rf.currentTerm, true
}

// GetState returns the current term and whether this node believes it is leader.
func (rf *Raft) GetState() (int64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// Kill stops the node. applyCh is closed once the applier has exited.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

func (rf *Raft) signalApplier() {
	rf.applyCond.Signal()
}

// applier is the only sender on applyCh, so the state machine always sees
// snapshots and commands in log order. It sends without holding the lock.
func (rf *Raft) applier() {
	defer close(rf.applyCh)
	for {
		rf.mu.Lock()
		for rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex && !rf.killed() {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		var msgs []ApplyMsg
		if snap := rf.pendingSnapshot; snap != nil {
			rf.pendingSnapshot = nil
			rf.lastApplied = max64(rf.lastApplied, snap.SnapshotIndex)
			msgs = append(msgs, *snap)
		}
		for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
			e := rf.logAt(i)
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command:      e.Command,
				CommandIndex: i,
				CommandTerm:  e.Term,
			})
		}
		rf.lastApplied = max64(rf.lastApplied, rf.commitIndex)
		rf.mu.Unlock()

		for _, msg := range msgs {
			rf.applyCh <- msg
		}
	}
}

// persist encodes durable state and writes it atomically.
func (rf *Raft) persist() {
	data := rf.encodeState()
	rf.persister.SaveRaftState(data)
}

func (rf *Raft) encodeState() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	ps := persistState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Log:               rf.log,
		LastSnapshotIndex: rf.lastSnapshotIndex,
		LastSnapshotTerm:  rf.lastSnapshotTerm,
	}
	if err := enc.Encode(ps); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistState
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&ps); err != nil {
		// Continuing with empty state could make this node vote twice in a term.
		panic("raft: persisted state is corrupt: " + err.Error())
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.log = ps.Log
	rf.lastSnapshotIndex = ps.LastSnapshotIndex
	rf.lastSnapshotTerm = ps.LastSnapshotTerm
}

// Status is a point-in-time view of a node, for monitoring and the demo.
type Status struct {
	Term          int64
	State         RaftState
	CommitIndex   int64
	LastApplied   int64
	LastLogIndex  int64
	SnapshotIndex int64
	Tail          []LogEntry // most recent entries still in the log
}

// Status returns the node's current state with up to tail of its latest entries.
func (rf *Raft) Status(tail int) Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	last := rf.lastLogIndex()
	from := max64(rf.lastSnapshotIndex+1, last-int64(tail)+1)
	return Status{
		Term: rf.currentTerm, State: rf.state, CommitIndex: rf.commitIndex,
		LastApplied: rf.lastApplied, LastLogIndex: last, SnapshotIndex: rf.lastSnapshotIndex,
		Tail: rf.logSlice(from, last+1),
	}
}
