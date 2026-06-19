package raft

// All log access goes through these helpers so snapshot offset is handled once.
// Direct rf.log[] indexing outside this file is forbidden.

func (rf *Raft) lastLogIndex() int64 {
	return rf.lastSnapshotIndex + int64(len(rf.log)) - 1
}

func (rf *Raft) lastLogTerm() int64 {
	if len(rf.log) == 1 {
		return rf.lastSnapshotTerm
	}
	return rf.log[len(rf.log)-1].Term
}

// logAt returns the entry at absolute index i.
func (rf *Raft) logAt(i int64) LogEntry {
	offset := i - rf.lastSnapshotIndex
	return rf.log[offset]
}

// logSlice returns entries [from, to) by absolute index.
func (rf *Raft) logSlice(from, to int64) []LogEntry {
	lo := from - rf.lastSnapshotIndex
	hi := to - rf.lastSnapshotIndex
	if lo < 0 {
		lo = 0
	}
	if hi > int64(len(rf.log)) {
		hi = int64(len(rf.log))
	}
	result := make([]LogEntry, hi-lo)
	copy(result, rf.log[lo:hi])
	return result
}

// trimLogBefore discards entries up to and including absoluteIndex.
func (rf *Raft) trimLogBefore(absoluteIndex int64) {
	offset := absoluteIndex - rf.lastSnapshotIndex
	newLog := make([]LogEntry, 1, int64(len(rf.log))-offset+1)
	newLog[0] = LogEntry{Term: rf.lastSnapshotTerm, Index: rf.lastSnapshotIndex}
	newLog = append(newLog, rf.log[offset+1:]...)
	rf.log = newLog
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
