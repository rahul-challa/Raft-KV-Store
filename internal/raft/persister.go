package raft

import (
	"os"
	"sync"
)

// Persister provides durable storage for Raft state and snapshots.
// The default implementation is in-memory; swap for FilePersister in production.
type Persister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewPersister() *Persister {
	return &Persister{}
}

func (ps *Persister) SaveRaftState(state []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftState = clone(state)
}

func (ps *Persister) ReadRaftState() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.raftState)
}

func (ps *Persister) RaftStateSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.raftState)
}

func (ps *Persister) SaveStateAndSnapshot(state, snapshot []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftState = clone(state)
	ps.snapshot = clone(snapshot)
}

func (ps *Persister) ReadSnapshot() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.snapshot)
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// FilePersister writes state atomically to disk.
type FilePersister struct {
	mu   sync.Mutex
	path string
}

func NewFilePersister(path string) *FilePersister {
	return &FilePersister{path: path}
}

func (fp *FilePersister) SaveRaftState(state []byte) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	writeAtomic(fp.path+".raft", state)
}

func (fp *FilePersister) ReadRaftState() []byte {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	data, _ := os.ReadFile(fp.path + ".raft")
	return data
}

func (fp *FilePersister) RaftStateSize() int {
	return len(fp.ReadRaftState())
}

func (fp *FilePersister) SaveStateAndSnapshot(state, snapshot []byte) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	writeAtomic(fp.path+".raft", state)
	writeAtomic(fp.path+".snap", snapshot)
}

func (fp *FilePersister) ReadSnapshot() []byte {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	data, _ := os.ReadFile(fp.path + ".snap")
	return data
}

// writeAtomic writes to a .tmp file then renames over the target (atomic on POSIX; near-atomic on Windows).
func writeAtomic(path string, data []byte) {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return
	}
	os.Rename(tmp, path)
}

// IPersister is the interface both Persister and FilePersister satisfy.
type IPersister interface {
	SaveRaftState([]byte)
	ReadRaftState() []byte
	RaftStateSize() int
	SaveStateAndSnapshot([]byte, []byte)
	ReadSnapshot() []byte
}
