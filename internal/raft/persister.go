package raft

import (
	"os"
	"path/filepath"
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

// Clone copies the stored state, which is what a restarted node finds on disk.
func (ps *Persister) Clone() *Persister {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return &Persister{raftState: clone(ps.raftState), snapshot: clone(ps.snapshot)}
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// FilePersister writes state durably to disk. A node that cannot persist must not
// keep voting or acknowledging entries, so I/O failures panic.
type FilePersister struct {
	mu        sync.Mutex
	path      string
	stateSize int
}

func NewFilePersister(path string) *FilePersister {
	fp := &FilePersister{path: path}
	fp.stateSize = len(readFile(path + ".raft"))
	return fp
}

func (fp *FilePersister) SaveRaftState(state []byte) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	writeAtomic(fp.path+".raft", state)
	fp.stateSize = len(state)
}

func (fp *FilePersister) ReadRaftState() []byte {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	return readFile(fp.path + ".raft")
}

func (fp *FilePersister) RaftStateSize() int {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	return fp.stateSize
}

// SaveStateAndSnapshot writes the snapshot before the trimmed log. After a crash
// between the two, the old log is replayed over the newer snapshot, and the state
// machine skips the entries the snapshot already covers. The other order would
// lose the trimmed entries.
func (fp *FilePersister) SaveStateAndSnapshot(state, snapshot []byte) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	writeAtomic(fp.path+".snap", snapshot)
	writeAtomic(fp.path+".raft", state)
	fp.stateSize = len(state)
}

func (fp *FilePersister) ReadSnapshot() []byte {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	return readFile(fp.path + ".snap")
}

func readFile(path string) []byte {
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		panic("raft: read persisted state: " + err.Error())
	}
	return data
}

// writeAtomic flushes to a temporary file, then renames it over the target.
func writeAtomic(path string, data []byte) {
	if err := func() error {
		f, err := os.Create(path + ".tmp")
		if err != nil {
			return err
		}
		if _, err = f.Write(data); err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			return err
		}
		// Make the rename itself durable. Not every OS can sync a directory.
		if d, err := os.Open(filepath.Dir(path)); err == nil {
			_ = d.Sync()
			_ = d.Close()
		}
		return nil
	}(); err != nil {
		panic("raft: persist state: " + err.Error())
	}
}

// IPersister is the interface both Persister and FilePersister satisfy.
type IPersister interface {
	SaveRaftState([]byte)
	ReadRaftState() []byte
	RaftStateSize() int
	SaveStateAndSnapshot([]byte, []byte)
	ReadSnapshot() []byte
}
