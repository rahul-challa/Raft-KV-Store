package kvserver

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	pb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
)

// Every write persists the whole remaining log, so this bounds the cost of a write.
const defaultSnapshotThreshold = 1024 * 1024 // 1 MB raft state

// Op is the command written into the Raft log.
type Op struct {
	Type      string // "GET" | "PUT" | "DELETE"
	Key       string
	Value     string
	ClientID  int32
	RequestID string
}

const (
	errNotLeader = "not leader"
	errTimeout   = "timeout"
)

// waiter is a client request blocked until its log entry is applied.
type waiter struct {
	term int64
	ch   chan result
}

type result struct {
	value string
	found bool
	err   string
}

// KVServer is the KV state machine that sits on top of Raft.
type KVServer struct {
	pb.UnimplementedKVServiceServer
	mu      sync.Mutex
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	store   map[string]string // actual KV data
	dedup   map[string]int64  // client session -> last applied sequence number
	waiters map[int64]*waiter // log index -> blocked request

	persister         raft.IPersister
	snapshotThreshold int
	lastApplied       int64
}

// SetSnapshotThreshold overrides the default 1 MB threshold. Useful in tests.
func (kv *KVServer) SetSnapshotThreshold(n int) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.snapshotThreshold = n
}

func NewKVServer(rf *raft.Raft, persister raft.IPersister, applyCh chan raft.ApplyMsg) *KVServer {
	kv := &KVServer{
		rf:                rf,
		applyCh:           applyCh,
		persister:         persister,
		store:             make(map[string]string),
		dedup:             make(map[string]int64),
		waiters:           make(map[int64]*waiter),
		snapshotThreshold: defaultSnapshotThreshold,
	}
	// Restore from snapshot on restart.
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		kv.restoreSnapshot(snap)
	}
	go kv.applier()
	return kv
}

func (kv *KVServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	res := kv.submit(ctx, Op{Type: "GET", Key: req.Key, ClientID: req.ClientId, RequestID: req.RequestId})
	return &pb.GetResponse{Value: res.value, Found: res.found, Error: res.err}, nil
}

func (kv *KVServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	res := kv.submit(ctx, Op{Type: "PUT", Key: req.Key, Value: req.Value, ClientID: req.ClientId, RequestID: req.RequestId})
	return &pb.PutResponse{Error: res.err}, nil
}

func (kv *KVServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	res := kv.submit(ctx, Op{Type: "DELETE", Key: req.Key, ClientID: req.ClientId, RequestID: req.RequestId})
	return &pb.DeleteResponse{Error: res.err}, nil
}

// submit replicates op and waits for it to be applied. The lock is held from
// Start until the waiter is registered so the entry cannot be applied in between.
func (kv *KVServer) submit(ctx context.Context, op Op) result {
	kv.mu.Lock()
	index, term, isLeader := kv.rf.Start(encode(op))
	if !isLeader {
		kv.mu.Unlock()
		return result{err: errNotLeader}
	}
	kv.finish(index, result{err: errNotLeader}) // an older entry at this index was overwritten
	w := &waiter{term: term, ch: make(chan result, 1)}
	kv.waiters[index] = w
	kv.mu.Unlock()

	select {
	case res := <-w.ch:
		return res
	case <-ctx.Done():
		kv.mu.Lock()
		if kv.waiters[index] == w {
			delete(kv.waiters, index)
		}
		kv.mu.Unlock()
		return result{err: errTimeout}
	}
}

// finish delivers res to the request waiting on index, if there is one.
func (kv *KVServer) finish(index int64, res result) {
	if w, ok := kv.waiters[index]; ok {
		w.ch <- res // buffered, and each waiter is sent to once
		delete(kv.waiters, index)
	}
}

func (kv *KVServer) applier() {
	for msg := range kv.applyCh {
		kv.mu.Lock()
		if msg.SnapshotValid {
			if msg.SnapshotIndex > kv.lastApplied {
				kv.restoreSnapshot(msg.Snapshot)
				for index := range kv.waiters {
					if index <= kv.lastApplied {
						// Outcome unknown here. A retry is safe because of deduplication.
						kv.finish(index, result{err: errNotLeader})
					}
				}
			}
		} else if msg.CommandValid && msg.CommandIndex > kv.lastApplied {
			var res result
			if len(msg.Command) > 0 { // empty: written by a new leader, not a client
				res = kv.apply(decode(msg.Command))
			}
			if w, ok := kv.waiters[msg.CommandIndex]; ok && w.term != msg.CommandTerm {
				// A different leader's entry was committed at this index instead.
				res = result{err: errNotLeader}
			}
			kv.lastApplied = msg.CommandIndex
			kv.finish(msg.CommandIndex, res)

			if kv.persister.RaftStateSize() >= kv.snapshotThreshold {
				kv.rf.Snapshot(kv.lastApplied, kv.encodeSnapshot())
			}
		}
		kv.mu.Unlock()
	}
}

func (kv *KVServer) apply(op Op) result {
	if op.Type == "GET" {
		v, ok := kv.store[op.Key]
		return result{value: v, found: ok}
	}
	session, seq := parseRequestID(op)
	if seq <= kv.dedup[session] {
		return result{} // already applied
	}
	kv.dedup[session] = seq
	switch op.Type {
	case "PUT":
		kv.store[op.Key] = op.Value
	case "DELETE":
		delete(kv.store, op.Key)
	}
	return result{}
}

// parseRequestID splits "<session>-<seq>". Sequence numbers are compared rather
// than matched, so a late copy of an old request is recognised even after newer
// ones. An ID without a sequence number is treated as a session of its own.
func parseRequestID(op Op) (string, int64) {
	if i := strings.LastIndexByte(op.RequestID, '-'); i >= 0 {
		if seq, err := strconv.ParseInt(op.RequestID[i+1:], 10, 64); err == nil && seq > 0 {
			return fmt.Sprintf("%d/%s", op.ClientID, op.RequestID[:i]), seq
		}
	}
	return fmt.Sprintf("%d//%s", op.ClientID, op.RequestID), 1
}

// Snapshot copies the store as applied on this node. It is not a linearizable read.
func (kv *KVServer) Snapshot() map[string]string {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	out := make(map[string]string, len(kv.store))
	for k, v := range kv.store {
		out[k] = v
	}
	return out
}

type snapshotData struct {
	Store map[string]string
	Dedup map[string]int64
	Index int64 // last log index included
}

func (kv *KVServer) encodeSnapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshotData{Store: kv.store, Dedup: kv.dedup, Index: kv.lastApplied}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshot(data []byte) {
	sd := snapshotData{Store: map[string]string{}, Dedup: map[string]int64{}}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&sd); err != nil {
		panic("kvserver: snapshot is corrupt: " + err.Error())
	}
	kv.store, kv.dedup, kv.lastApplied = sd.Store, sd.Dedup, sd.Index
}

func encode(op Op) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(op); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decode(data []byte) Op {
	var op Op
	gob.NewDecoder(bytes.NewBuffer(data)).Decode(&op)
	return op
}

// Describe renders an encoded log command for display.
func Describe(command []byte) string {
	if len(command) == 0 {
		return "new leader"
	}
	op := decode(command)
	if op.Type == "PUT" {
		return "PUT " + op.Key + "=" + op.Value
	}
	return op.Type + " " + op.Key
}
