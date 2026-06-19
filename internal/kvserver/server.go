package kvserver

import (
	"bytes"
	"context"
	"encoding/gob"
	"sync"

	"github.com/yourname/raft-kv/internal/raft"
	pb "github.com/yourname/raft-kv/proto/kvpb"
)

const defaultSnapshotThreshold = 8 * 1024 * 1024 // 8 MB raft state

// Op is the command written into the Raft log.
type Op struct {
	Type      string // "GET" | "PUT" | "DELETE"
	Key       string
	Value     string
	ClientID  int32
	RequestID string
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

	store   map[string]string    // actual KV data
	dedup   map[int32]string     // clientID -> last applied requestID (exactly-once)
	waiters map[int64]chan result // logIndex -> notify channel

	persister         raft.IPersister
	snapshotThreshold int
	lastApplied       int64
}

// SetSnapshotThreshold overrides the default 8 MB threshold. Useful in tests.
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
		dedup:             make(map[int32]string),
		waiters:           make(map[int64]chan result),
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
	op := Op{Type: "GET", Key: req.Key, ClientID: req.ClientId, RequestID: req.RequestId}
	index, _, isLeader := kv.rf.Start(encode(op))
	if !isLeader {
		return &pb.GetResponse{Error: "not leader"}, nil
	}
	ch := kv.registerWaiter(index)
	select {
	case res := <-ch:
		if res.err != "" {
			return &pb.GetResponse{Error: res.err}, nil
		}
		return &pb.GetResponse{Value: res.value, Found: res.found}, nil
	case <-ctx.Done():
		kv.removeWaiter(index)
		return &pb.GetResponse{Error: "timeout"}, nil
	}
}

func (kv *KVServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	op := Op{Type: "PUT", Key: req.Key, Value: req.Value, ClientID: req.ClientId, RequestID: req.RequestId}
	index, _, isLeader := kv.rf.Start(encode(op))
	if !isLeader {
		return &pb.PutResponse{Error: "not leader"}, nil
	}
	ch := kv.registerWaiter(index)
	select {
	case res := <-ch:
		return &pb.PutResponse{Error: res.err}, nil
	case <-ctx.Done():
		kv.removeWaiter(index)
		return &pb.PutResponse{Error: "timeout"}, nil
	}
}

func (kv *KVServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	op := Op{Type: "DELETE", Key: req.Key, ClientID: req.ClientId, RequestID: req.RequestId}
	index, _, isLeader := kv.rf.Start(encode(op))
	if !isLeader {
		return &pb.DeleteResponse{Error: "not leader"}, nil
	}
	ch := kv.registerWaiter(index)
	select {
	case res := <-ch:
		return &pb.DeleteResponse{Error: res.err}, nil
	case <-ctx.Done():
		kv.removeWaiter(index)
		return &pb.DeleteResponse{Error: "timeout"}, nil
	}
}

func (kv *KVServer) registerWaiter(index int64) chan result {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	ch := make(chan result, 1)
	kv.waiters[index] = ch
	return ch
}

func (kv *KVServer) removeWaiter(index int64) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	delete(kv.waiters, index)
}

func (kv *KVServer) applier() {
	for msg := range kv.applyCh {
		if msg.SnapshotValid {
			kv.mu.Lock()
			kv.restoreSnapshot(msg.Snapshot)
			kv.lastApplied = msg.SnapshotIndex
			kv.mu.Unlock()
			continue
		}
		if !msg.CommandValid {
			continue
		}

		op := decode(msg.Command)
		kv.mu.Lock()

		var res result
		if kv.dedup[op.ClientID] != op.RequestID {
			switch op.Type {
			case "PUT":
				kv.store[op.Key] = op.Value
			case "DELETE":
				delete(kv.store, op.Key)
			case "GET":
				v, ok := kv.store[op.Key]
				res.value = v
				res.found = ok
			}
			kv.dedup[op.ClientID] = op.RequestID
		} else if op.Type == "GET" {
			v, ok := kv.store[op.Key]
			res.value = v
			res.found = ok
		}

		kv.lastApplied = msg.CommandIndex
		if ch, ok := kv.waiters[msg.CommandIndex]; ok {
			ch <- res
			delete(kv.waiters, msg.CommandIndex)
		}

		if kv.persister.RaftStateSize() >= kv.snapshotThreshold {
			kv.takeSnapshot(msg.CommandIndex)
		}
		kv.mu.Unlock()
	}
}

func (kv *KVServer) takeSnapshot(index int64) {
	snap := encodeSnapshot(kv.store, kv.dedup)
	kv.rf.Snapshot(index, snap)
}

func (kv *KVServer) restoreSnapshot(data []byte) {
	store, dedup := decodeSnapshot(data)
	kv.store = store
	kv.dedup = dedup
}

type snapshotData struct {
	Store map[string]string
	Dedup map[int32]string
}

func encodeSnapshot(store map[string]string, dedup map[int32]string) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(snapshotData{Store: store, Dedup: dedup}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeSnapshot(data []byte) (map[string]string, map[int32]string) {
	var sd snapshotData
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&sd); err != nil {
		return make(map[string]string), make(map[int32]string)
	}
	return sd.Store, sd.Dedup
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
