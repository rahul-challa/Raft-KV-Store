package kvserver

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"
	"time"

	pb "github.com/rahul-challa/Raft-KV-Store/proto/kvpb"
)

var globalClientID int32

// ErrUnavailable means no leader confirmed the request in time. A write that
// returns it may still take effect later.
var ErrUnavailable = errors.New("cluster unavailable: no leader confirmed the request")

// Client is a KV client that finds the leader and retries. Use one per goroutine.
type Client struct {
	RPCTimeout time.Duration // limit for one attempt
	Timeout    time.Duration // limit for all attempts; 0 retries forever

	servers  []pb.KVServiceClient
	leader   int
	clientID int32
	session  string // unique per client, across processes
	seq      int64
}

func NewClient(servers []pb.KVServiceClient) *Client {
	return &Client{
		RPCTimeout: 3 * time.Second,
		servers:    servers,
		leader:     rand.Intn(len(servers)),
		clientID:   atomic.AddInt32(&globalClientID, 1),
		session:    newSession(),
	}
}

func (c *Client) nextRequestID() string {
	seq := atomic.AddInt64(&c.seq, 1)
	return fmt.Sprintf("%s-%d", c.session, seq)
}

func newSession() string {
	b := make([]byte, 12)
	if _, err := crand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func (c *Client) Get(key string) (string, bool, error) {
	req := &pb.GetRequest{Key: key, ClientId: c.clientID, RequestId: c.nextRequestID()}
	var reply *pb.GetResponse
	err := c.retry(func(ctx context.Context, s pb.KVServiceClient) (msg string, err error) {
		reply, err = s.Get(ctx, req)
		return reply.GetError(), err
	})
	return reply.GetValue(), reply.GetFound(), err
}

func (c *Client) Put(key, value string) error {
	req := &pb.PutRequest{Key: key, Value: value, ClientId: c.clientID, RequestId: c.nextRequestID()}
	return c.retry(func(ctx context.Context, s pb.KVServiceClient) (string, error) {
		reply, err := s.Put(ctx, req)
		return reply.GetError(), err
	})
}

func (c *Client) Delete(key string) error {
	req := &pb.DeleteRequest{Key: key, ClientId: c.clientID, RequestId: c.nextRequestID()}
	return c.retry(func(ctx context.Context, s pb.KVServiceClient) (string, error) {
		reply, err := s.Delete(ctx, req)
		return reply.GetError(), err
	})
}

// retry sends the same request to one server after another until a leader applies it.
func (c *Client) retry(send func(context.Context, pb.KVServiceClient) (string, error)) error {
	start := time.Now()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), c.RPCTimeout)
		msg, err := send(ctx, c.servers[c.leader])
		cancel()
		if err == nil && msg == "" {
			return nil
		}
		if err == nil && msg != errNotLeader && msg != errTimeout {
			return errors.New(msg)
		}
		if c.Timeout > 0 && time.Since(start) >= c.Timeout {
			return ErrUnavailable
		}
		c.leader = (c.leader + 1) % len(c.servers)
		time.Sleep(10 * time.Millisecond)
	}
}
