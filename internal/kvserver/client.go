package kvserver

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"time"

	pb "github.com/yourname/raft-kv/proto/kvpb"
)

var globalClientID int32

// Client is a smart KV client that tracks the current leader and retries on redirect.
type Client struct {
	servers  []pb.KVServiceClient
	leader   int
	clientID int32
	seq      int64
}

func NewClient(servers []pb.KVServiceClient) *Client {
	return &Client{
		servers:  servers,
		leader:   rand.Intn(len(servers)),
		clientID: atomic.AddInt32(&globalClientID, 1),
	}
}

func (c *Client) nextRequestID() string {
	seq := atomic.AddInt64(&c.seq, 1)
	return fmt.Sprintf("%d-%d", c.clientID, seq)
}

func (c *Client) Get(key string) (string, bool, error) {
	req := &pb.GetRequest{Key: key, ClientId: c.clientID, RequestId: c.nextRequestID()}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		reply, err := c.servers[c.leader].Get(ctx, req)
		cancel()
		if err != nil || reply.Error == "not leader" || reply.Error == "timeout" {
			c.leader = (c.leader + 1) % len(c.servers)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if reply.Error != "" {
			return "", false, fmt.Errorf("%s", reply.Error)
		}
		return reply.Value, reply.Found, nil
	}
}

func (c *Client) Put(key, value string) error {
	req := &pb.PutRequest{Key: key, Value: value, ClientId: c.clientID, RequestId: c.nextRequestID()}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		reply, err := c.servers[c.leader].Put(ctx, req)
		cancel()
		if err != nil || reply.Error == "not leader" || reply.Error == "timeout" {
			c.leader = (c.leader + 1) % len(c.servers)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if reply.Error != "" {
			return fmt.Errorf("%s", reply.Error)
		}
		return nil
	}
}

func (c *Client) Delete(key string) error {
	req := &pb.DeleteRequest{Key: key, ClientId: c.clientID, RequestId: c.nextRequestID()}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		reply, err := c.servers[c.leader].Delete(ctx, req)
		cancel()
		if err != nil || reply.Error == "not leader" || reply.Error == "timeout" {
			c.leader = (c.leader + 1) % len(c.servers)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if reply.Error != "" {
			return fmt.Errorf("%s", reply.Error)
		}
		return nil
	}
}
