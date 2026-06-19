package tests

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestReplicationBasic(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	cl := c.client()
	if err := cl.Put("foo", "bar"); err != nil {
		t.Fatalf("put: %v", err)
	}
	v, found, err := cl.Get("foo")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !found || v != "bar" {
		t.Fatalf("expected bar, got %q (found=%v)", v, found)
	}
}

func TestReplicationDelete(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	cl := c.client()
	cl.Put("k", "v")
	cl.Delete("k")
	_, found, err := cl.Get("k")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if found {
		t.Fatal("key should have been deleted")
	}
}

func TestReplicationConcurrent(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	const clients = 5
	const ops = 20
	var wg sync.WaitGroup
	errs := make(chan error, clients*ops)

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cl := c.client()
			for j := 0; j < ops; j++ {
				key := fmt.Sprintf("k%d-%d", id, j)
				val := fmt.Sprintf("v%d-%d", id, j)
				if err := cl.Put(key, val); err != nil {
					errs <- err
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent put error: %v", err)
	}
}

func TestReplicationAfterFollowerRestart(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	cl := c.client()
	cl.Put("x", "1")

	// Kill a non-leader.
	l := c.leader()
	victim := (l + 1) % 3
	c.kill(victim)

	// Write while the follower is down.
	for i := 0; i < 10; i++ {
		cl.Put(fmt.Sprintf("key%d", i), fmt.Sprintf("val%d", i))
	}

	// Give Raft time to replicate to the surviving majority.
	time.Sleep(200 * time.Millisecond)

	// Verify reads.
	v, found, err := cl.Get("key9")
	if err != nil || !found || v != "val9" {
		t.Fatalf("get key9: found=%v val=%q err=%v", found, v, err)
	}
}
