package tests

import (
	"fmt"
	"testing"
	"time"
)

// Writes before and after a leader crash are both visible.
func TestFaultLeaderCrashNoLoss(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	cl := c.client()
	cl.Put("before", "crash")

	l := c.leader()
	c.kill(l)
	time.Sleep(600 * time.Millisecond)

	cl.Put("after", "crash")

	v1, _, _ := cl.Get("before")
	v2, _, _ := cl.Get("after")
	if v1 != "crash" {
		t.Fatalf("before-crash key lost: got %q", v1)
	}
	if v2 != "crash" {
		t.Fatalf("after-crash key lost: got %q", v2)
	}
}

// Failover normally takes one election timeout (150-300 ms). The limit leaves room
// for a split vote on a busy machine.
func TestFaultFailoverLatency(t *testing.T) {
	c := startCluster(t, 5)
	defer c.shutdown()

	l := c.leader()
	start := time.Now()
	c.kill(l)
	c.waitForNewLeader(l, time.Second)
	elapsed := time.Since(start)

	if elapsed > time.Second {
		t.Fatalf("failover took %v, want at most 1s", elapsed)
	}
	t.Logf("failover in %v", elapsed)
}

// Minority partition: cluster continues serving writes.
func TestFaultMinorityPartitionWrites(t *testing.T) {
	c := startCluster(t, 5)
	defer c.shutdown()

	cl := c.client()

	// Kill 2 (minority).
	c.kill(0)
	c.kill(1)
	time.Sleep(300 * time.Millisecond)

	for i := 0; i < 20; i++ {
		if err := cl.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put during minority partition: %v", err)
		}
	}
}

// Sequential leader crashes (minority) — data survives each failover.
func TestFaultSequentialCrashes(t *testing.T) {
	c := startCluster(t, 5)
	defer c.shutdown()

	cl := c.client()
	// Kill 2 leaders (minority of 5); 3 nodes remain — still a majority.
	const rounds = 2
	for round := 0; round < rounds; round++ {
		l := c.waitForLeader(2 * time.Second)
		if err := cl.Put(fmt.Sprintf("round%d", round), "ok"); err != nil {
			t.Fatalf("put round %d: %v", round, err)
		}
		c.kill(l)
		time.Sleep(500 * time.Millisecond)
	}

	// Wait for a stable leader before reading back.
	c.waitForLeader(2 * time.Second)

	for round := 0; round < rounds; round++ {
		v, found, err := cl.Get(fmt.Sprintf("round%d", round))
		if err != nil || !found || v != "ok" {
			t.Fatalf("round %d data lost: found=%v val=%q err=%v", round, found, v, err)
		}
	}
}
