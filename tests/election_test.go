package tests

import (
	"testing"
	"time"
)

func TestElectionBasic(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	l := c.leader()
	if l < 0 {
		t.Fatal("no leader elected")
	}
	if n := c.nLeaders(); n != 1 {
		t.Fatalf("expected exactly 1 leader, got %d", n)
	}
}

// Killing the leader should cause a new election.
func TestElectionAfterLeaderCrash(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	l1 := c.leader()
	c.kill(l1)

	// Allow time for re-election.
	time.Sleep(600 * time.Millisecond)

	l2 := c.leader()
	if l2 < 0 {
		t.Fatal("no new leader after crash")
	}
	if l2 == l1 {
		t.Fatalf("new leader %d is the same as dead leader", l2)
	}
}

// Killing a minority should not prevent a leader.
func TestElectionMinorityPartition(t *testing.T) {
	c := startCluster(t, 5)
	defer c.shutdown()

	// Kill 2 nodes (minority).
	c.kill(0)
	c.kill(1)
	time.Sleep(600 * time.Millisecond)

	l := c.leader()
	if l < 0 {
		t.Fatal("cluster should elect a leader with 3/5 nodes")
	}
}

// Killing a majority should leave no leader.
func TestElectionMajorityPartition(t *testing.T) {
	c := startCluster(t, 5)
	defer c.shutdown()

	c.kill(0)
	c.kill(1)
	c.kill(2)
	time.Sleep(600 * time.Millisecond)

	c.checkNoLeader()
}

// Two sequential leader crashes in a 5-node cluster (minority killed) — cluster keeps recovering.
func TestElectionMultipleCrashes(t *testing.T) {
	c := startCluster(t, 5)
	defer c.shutdown()

	// Kill 2 leaders (minority); 3 nodes remain — enough for a majority.
	for i := 0; i < 2; i++ {
		l := c.waitForLeader(2 * time.Second)
		c.kill(l)
		time.Sleep(500 * time.Millisecond)
	}
	if l := c.leader(); l < 0 {
		t.Fatal("no leader after two sequential crashes")
	}
}
