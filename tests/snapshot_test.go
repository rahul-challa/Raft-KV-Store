package tests

import (
	"fmt"
	"testing"
)

// TestSnapshotBasic writes enough to cross the snapshot threshold several times
// and confirms all keys are still readable after compaction.
func TestSnapshotBasic(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	// 4 KB threshold — small enough to trigger a snapshot mid-write loop.
	for _, nd := range c.nodes {
		if nd != nil {
			nd.kv.SetSnapshotThreshold(4096)
		}
	}

	cl := c.client()
	const n = 100
	for i := 0; i < n; i++ {
		if err := cl.Put(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}

	for i := 0; i < n; i++ {
		v, found, err := cl.Get(fmt.Sprintf("key%d", i))
		if err != nil || !found || v != fmt.Sprintf("value%d", i) {
			t.Fatalf("key%d: found=%v val=%q err=%v", i, found, v, err)
		}
	}
}

// TestSnapshotNewWritesAfterCompaction verifies that writes and reads remain
// correct after the log has been compacted via snapshots.
func TestSnapshotNewWritesAfterCompaction(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	// Very small threshold so every few writes trigger a snapshot.
	for _, nd := range c.nodes {
		if nd != nil {
			nd.kv.SetSnapshotThreshold(2048)
		}
	}

	cl := c.client()
	// Phase 1: Write enough to force multiple snapshots.
	const phase1 = 60
	for i := 0; i < phase1; i++ {
		if err := cl.Put(fmt.Sprintf("p1k%d", i), fmt.Sprintf("p1v%d", i)); err != nil {
			t.Fatalf("phase1 put %d: %v", i, err)
		}
	}

	// Phase 2: Overwrite some keys and add new ones.
	for i := 0; i < 20; i++ {
		if err := cl.Put(fmt.Sprintf("p1k%d", i), "overwritten"); err != nil {
			t.Fatalf("overwrite %d: %v", i, err)
		}
	}
	for i := 0; i < 20; i++ {
		if err := cl.Put(fmt.Sprintf("p2k%d", i), fmt.Sprintf("p2v%d", i)); err != nil {
			t.Fatalf("phase2 put %d: %v", i, err)
		}
	}

	// Verify overwrites.
	for i := 0; i < 20; i++ {
		v, found, err := cl.Get(fmt.Sprintf("p1k%d", i))
		if err != nil || !found || v != "overwritten" {
			t.Fatalf("p1k%d overwrite: found=%v val=%q err=%v", i, found, v, err)
		}
	}
	// Verify untouched phase1 keys.
	for i := 20; i < phase1; i++ {
		v, found, err := cl.Get(fmt.Sprintf("p1k%d", i))
		if err != nil || !found || v != fmt.Sprintf("p1v%d", i) {
			t.Fatalf("p1k%d: found=%v val=%q err=%v", i, found, v, err)
		}
	}
	// Verify phase2 keys.
	for i := 0; i < 20; i++ {
		v, found, err := cl.Get(fmt.Sprintf("p2k%d", i))
		if err != nil || !found || v != fmt.Sprintf("p2v%d", i) {
			t.Fatalf("p2k%d: found=%v val=%q err=%v", i, found, v, err)
		}
	}
}
