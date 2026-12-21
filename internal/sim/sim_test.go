package sim

import (
	"testing"
	"time"
)

// After a full restart the new leader must commit what earlier terms replicated
// without waiting for a client to write something.
func TestFullRestartRecoversWithoutNewWrites(t *testing.T) {
	c := NewCluster(3, time.Millisecond, 1<<20)
	defer c.Stop()
	if err := c.Client().Put("k", "v"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		c.Kill(i)
	}
	for i := 0; i < 3; i++ {
		c.Restart(i)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !converged(c) || c.Status(0)[0].Store["k"] != "v" {
		if time.Now().After(deadline) {
			t.Fatal("restarted replicas never applied the committed write")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
