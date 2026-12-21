package sim

import (
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

type op struct{ kind, key, val string }

// registerModel treats every key as an independent register; "" means absent.
var registerModel = porcupine.Model{
	Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, o := range h {
			k := o.Input.(op).key
			byKey[k] = append(byKey[k], o)
		}
		var out [][]porcupine.Operation
		for _, ops := range byKey {
			out = append(out, ops)
		}
		return out
	},
	Init: func() interface{} { return "" },
	Step: func(state, in, out interface{}) (bool, interface{}) {
		switch o := in.(op); o.kind {
		case "put":
			return true, o.val
		case "delete":
			return true, ""
		default:
			return out.(string) == state.(string), state
		}
	},
}

// TestChaosLinearizability runs concurrent clients while nodes crash, restart and
// lose their network, with logs compacted throughout. The full history must be
// linearizable and every replica must end up with the same data.
func TestChaosLinearizability(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel()
			chaos(t, seed)
		})
	}
}

func chaos(t *testing.T, seed int64) {
	const nodes, clients, keys, runFor = 5, 6, 8, 8 * time.Second
	c := NewCluster(nodes, 4*time.Millisecond, 8<<10)
	defer c.Stop()
	stop := time.Now().Add(runFor)

	var (
		mu      sync.Mutex
		history []porcupine.Operation
		wg      sync.WaitGroup
	)
	for id := 0; id < clients; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed*100 + int64(id)))
			cl := c.Client()
			cl.RPCTimeout = 400 * time.Millisecond
			for n := 0; time.Now().Before(stop); n++ {
				in := op{key: fmt.Sprint("k", rng.Intn(keys))}
				out := ""
				call := time.Now().UnixNano()
				switch r := rng.Intn(10); {
				case r < 4:
					in.kind = "get"
					out, _, _ = cl.Get(in.key)
				case r < 9:
					in.kind, in.val = "put", fmt.Sprintf("%d-%d", id, n)
					_ = cl.Put(in.key, in.val)
				default:
					in.kind = "delete"
					_ = cl.Delete(in.key)
				}
				ret := time.Now().UnixNano()
				mu.Lock()
				history = append(history, porcupine.Operation{ClientId: id, Input: in, Output: out, Call: call, Return: ret})
				mu.Unlock()
				time.Sleep(time.Duration(rng.Intn(8)) * time.Millisecond)
			}
		}(id)
	}

	// At most a minority is faulty at once, so the cluster keeps making progress.
	rng := rand.New(rand.NewSource(seed))
	crashes, cuts := 0, 0
	for time.Now().Before(stop) {
		time.Sleep(time.Duration(300+rng.Intn(500)) * time.Millisecond)
		for i := 0; i < nodes; i++ {
			c.Restart(i)
			c.Isolate(i, false)
		}
		time.Sleep(time.Duration(rng.Intn(300)) * time.Millisecond)
		victims := rng.Perm(nodes)[:1+rng.Intn(2)]
		if l := c.Leader(); l >= 0 && rng.Intn(2) == 0 {
			victims[0] = l
		}
		for _, v := range victims {
			if rng.Intn(2) == 0 {
				c.Kill(v)
				crashes++
			} else {
				c.Isolate(v, true)
				cuts++
			}
		}
	}
	for i := 0; i < nodes; i++ {
		c.Restart(i)
		c.Isolate(i, false)
	}
	wg.Wait()

	switch porcupine.CheckOperationsTimeout(registerModel, history, 30*time.Second) {
	case porcupine.Illegal:
		t.Fatal("history is not linearizable")
	case porcupine.Unknown:
		t.Fatal("linearizability check timed out")
	}

	deadline := time.Now().Add(5 * time.Second)
	for !converged(c) {
		if time.Now().After(deadline) {
			t.Fatalf("replicas did not converge: %+v", c.Status(0))
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := c.Status(0)[0]
	if st.SnapshotIndex == 0 {
		t.Fatal("no log compaction happened, so the test did not cover snapshots")
	}
	t.Logf("%d operations, %d crashes, %d network cuts, term %d, compacted to %d of %d",
		len(history), crashes, cuts, st.Term, st.SnapshotIndex, st.LastLogIndex)
}

func converged(c *Cluster) bool {
	st := c.Status(0)
	for _, s := range st[1:] {
		if s.LastApplied != st[0].LastApplied || !reflect.DeepEqual(s.Store, st[0].Store) {
			return false
		}
	}
	return true
}
