package tests

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// kvModel defines the sequential specification for a KV store.
var kvModel = porcupine.Model{
	Init: func() interface{} { return map[string]string{} },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st := state.(map[string]string)
		in := input.(kvOp)
		out := output.(kvResult)
		next := copyMap(st)
		switch in.op {
		case "put":
			next[in.key] = in.val
			return out.err == "", next
		case "delete":
			delete(next, in.key)
			return out.err == "", next
		case "get":
			v, ok := st[in.key]
			if !ok {
				v = ""
			}
			return out.val == v && out.err == "", next
		}
		return false, state
	},
	Equal: func(s1, s2 interface{}) bool {
		m1 := s1.(map[string]string)
		m2 := s2.(map[string]string)
		if len(m1) != len(m2) {
			return false
		}
		for k, v := range m1 {
			if m2[k] != v {
				return false
			}
		}
		return true
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvOp)
		out := output.(kvResult)
		return fmt.Sprintf("%s(%q,%q) -> %q err=%q", in.op, in.key, in.val, out.val, out.err)
	},
}

type kvOp struct {
	op  string
	key string
	val string
}

type kvResult struct {
	val string
	err string
}

func copyMap(m map[string]string) map[string]string {
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func TestLinearizability(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	const numClients = 5
	const opsPerClient = 50

	var (
		mu  sync.Mutex
		ops []porcupine.Operation
		wg  sync.WaitGroup
	)

	keys := []string{"a", "b", "c", "d", "e"}

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			cl := c.client()
			for j := 0; j < opsPerClient; j++ {
				key := keys[j%len(keys)]
				val := fmt.Sprintf("v%d-%d", cid, j)
				callTime := time.Now().UnixNano()
				var in kvOp
				var out kvResult

				if j%3 == 0 {
					in = kvOp{op: "get", key: key}
					v, _, err := cl.Get(key)
					out.val = v
					if err != nil {
						out.err = err.Error()
					}
				} else {
					in = kvOp{op: "put", key: key, val: val}
					err := cl.Put(key, val)
					if err != nil {
						out.err = err.Error()
					}
				}
				retTime := time.Now().UnixNano()

				mu.Lock()
				ops = append(ops, porcupine.Operation{
					Input:  in,
					Output: out,
					Call:   callTime,
					Return: retTime,
				})
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	if ok := porcupine.CheckOperations(kvModel, ops); !ok {
		t.Fatal("history is not linearizable")
	}
}

// Same test but with a leader crash mid-flight.
func TestLinearizabilityUnderFaults(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	const numClients = 4
	const opsPerClient = 30

	var (
		mu  sync.Mutex
		ops []porcupine.Operation
		wg  sync.WaitGroup
	)

	keys := []string{"x", "y", "z"}

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			cl := c.client()
			for j := 0; j < opsPerClient; j++ {
				key := keys[j%len(keys)]
				val := fmt.Sprintf("f%d-%d", cid, j)
				callTime := time.Now().UnixNano()
				var in kvOp
				var out kvResult

				if j%4 == 0 {
					in = kvOp{op: "get", key: key}
					v, _, err := cl.Get(key)
					out.val = v
					if err != nil {
						out.err = err.Error()
					}
				} else {
					in = kvOp{op: "put", key: key, val: val}
					err := cl.Put(key, val)
					if err != nil {
						out.err = err.Error()
					}
				}
				retTime := time.Now().UnixNano()
				mu.Lock()
				ops = append(ops, porcupine.Operation{
					Input:  in,
					Output: out,
					Call:   callTime,
					Return: retTime,
				})
				mu.Unlock()
			}
		}(i)
	}

	// Kill the leader mid-flight.
	time.Sleep(100 * time.Millisecond)
	l := c.leader()
	if l >= 0 {
		c.kill(l)
	}

	wg.Wait()

	if ok := porcupine.CheckOperations(kvModel, ops); !ok {
		t.Fatal("history not linearizable after fault")
	}
}
