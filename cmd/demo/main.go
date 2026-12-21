//go:build js && wasm

// Command demo runs a five-node cluster inside a web page.
package main

import (
	"encoding/json"
	"syscall/js"
	"time"

	"github.com/rahul-challa/Raft-KV-Store/internal/kvserver"
	"github.com/rahul-challa/Raft-KV-Store/internal/raft"
	"github.com/rahul-challa/Raft-KV-Store/internal/sim"
)

type entryView struct {
	Index int64  `json:"index"`
	Term  int64  `json:"term"`
	Text  string `json:"text"`
}

type nodeView struct {
	Role     string            `json:"role"`
	Up       bool              `json:"up"`
	Isolated bool              `json:"isolated"`
	Term     int64             `json:"term"`
	Commit   int64             `json:"commit"`
	Last     int64             `json:"last"`
	Snapshot int64             `json:"snapshot"`
	Log      []entryView       `json:"log"`
	Store    map[string]string `json:"store"`
}

func main() {
	c := sim.NewCluster(5, 4*time.Millisecond, 4<<10)
	roles := map[raft.RaftState]string{raft.Follower: "follower", raft.Candidate: "candidate", raft.Leader: "leader"}

	// request runs a client operation and passes (error, value, found, ms) to a callback.
	request := func(run func(cl *kvserver.Client, args []js.Value) (string, bool, error)) js.Func {
		return js.FuncOf(func(_ js.Value, args []js.Value) any {
			go func() {
				cl := c.Client()
				cl.RPCTimeout, cl.Timeout = 700*time.Millisecond, 3*time.Second
				start := time.Now()
				v, found, err := run(cl, args)
				msg := ""
				if err != nil {
					msg = err.Error()
				}
				args[len(args)-1].Invoke(msg, v, found, time.Since(start).Milliseconds())
			}()
			return nil
		})
	}

	js.Global().Set("raft", map[string]any{
		"status": js.FuncOf(func(js.Value, []js.Value) any {
			var out []nodeView
			for _, s := range c.Status(5) {
				n := nodeView{Role: roles[s.State], Up: s.Up, Isolated: s.Isolated, Term: s.Term, Commit: s.CommitIndex,
					Last: s.LastLogIndex, Snapshot: s.SnapshotIndex, Store: s.Store, Log: []entryView{}}
				for _, e := range s.Tail {
					n.Log = append(n.Log, entryView{e.Index, e.Term, kvserver.Describe(e.Command)})
				}
				out = append(out, n)
			}
			b, _ := json.Marshal(out)
			return string(b)
		}),
		"kill":    js.FuncOf(func(_ js.Value, a []js.Value) any { c.Kill(a[0].Int()); return nil }),
		"restart": js.FuncOf(func(_ js.Value, a []js.Value) any { c.Restart(a[0].Int()); return nil }),
		"isolate": js.FuncOf(func(_ js.Value, a []js.Value) any { c.Isolate(a[0].Int(), a[1].Bool()); return nil }),
		"put": request(func(cl *kvserver.Client, a []js.Value) (string, bool, error) {
			return "", false, cl.Put(a[0].String(), a[1].String())
		}),
		"get": request(func(cl *kvserver.Client, a []js.Value) (string, bool, error) { return cl.Get(a[0].String()) }),
		"del": request(func(cl *kvserver.Client, a []js.Value) (string, bool, error) {
			return "", false, cl.Delete(a[0].String())
		}),
	})
	js.Global().Call("raftReady")
	select {}
}
