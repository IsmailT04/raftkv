//go:build js && wasm

// Command wasm runs the whole demo cluster inside the browser, so the
// visualizer can be hosted on a static site (e.g. GitHub Pages).
// It exposes a global `raftkvWasm` object; web/app.js uses it when present.
package main

import (
	"context"
	"encoding/json"
	"sync"
	"syscall/js"
	"time"

	"github.com/ismailt04/raftkv/cluster"
)

var (
	mu sync.Mutex
	c  *cluster.Cluster
)

func current() *cluster.Cluster {
	mu.Lock()
	defer mu.Unlock()
	return c
}

func timings(speed string) cluster.Timings {
	if speed == "fast" {
		return cluster.Fast
	}
	return cluster.Visual
}

func toJS(v any) js.Value {
	b, _ := json.Marshal(v)
	return js.ValueOf(string(b))
}

func errJS(err error) js.Value {
	if err != nil {
		return toJS(map[string]string{"error": err.Error()})
	}
	return toJS(map[string]bool{"ok": true})
}

// promise runs f off the JS event loop and resolves with its JSON result.
func promise(f func() any) js.Value {
	return js.Global().Get("Promise").New(js.FuncOf(func(_ js.Value, args []js.Value) any {
		resolve := args[0]
		go func() { resolve.Invoke(toJS(f())) }()
		return nil
	}))
}

func main() {
	var err error
	c, err = cluster.New(5, cluster.Visual)
	if err != nil {
		panic(err)
	}
	api := map[string]any{
		"view": js.FuncOf(func(_ js.Value, a []js.Value) any {
			tail := 24
			if len(a) > 0 {
				tail = a[0].Int()
			}
			return toJS(current().View(tail))
		}),
		"events": js.FuncOf(func(_ js.Value, a []js.Value) any {
			ev := current().Events(uint64(a[0].Float()))
			if ev == nil {
				return js.ValueOf("[]")
			}
			return toJS(ev)
		}),
		"crash":   js.FuncOf(func(_ js.Value, a []js.Value) any { return errJS(current().Crash(a[0].String())) }),
		"restart": js.FuncOf(func(_ js.Value, a []js.Value) any { return errJS(current().Restart(a[0].String())) }),
		"partition": js.FuncOf(func(_ js.Value, a []js.Value) any {
			var groups [][]string
			if err := json.Unmarshal([]byte(a[0].String()), &groups); err != nil {
				return errJS(err)
			}
			current().Partition(groups...)
			return errJS(nil)
		}),
		"heal":     js.FuncOf(func(_ js.Value, _ []js.Value) any { current().Heal(); return errJS(nil) }),
		"dropRate": js.FuncOf(func(_ js.Value, a []js.Value) any { current().SetDropRate(a[0].Float()); return errJS(nil) }),
		"op": js.FuncOf(func(_ js.Value, a []js.Value) any {
			var op cluster.OpRequest
			if err := json.Unmarshal([]byte(a[0].String()), &op); err != nil {
				return promise(func() any { return map[string]string{"error": err.Error()} })
			}
			return promise(func() any {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				return current().Do(ctx, op)
			})
		}),
		"reset": js.FuncOf(func(_ js.Value, a []js.Value) any {
			n, speed := a[0].Int(), a[1].String()
			return promise(func() any {
				nc, err := cluster.New(n, timings(speed))
				if err != nil {
					return map[string]string{"error": err.Error()}
				}
				mu.Lock()
				old := c
				c = nc
				mu.Unlock()
				go old.Stop()
				return map[string]bool{"ok": true}
			})
		}),
	}
	js.Global().Set("raftkvWasm", js.ValueOf(api))
	js.Global().Call("dispatchEvent", js.Global().Get("Event").New("raftkv-ready"))
	select {}
}
