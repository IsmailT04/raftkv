package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ismailt04/raftkv/lincheck"
)

// TestLinearizableUnderChaos records every client operation (call time,
// return time, input, output) while a nemesis crashes leaders, partitions
// the network and drops packets, then checks the whole history with the
// linearizability checker. Unlike the counter test, this catches any
// anomaly: stale reads, lost or duplicated writes, CAS races, reads that go
// back in time.
func TestLinearizableUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	timings := Fast
	timings.SnapshotEvery = 16 // compact often, so snapshots are part of the test
	c, err := New(5, timings)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	waitLeader(t, c)

	type kvOp = lincheck.Operation[lincheck.KVInput, lincheck.KVOutput]
	var (
		mu      sync.Mutex
		history []kvOp
	)
	start := time.Now()
	now := func() int64 { return time.Since(start).Nanoseconds() }
	keys := []string{"a", "b", "c"}
	stop := make(chan struct{})
	var wg sync.WaitGroup

	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cl := c.NewClient(fmt.Sprintf("client-%d", w))
			rng := rand.New(rand.NewSource(int64(w)))
			val := func() string { return fmt.Sprint(rng.Intn(4)) }
			for {
				select {
				case <-stop:
					return
				default:
				}
				in := lincheck.KVInput{Key: keys[rng.Intn(len(keys))]}
				switch rng.Intn(10) {
				case 0, 1, 2, 3:
					in.Op = "get"
				case 4, 5, 6:
					in.Op, in.Value = "put", val()
				case 7, 8:
					in.Op, in.Value = "cas", val()
					if rng.Intn(4) > 0 {
						e := val()
						in.Expected = &e
					}
				default:
					in.Op = "delete"
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				call := now()
				r := cl.Do(ctx, OpRequest{Op: in.Op, Key: in.Key, Value: in.Value, Expected: in.Expected})
				ret := now()
				cancel()

				out := lincheck.KVOutput{OK: r.OK, Found: r.Found, Value: r.Value}
				if r.Error != "" {
					if in.Op == "get" {
						continue // a failed read observed nothing
					}
					// The write may or may not have happened.
					out, ret = lincheck.KVOutput{Unknown: true}, lincheck.Unknown
				}
				mu.Lock()
				history = append(history, kvOp{ClientID: w, Input: in, Output: out, Call: call, Return: ret})
				mu.Unlock()
			}
		}(w)
	}

	// Nemesis.
	rng := rand.New(rand.NewSource(7))
	c.SetDropRate(0.03)
	// Each fault is held for longer than an election takes, so that a new
	// leader really is elected while the old one is still cut off.
	for round := 0; round < 12; round++ {
		time.Sleep(time.Duration(700+rng.Intn(500)) * time.Millisecond)
		ids := c.IDs()
		switch rng.Intn(6) {
		case 0:
			if l := c.View(0).LeaderID; l != "" {
				_ = c.Crash(l)
			}
		case 1:
			for _, id := range ids {
				_ = c.Restart(id)
			}
		case 2:
			rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			k := 1 + rng.Intn(2)
			c.Partition(ids[:k], ids[k:])
		case 3, 4:
			// The most dangerous case for reads: the leader is cut off with
			// a minority while the majority elects a new one and accepts
			// writes. Without ReadIndex the old leader would serve stale data.
			if l := c.View(0).LeaderID; l != "" {
				minority := []string{l}
				var majority []string
				for _, id := range ids {
					if id == l {
						continue
					}
					if len(minority) < 2 {
						minority = append(minority, id)
					} else {
						majority = append(majority, id)
					}
				}
				c.Partition(minority, majority)
			}
		default:
			c.Heal()
		}
	}
	c.SetDropRate(0)
	c.Heal()
	for _, id := range c.IDs() {
		_ = c.Restart(id)
	}
	close(stop)
	wg.Wait()

	var writes, unknown, reads int
	for _, op := range history {
		switch {
		case op.Output.Unknown:
			unknown++
		case op.Input.Op == "get":
			reads++
		default:
			writes++
		}
	}
	if reads < 50 || writes < 50 {
		t.Fatalf("too little traffic to be meaningful: %d reads, %d writes", reads, writes)
	}
	checkStart := time.Now()
	res := lincheck.Check(lincheck.KVModel, history)
	t.Logf("%d operations (%d reads, %d acknowledged writes, %d unknown) on %d keys; checked in %v",
		len(history), reads, writes, unknown, res.Parts, time.Since(checkStart).Round(time.Millisecond))
	if !res.OK {
		t.Fatalf("history is NOT linearizable; operations on the failing key:\n%s", strings.Join(res.Failed, "\n"))
	}
}
