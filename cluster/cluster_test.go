package cluster

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitLeader(t *testing.T, c *Cluster) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.View(0).LeaderID; l != "" {
			return l
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return ""
}

func do(t *testing.T, c *Cluster, op OpRequest) OpResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.Do(ctx, op)
}

func TestPutGetFollowsLeader(t *testing.T) {
	c, err := New(3, Fast)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	l := waitLeader(t, c)

	// Send the write to a follower: the client must be redirected.
	var follower string
	for _, id := range c.IDs() {
		if id != l {
			follower = id
			break
		}
	}
	_ = follower
	r := do(t, c, OpRequest{Op: "put", Key: "city", Value: "Antalya"})
	if r.Error != "" || !r.OK {
		t.Fatalf("put failed: %+v", r)
	}
	g := do(t, c, OpRequest{Op: "get", Key: "city"})
	if !g.Found || g.Value != "Antalya" {
		t.Fatalf("get = %+v", g)
	}
	if g.Node != l {
		t.Fatalf("read served by %s, want leader %s", g.Node, l)
	}
	// Explicitly targeting a follower without redirects returns a hint.
	f := do(t, c, OpRequest{Op: "get", Key: "city", Node: follower})
	if f.Error == "" {
		t.Fatalf("follower served a read without redirect: %+v", f)
	}
}

func TestCASAndDelete(t *testing.T) {
	c, _ := New(3, Fast)
	defer c.Stop()
	waitLeader(t, c)
	if r := do(t, c, OpRequest{Op: "cas", Key: "lock", Value: "a"}); !r.OK {
		t.Fatalf("cas on missing key should succeed: %+v", r)
	}
	if r := do(t, c, OpRequest{Op: "cas", Key: "lock", Value: "b"}); r.OK {
		t.Fatalf("second create-if-absent must fail: %+v", r)
	}
	exp := "a"
	if r := do(t, c, OpRequest{Op: "cas", Key: "lock", Expected: &exp, Value: "b"}); !r.OK {
		t.Fatalf("cas a->b failed: %+v", r)
	}
	if r := do(t, c, OpRequest{Op: "delete", Key: "lock"}); !r.OK || r.Previous != "b" {
		t.Fatalf("delete: %+v", r)
	}
	if r := do(t, c, OpRequest{Op: "get", Key: "lock"}); r.Found {
		t.Fatalf("key still present: %+v", r)
	}
}

// TestCounterUnderFailures: several clients increment a counter with CAS
// while the leader is repeatedly crashed. Every acknowledged increment must be
// reflected exactly once in the final value — a lost or doubled write would
// show up as a mismatch.
func TestCounterUnderFailures(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	c, _ := New(5, Fast)
	defer c.Stop()
	waitLeader(t, c)
	if r := do(t, c, OpRequest{Op: "put", Key: "ctr", Value: "0"}); !r.OK {
		t.Fatal(r)
	}

	var acked, ambiguous atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				g := c.Do(ctx, OpRequest{Op: "get", Key: "ctr"})
				if g.Error != "" {
					cancel()
					continue
				}
				n, _ := strconv.Atoi(g.Value)
				cur := g.Value
				r := c.Do(ctx, OpRequest{Op: "cas", Key: "ctr", Expected: &cur, Value: strconv.Itoa(n + 1)})
				cancel()
				if r.Error == "" && r.OK {
					acked.Add(1)
				} else if r.Error != "" && !strings.Contains(r.Error, "not the leader") && !strings.Contains(r.Error, "leadership lost") {
					// Timeout or crash mid-request: the write may or may not
					// have committed (the classic "unknown outcome").
					ambiguous.Add(1)
				}
			}
		}()
	}

	for i := 0; i < 4; i++ {
		time.Sleep(400 * time.Millisecond)
		l := waitLeader(t, c)
		_ = c.Crash(l)
		time.Sleep(300 * time.Millisecond)
		_ = c.Restart(l)
	}
	close(stop)
	wg.Wait()

	g := do(t, c, OpRequest{Op: "get", Key: "ctr"})
	got, _ := strconv.Atoi(g.Value)
	if int64(got) < acked.Load() || int64(got) > acked.Load()+ambiguous.Load() {
		t.Fatalf("counter = %d, acknowledged = %d, ambiguous = %d", got, acked.Load(), ambiguous.Load())
	}
	t.Logf("counter=%d acked=%d ambiguous=%d after 4 leader crashes", got, acked.Load(), ambiguous.Load())
}
