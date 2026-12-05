package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ismailt04/raftkv/raft"
)

// runBench starts a real cluster inside this process (every node has its
// own HTTP listener on loopback and its own data directory, and Raft RPCs
// go over HTTP) and measures client requests through the KV HTTP API.
func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	sizes := fs.String("n", "3,5", "comma-separated cluster sizes")
	clientsFlag := fs.String("clients", "1,8,32", "comma-separated numbers of concurrent clients")
	dur := fs.Duration("duration", 4*time.Second, "how long each measurement runs")
	valueSize := fs.Int("value", 100, "value size in bytes")
	keys := fs.Int("keys", 1000, "number of distinct keys")
	disk := fs.Bool("disk", true, "persist to disk with fsync (false: in-memory persister)")
	snapEvery := fs.Uint64("snapshot-every", 1000, "snapshot every N applied entries")
	must(fs.Parse(args))

	fmt.Printf("raftkv bench · %s/%s · %d CPUs · %s · value %d B · %v per run · persistence: %s\n\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version(), *valueSize, *dur, map[bool]string{true: "disk + fsync", false: "memory"}[*disk])
	fmt.Println("| nodes | op | clients | ops/s | p50 | p90 | p99 | max |")
	fmt.Println("|---:|---|---:|---:|---:|---:|---:|---:|")
	for _, n := range parseInts(*sizes) {
		b, err := newBenchCluster(n, *disk, *snapEvery)
		must(err)
		value := strings.Repeat("x", *valueSize)
		// Preload so reads hit existing keys.
		var wg sync.WaitGroup
		for w := 0; w < 32; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := w; i < *keys; i += 32 {
					must(b.put(fmt.Sprintf("k%d", i), value))
				}
			}(w)
		}
		wg.Wait()
		for _, op := range []string{"put", "get", "cas"} {
			for _, c := range parseInts(*clientsFlag) {
				r := b.run(op, c, *dur, *keys, value)
				fmt.Printf("| %d | %s | %d | %.0f | %s | %s | %s | %s |\n", n, op, c, r.throughput,
					ms(r.p(0.50)), ms(r.p(0.90)), ms(r.p(0.99)), ms(r.max()))
			}
		}
		b.stop()
	}
}

type benchCluster struct {
	nodes  []*nodeServer
	srvs   []*http.Server
	urls   map[string]string
	dir    string
	client *http.Client
	leader string
}

func newBenchCluster(n int, disk bool, snapEvery uint64) (*benchCluster, error) {
	b := &benchCluster{urls: map[string]string{}, client: &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 512, MaxConnsPerHost: 512},
	}}
	var lns []net.Listener
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		lns = append(lns, ln)
		b.urls[fmt.Sprintf("n%d", i)] = "http://" + ln.Addr().String()
	}
	dir, err := os.MkdirTemp("", "raftkv-bench-*")
	if err != nil {
		return nil, err
	}
	b.dir = dir
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		var p raft.Persister = raft.NewMemPersister()
		if disk {
			fp, err := raft.NewFilePersister(filepath.Join(dir, id))
			if err != nil {
				return nil, err
			}
			p = fp
		}
		nd, err := startNode(nodeOptions{ID: id, Addrs: b.urls, Persister: p, SnapshotEvery: snapEvery})
		if err != nil {
			return nil, err
		}
		srv := &http.Server{Handler: nd.mux}
		go srv.Serve(lns[i-1])
		b.nodes = append(b.nodes, nd)
		b.srvs = append(b.srvs, srv)
	}
	deadline := time.Now().Add(10 * time.Second)
	for b.leader == "" && time.Now().Before(deadline) {
		for _, nd := range b.nodes {
			if _, isLeader, _ := nd.raft.State(); isLeader {
				b.leader = b.urls[nd.id]
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if b.leader == "" {
		return nil, fmt.Errorf("no leader elected")
	}
	return b, nil
}

func (b *benchCluster) stop() {
	for i, nd := range b.nodes {
		b.srvs[i].Close()
		nd.stop()
	}
	os.RemoveAll(b.dir)
}

func (b *benchCluster) do(req *http.Request) error {
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusConflict && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("%s %s: %s %s", req.Method, req.URL.Path, resp.Status, bytes.TrimSpace(body))
	}
	return nil
}

func (b *benchCluster) put(key, value string) error {
	req, _ := http.NewRequest(http.MethodPut, b.leader+"/kv/"+key, strings.NewReader(value))
	return b.do(req)
}

type benchResult struct {
	lat        []time.Duration
	throughput float64
}

func (r benchResult) p(q float64) time.Duration {
	if len(r.lat) == 0 {
		return 0
	}
	return r.lat[int(q*float64(len(r.lat)-1))]
}

func (r benchResult) max() time.Duration {
	if len(r.lat) == 0 {
		return 0
	}
	return r.lat[len(r.lat)-1]
}

// run drives the leader with `clients` concurrent closed-loop clients.
func (b *benchCluster) run(op string, clients int, d time.Duration, keys int, value string) benchResult {
	var mu sync.Mutex
	var all []time.Duration
	var errs int
	var firstErr error
	end := time.Now().Add(d)
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(c)))
			var lat []time.Duration
			for time.Now().Before(end) {
				key := "k" + strconv.Itoa(rng.Intn(keys))
				var req *http.Request
				switch op {
				case "put":
					req, _ = http.NewRequest(http.MethodPut, b.leader+"/kv/"+key, strings.NewReader(value))
				case "get":
					req, _ = http.NewRequest(http.MethodGet, b.leader+"/kv/"+key, nil)
				case "cas":
					body, _ := json.Marshal(map[string]any{"expected": value, "value": value})
					req, _ = http.NewRequest(http.MethodPost, b.leader+"/kv/"+key+"/cas", bytes.NewReader(body))
				}
				start := time.Now()
				if err := b.do(req); err != nil {
					mu.Lock()
					errs++
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					continue
				}
				lat = append(lat, time.Since(start))
			}
			mu.Lock()
			all = append(all, lat...)
			mu.Unlock()
		}(c)
	}
	wg.Wait()
	if errs > 0 {
		log.Printf("%s with %d clients: %d errors (first: %v)", op, clients, errs, firstErr)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	return benchResult{lat: all, throughput: float64(len(all)) / d.Seconds()}
}

func parseInts(s string) []int {
	var out []int
	for _, f := range strings.Split(s, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(f)); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

func ms(d time.Duration) string {
	return fmt.Sprintf("%.2f ms", float64(d.Microseconds())/1000)
}
