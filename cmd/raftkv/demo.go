package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/ismailt04/raftkv/cluster"
	"github.com/ismailt04/raftkv/web"
)

type demo struct {
	mu sync.Mutex
	c  *cluster.Cluster
}

func (d *demo) cluster() *cluster.Cluster {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.c
}

func timingsFor(speed string) cluster.Timings {
	if speed == "fast" {
		return cluster.Fast
	}
	return cluster.Visual
}

func runDemo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	n := fs.Int("n", 5, "cluster size")
	addr := fs.String("addr", ":8080", "listen address")
	speed := fs.String("speed", "visual", "visual | fast")
	must(fs.Parse(args))

	c, err := cluster.New(*n, timingsFor(*speed))
	must(err)
	d := &demo{c: c}

	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(web.FS))
	mux.HandleFunc("GET /api/view", func(w http.ResponseWriter, r *http.Request) {
		tail, _ := strconv.Atoi(r.URL.Query().Get("tail"))
		if tail <= 0 {
			tail = 24
		}
		writeJSON(w, http.StatusOK, d.cluster().View(tail))
	})
	mux.HandleFunc("GET /api/events", func(w http.ResponseWriter, r *http.Request) {
		since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
		ev := d.cluster().Events(since)
		if ev == nil {
			writeJSON(w, http.StatusOK, []any{})
			return
		}
		writeJSON(w, http.StatusOK, ev)
	})
	mux.HandleFunc("POST /api/nodes/{id}/crash", func(w http.ResponseWriter, r *http.Request) {
		replyErr(w, d.cluster().Crash(r.PathValue("id")))
	})
	mux.HandleFunc("POST /api/nodes/{id}/restart", func(w http.ResponseWriter, r *http.Request) {
		replyErr(w, d.cluster().Restart(r.PathValue("id")))
	})
	mux.HandleFunc("POST /api/partition", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Groups [][]string `json:"groups"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			replyErr(w, err)
			return
		}
		d.cluster().Partition(body.Groups...)
		replyErr(w, nil)
	})
	mux.HandleFunc("POST /api/heal", func(w http.ResponseWriter, r *http.Request) {
		d.cluster().Heal()
		replyErr(w, nil)
	})
	mux.HandleFunc("POST /api/droprate", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			P float64 `json:"p"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			replyErr(w, err)
			return
		}
		if body.P < 0 || body.P > 1 {
			replyErr(w, errors.New("p must be in [0,1]"))
			return
		}
		d.cluster().SetDropRate(body.P)
		replyErr(w, nil)
	})
	mux.HandleFunc("POST /api/op", func(w http.ResponseWriter, r *http.Request) {
		var op cluster.OpRequest
		if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
			replyErr(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		writeJSON(w, http.StatusOK, d.cluster().Do(ctx, op))
	})
	mux.HandleFunc("POST /api/reset", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			N     int    `json:"n"`
			Speed string `json:"speed"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			replyErr(w, err)
			return
		}
		nc, err := cluster.New(body.N, timingsFor(body.Speed))
		if err != nil {
			replyErr(w, err)
			return
		}
		d.mu.Lock()
		old := d.c
		d.c = nc
		d.mu.Unlock()
		go old.Stop()
		replyErr(w, nil)
	})

	log.Printf("raftkv demo: %d nodes, %s speed — open http://localhost%s", *n, *speed, *addr)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func replyErr(w http.ResponseWriter, err error) {
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
