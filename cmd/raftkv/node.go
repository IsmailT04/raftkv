package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ismailt04/raftkv/kv"
	"github.com/ismailt04/raftkv/raft"
)

const forwardedHeader = "X-Raftkv-Forwarded"

type nodeServer struct {
	id    string
	raft  *raft.Raft
	store *kv.Store
	addrs map[string]string // every member's base URL, including self
	mux   *http.ServeMux
	stop  func()
}

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	id := fs.String("id", "", "this node's ID (e.g. n1)")
	addr := fs.String("addr", ":9001", "listen address")
	self := fs.String("advertise", "", "this node's base URL as peers reach it (default http://localhost<addr>)")
	peersFlag := fs.String("peers", "", "comma-separated id=url list of the other members")
	dataDir := fs.String("data", "./data", "directory for persistent Raft state")
	verbose := fs.Bool("v", false, "log Raft events")
	snapEvery := fs.Uint64("snapshot-every", 1000, "snapshot the state machine every N applied entries (0 = never)")
	must(fs.Parse(args))
	if *id == "" {
		log.Fatal("-id is required")
	}

	peers := map[string]string{}
	var peerIDs []string
	for _, p := range strings.Split(*peersFlag, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			log.Fatalf("bad peer %q, want id=url", p)
		}
		peers[k] = strings.TrimRight(v, "/")
		peerIDs = append(peerIDs, k)
	}
	if *self == "" {
		host := *addr
		if strings.HasPrefix(host, ":") {
			host = "localhost" + host
		}
		*self = "http://" + host
	}
	addrs := map[string]string{*id: *self}
	for k, v := range peers {
		addrs[k] = v
	}

	persister, err := raft.NewFilePersister(filepath.Join(*dataDir, *id))
	must(err)
	var logf func(string, ...any)
	if *verbose {
		logf = log.Printf
	}
	nd, err := startNode(nodeOptions{ID: *id, Addrs: addrs, Persister: persister, SnapshotEvery: *snapEvery, Logf: logf})
	must(err)

	srv := &http.Server{Addr: *addr, Handler: nd.mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("node %s listening on %s (peers: %v)", *id, *addr, peerIDs)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("shutting down %s", *id)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	nd.stop()
}

type nodeOptions struct {
	ID            string
	Addrs         map[string]string // every member's base URL, including this node's
	Persister     raft.Persister
	SnapshotEvery uint64
	Logf          func(string, ...any)
}

// startNode starts the Raft node and KV store and returns the HTTP handler
// for both the Raft RPCs and the client API. Call stop to shut it down.
func startNode(o nodeOptions) (*nodeServer, error) {
	peers := map[string]string{}
	var peerIDs []string
	for id, url := range o.Addrs {
		if id != o.ID {
			peers[id] = url
			peerIDs = append(peerIDs, id)
		}
	}
	applyCh := make(chan raft.ApplyMsg, 256)
	r, err := raft.New(raft.Config{
		ID:          o.ID,
		Peers:       peerIDs,
		Transport:   raft.NewHTTPTransport(peers),
		Persister:   o.Persister,
		ApplyCh:     applyCh,
		PreVote:     true,
		CheckQuorum: true,
		Logf:        o.Logf,
	})
	if err != nil {
		return nil, err
	}
	store := kv.New(kv.Options{SnapshotEvery: o.SnapshotEvery})
	store.Attach(r)
	done := make(chan struct{})
	go store.Run(applyCh, done)

	s := &nodeServer{id: o.ID, raft: r, store: store, addrs: o.Addrs}
	s.stop = func() { r.Stop(); close(done) }
	mux := http.NewServeMux()
	raft.RegisterHTTP(mux, r)
	mux.HandleFunc("GET /status", s.status)
	mux.HandleFunc("GET /kv", s.list)
	mux.HandleFunc("GET /kv/{key}", s.get)
	mux.HandleFunc("PUT /kv/{key}", buffered(s.put))
	mux.HandleFunc("DELETE /kv/{key}", s.del)
	mux.HandleFunc("POST /kv/{key}/cas", buffered(s.cas))
	s.mux = mux
	return s, nil
}

func (s *nodeServer) status(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.raft.Status(20))
}

func (s *nodeServer) list(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := reqCtx(req)
	defer cancel()
	snap, err := s.store.Snapshot(ctx)
	if s.handleErr(w, req, err) {
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *nodeServer) get(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := reqCtx(req)
	defer cancel()
	v, idx, err := s.store.Get(ctx, req.PathValue("key"))
	if errors.Is(err, kv.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not found", "readIndex": idx})
		return
	}
	if s.handleErr(w, req, err) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": req.PathValue("key"), "value": v, "readIndex": idx, "servedBy": s.id})
}

func (s *nodeServer) put(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(io.LimitReader(req.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ctx, cancel := reqCtx(req)
	defer cancel()
	res, err := s.store.Submit(ctx, withSession(req, kv.Command{Op: kv.OpPut, Key: req.PathValue("key"), Value: string(body)}))
	if s.handleErr(w, req, err) {
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *nodeServer) del(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := reqCtx(req)
	defer cancel()
	res, err := s.store.Submit(ctx, withSession(req, kv.Command{Op: kv.OpDelete, Key: req.PathValue("key")}))
	if s.handleErr(w, req, err) {
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *nodeServer) cas(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Expected *string `json:"expected"`
		Value    string  `json:"value"`
	}
	if err := json.NewDecoder(io.LimitReader(req.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ctx, cancel := reqCtx(req)
	defer cancel()
	res, err := s.store.Submit(ctx, withSession(req, kv.Command{Op: kv.OpCAS, Key: req.PathValue("key"), Expected: body.Expected, Value: body.Value}))
	if s.handleErr(w, req, err) {
		return
	}
	code := http.StatusOK
	if !res.OK {
		code = http.StatusConflict
	}
	writeJSON(w, code, res)
}

// withSession attaches the optional client session from the Raftkv-Client
// and Raftkv-Seq headers. A client that sends them can retry a write after a
// timeout without risk of applying it twice.
func withSession(req *http.Request, cmd kv.Command) kv.Command {
	if id := req.Header.Get("Raftkv-Client"); id != "" {
		if seq, err := strconv.ParseUint(req.Header.Get("Raftkv-Seq"), 10, 64); err == nil {
			cmd.ClientID, cmd.Seq = id, seq
		}
	}
	return cmd
}

// handleErr writes an error response, transparently forwarding to the leader
// when this node is a follower. It returns true if a response was written.
func (s *nodeServer) handleErr(w http.ResponseWriter, req *http.Request, err error) bool {
	if err == nil {
		return false
	}
	var nl *kv.NotLeaderError
	if errors.As(err, &nl) {
		target, ok := s.addrs[nl.LeaderID]
		if ok && req.Header.Get(forwardedHeader) == "" {
			s.forward(w, req, target)
			return true
		}
		writeJSON(w, http.StatusMisdirectedRequest, map[string]string{"error": err.Error(), "leader": nl.LeaderID, "leaderAddr": target})
		return true
	}
	code := http.StatusServiceUnavailable
	if errors.Is(err, context.DeadlineExceeded) {
		code = http.StatusGatewayTimeout
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
	return true
}

// forward proxies the request to the leader. The body was already consumed
// for PUT/CAS, so it is replayed from the copy saved by buffered().
func (s *nodeServer) forward(w http.ResponseWriter, req *http.Request, leader string) {
	u, err := url.Parse(leader)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	req.Header.Set(forwardedHeader, s.id)
	if b, ok := req.Context().Value(bodyKey{}).([]byte); ok {
		req.Body = io.NopCloser(strings.NewReader(string(b)))
		req.ContentLength = int64(len(b))
	}
	proxy.ServeHTTP(w, req)
}

type bodyKey struct{}

// buffered keeps a copy of the request body so the request can be forwarded.
func buffered(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		b, err := io.ReadAll(io.LimitReader(req.Body, 1<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		req = req.WithContext(context.WithValue(req.Context(), bodyKey{}, b))
		req.Body = io.NopCloser(strings.NewReader(string(b)))
		h(w, req)
	}
}

// reqCtx bounds every request.
func reqCtx(req *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(req.Context(), 3*time.Second)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
