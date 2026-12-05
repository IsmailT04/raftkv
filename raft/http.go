package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// HTTPTransport sends Raft RPCs as JSON over HTTP.
type HTTPTransport struct {
	Peers  map[string]string // peer ID -> base URL, e.g. http://10.0.0.2:9001
	Client *http.Client
}

func NewHTTPTransport(peers map[string]string) *HTTPTransport {
	// Keep enough idle connections per peer that concurrent RPCs reuse
	// them; the default of 2 makes busy leaders open (and time out on) new
	// TCP connections for every heartbeat.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 64
	return &HTTPTransport{Peers: peers, Client: &http.Client{Timeout: 2 * time.Second, Transport: tr}}
}

func (t *HTTPTransport) RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	var reply RequestVoteReply
	return &reply, t.post(ctx, peer, "/raft/vote", args, &reply)
}

func (t *HTTPTransport) AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	var reply AppendEntriesReply
	return &reply, t.post(ctx, peer, "/raft/append", args, &reply)
}

func (t *HTTPTransport) InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	var reply InstallSnapshotReply
	return &reply, t.post(ctx, peer, "/raft/snapshot", args, &reply)
}

func (t *HTTPTransport) post(ctx context.Context, peer, path string, in, out any) error {
	base, ok := t.Peers[peer]
	if !ok {
		return fmt.Errorf("raft: unknown peer %q", peer)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("raft: %s%s returned %s", peer, path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// RegisterHTTP mounts the RPC endpoints of h on mux.
func RegisterHTTP(mux *http.ServeMux, h Handler) {
	mux.HandleFunc("POST /raft/vote", func(w http.ResponseWriter, req *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(req.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply, err := h.RequestVote(&args)
		writeRPC(w, reply, err)
	})
	mux.HandleFunc("POST /raft/append", func(w http.ResponseWriter, req *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(req.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply, err := h.AppendEntries(&args)
		writeRPC(w, reply, err)
	})
	mux.HandleFunc("POST /raft/snapshot", func(w http.ResponseWriter, req *http.Request) {
		var args InstallSnapshotArgs
		if err := json.NewDecoder(req.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply, err := h.InstallSnapshot(&args)
		writeRPC(w, reply, err)
	})
}

func writeRPC(w http.ResponseWriter, reply any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(reply)
}
