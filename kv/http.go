package kv

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/HarkeZ12/raft-kv/raft"
)

// Reply is the JSON body of every /kv response.
type Reply struct {
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	Found bool   `json:"found"`
	Index int    `json:"index,omitempty"` // log entry the operation was committed at
	Error string `json:"error,omitempty"`
}

// StatusReply is the JSON body of /status.
type StatusReply struct {
	ID          int    `json:"id"`
	State       string `json:"state"`
	Term        int    `json:"term"`
	Leader      int    `json:"leader"`
	LastIndex   int    `json:"lastIndex"`
	CommitIndex int    `json:"commitIndex"`
	Keys        int    `json:"keys"`
}

const requestTimeout = 3 * time.Second

type server struct {
	id       int
	store    *Store
	node     *raft.Node
	apiAddrs map[int]string // every node's HTTP address, to redirect to the leader
}

// NewHandler serves the client API of one node:
//
//	GET    /kv/{key}   read a value
//	PUT    /kv/{key}   set a value (request body is the value)
//	DELETE /kv/{key}   delete a key
//	GET    /status     this node's Raft state
//
// A node that is not the leader answers 307 with the leader's address.
func NewHandler(id int, store *Store, node *raft.Node, apiAddrs map[int]string) http.Handler {
	s := &server{id: id, store: store, node: node, apiAddrs: apiAddrs}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		s.do(w, r, Op{Kind: "get", Key: r.PathValue("key")})
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		value, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			s.reply(w, http.StatusBadRequest, Reply{Error: err.Error()})
			return
		}
		s.do(w, r, Op{Kind: "set", Key: r.PathValue("key"), Value: string(value)})
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		s.do(w, r, Op{Kind: "delete", Key: r.PathValue("key")})
	})
	mux.HandleFunc("GET /status", s.status)
	return mux
}

func (s *server) do(w http.ResponseWriter, r *http.Request, op Op) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	res, err := s.store.Do(ctx, op)
	switch {
	case errors.Is(err, ErrNotLeader):
		s.redirectToLeader(w, r)
	case err != nil:
		s.reply(w, http.StatusServiceUnavailable, Reply{Key: op.Key, Error: err.Error()})
	case op.Kind == "get" && !res.Found:
		s.reply(w, http.StatusNotFound, Reply{Key: op.Key, Index: res.Index, Error: "not found"})
	default:
		s.reply(w, http.StatusOK, Reply{Key: op.Key, Value: res.Value, Found: res.Found, Index: res.Index})
	}
}

func (s *server) redirectToLeader(w http.ResponseWriter, r *http.Request) {
	leader := s.node.Status().LeaderID
	addr, ok := s.apiAddrs[leader]
	if leader == -1 || leader == s.id || !ok {
		s.reply(w, http.StatusServiceUnavailable, Reply{Error: "no leader right now, try again"})
		return
	}
	w.Header().Set("X-Raft-Node", strconv.Itoa(s.id))
	http.Redirect(w, r, "http://"+addr+r.URL.RequestURI(), http.StatusTemporaryRedirect)
}

func (s *server) status(w http.ResponseWriter, r *http.Request) {
	st := s.node.Status()
	writeJSON(w, s.id, http.StatusOK, StatusReply{
		ID: st.ID, State: st.State.String(), Term: st.Term, Leader: st.LeaderID,
		LastIndex: st.LastIndex, CommitIndex: st.CommitIndex, Keys: s.store.Len(),
	})
}

func (s *server) reply(w http.ResponseWriter, code int, body Reply) {
	writeJSON(w, s.id, code, body)
}

func writeJSON(w http.ResponseWriter, nodeID, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Raft-Node", strconv.Itoa(nodeID)) // which node answered
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
}
