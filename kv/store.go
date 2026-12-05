// Package kv is a key-value store replicated with Raft.
//
// The store is a state machine: a map that changes only by applying
// committed log entries, in log order. Every node applies the same entries
// in the same order, so every node ends up with the same map.
package kv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"

	"github.com/HarkeZ12/raft-kv/raft"
)

var (
	ErrNotLeader = errors.New("this node is not the leader")
	ErrTimeout   = errors.New("timed out waiting for the cluster to commit")
)

// Op is one client operation, stored as JSON in a Raft log entry.
type Op struct {
	Kind  string `json:"op"` // "set", "get" or "delete"
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	ID    string `json:"id"` // lets the waiting request find its own result
}

// Result is what applying an Op produced.
type Result struct {
	Value string
	Found bool // get: the key exists; delete: the key existed
	Index int  // log entry the op was committed at
}

// Store is the replicated map on one node.
type Store struct {
	node *raft.Node

	mu      sync.Mutex
	data    map[string]string
	waiters map[string]chan Result // op ID -> request waiting for it
}

func NewStore() *Store {
	return &Store{data: make(map[string]string), waiters: make(map[string]chan Result)}
}

// Attach connects the store to its Raft node. Pass s.Apply as the node's
// Options.Apply when creating the node, then call Attach before Start.
func (s *Store) Attach(n *raft.Node) { s.node = n }

// Apply is called by Raft for every committed entry, in order.
// After a restart Raft replays the whole log, which rebuilds the map.
func (s *Store) Apply(m raft.ApplyMsg) {
	if m.Command == "" {
		return // a new leader's no-op
	}
	var op Op
	if err := json.Unmarshal([]byte(m.Command), &op); err != nil {
		return // not ours; nothing to do
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	res := Result{Index: m.Index}
	switch op.Kind {
	case "set":
		s.data[op.Key] = op.Value
		res.Value, res.Found = op.Value, true
	case "delete":
		_, res.Found = s.data[op.Key]
		delete(s.data, op.Key)
	case "get":
		res.Value, res.Found = s.data[op.Key]
	}
	// Only the node that received the request has a waiter for it.
	if ch, ok := s.waiters[op.ID]; ok {
		ch <- res
		delete(s.waiters, op.ID)
	}
}

// Do puts op in the Raft log and waits until it is committed and applied.
//
// Reads go through the log too. Answering a get straight from the local map
// could return stale data: a leader that was cut off from the others does not
// know it was replaced, and would happily answer with old values. Committing
// the read proves this node is still the leader at that point in the log.
// (Production systems get the same guarantee more cheaply, e.g. with Raft's
// ReadIndex, without writing reads to the log.)
func (s *Store) Do(ctx context.Context, op Op) (Result, error) {
	op.ID = newID()
	ch := make(chan Result, 1)
	s.mu.Lock()
	s.waiters[op.ID] = ch // register before submitting: in a one-node cluster it applies at once
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.waiters, op.ID)
		s.mu.Unlock()
	}()

	data, err := json.Marshal(op)
	if err != nil {
		return Result{}, err
	}
	if _, _, ok := s.node.Submit(string(data)); !ok {
		return Result{}, ErrNotLeader
	}

	select {
	case res := <-ch:
		return res, nil
	case <-ctx.Done():
		// Leadership may have moved before the entry reached a majority;
		// then it is thrown away and never applied. The client retries.
		return Result{}, ErrTimeout
	}
}

// Len is the number of keys in the local copy of the map.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data)
}

func newID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return hex.EncodeToString(b)
}
