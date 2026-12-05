// Package raft implements the Raft consensus algorithm, one piece at a time.
//
//   - raft.go         the Node type, starting, stopping, submitting commands
//   - election.go     leader election (phase 1)
//   - replication.go  log replication and commit (phase 2)
//   - persist.go      saving term, vote and log to disk (phase 2)
//   - transport.go    RPC plumbing over TCP
package raft

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// State is the role a node currently plays in the cluster.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	default:
		return "LEADER"
	}
}

// Config holds the timing of the protocol.
type Config struct {
	HeartbeatInterval  time.Duration // how often the leader says "I'm alive"
	ElectionTimeoutMin time.Duration // a follower waits a random time in
	ElectionTimeoutMax time.Duration // [min, max) before starting an election
}

// DefaultConfig is deliberately slow so the logs can be followed by eye.
// Real systems use values about 10x smaller (heartbeat ~50 ms, election 150-300 ms).
// The only hard rule: heartbeat must be well below the minimum election timeout.
func DefaultConfig() Config {
	return Config{
		HeartbeatInterval:  500 * time.Millisecond,
		ElectionTimeoutMin: 1500 * time.Millisecond,
		ElectionTimeoutMax: 3000 * time.Millisecond,
	}
}

const rpcTimeout = 400 * time.Millisecond

var errStopped = errors.New("node is stopped")

// LogEntry is one command in the replicated log.
type LogEntry struct {
	Term    int    // term in which the leader received it
	Command string // "" is the no-op a new leader writes when it takes office
}

// ApplyMsg hands one committed entry to the application, in log order.
type ApplyMsg struct {
	Index   int
	Term    int
	Command string
}

// Options configure a Node.
type Options struct {
	ID        int
	Peers     map[int]string // the other nodes: id -> "host:port"
	Listener  net.Listener   // where this node accepts RPCs
	Config    Config
	DataDir   string         // term, vote and log are saved here
	Apply     func(ApplyMsg) // called for every committed entry; may be nil
	LogOutput io.Writer      // nil means no logging
}

// Node is one Raft server.
type Node struct {
	mu sync.Mutex

	id    int
	peers map[int]string
	cfg   Config

	// Persistent state (Raft figure 2), written to disk before replying to any RPC.
	currentTerm int
	votedFor    int        // -1 = no vote given in currentTerm
	log         []LogEntry // log[0] is a placeholder (term 0); real entries start at 1

	// Volatile state on every node.
	state            State
	leaderID         int // -1 = unknown
	electionDeadline time.Time
	commitIndex      int // highest entry known to be stored on a majority
	lastApplied      int // highest entry handed to the application

	// Volatile state on the leader, reset after every election.
	nextIndex  map[int]int // next entry to send to each peer
	matchIndex map[int]int // highest entry known to be stored on each peer

	apply        func(ApplyMsg)
	applyCond    *sync.Cond    // wakes the applier when commitIndex grows
	replicateNow chan struct{} // wakes the leader loop when a command arrives
	storePath    string

	// Networking.
	listener  net.Listener
	conns     map[net.Conn]struct{} // incoming connections, closed on Stop
	clientsMu sync.Mutex
	clients   map[int]*rpc.Client // outgoing connections, one per peer

	logger  *log.Logger
	done    chan struct{}
	stopped bool
}

// NewNode creates a node and loads its saved state, if any.
func NewNode(o Options) (*Node, error) {
	if o.LogOutput == nil {
		o.LogOutput = io.Discard
	}
	if err := os.MkdirAll(o.DataDir, 0o755); err != nil {
		return nil, err
	}
	n := &Node{
		id:           o.ID,
		peers:        o.Peers,
		cfg:          o.Config,
		votedFor:     -1,
		state:        Follower,
		leaderID:     -1,
		apply:        o.Apply,
		replicateNow: make(chan struct{}, 1),
		storePath:    filepath.Join(o.DataDir, fmt.Sprintf("node-%d.json", o.ID)),
		listener:     o.Listener,
		conns:        make(map[net.Conn]struct{}),
		clients:      make(map[int]*rpc.Client),
		logger:       log.New(o.LogOutput, "", log.Ltime|log.Lmicroseconds),
		done:         make(chan struct{}),
	}
	n.applyCond = sync.NewCond(&n.mu)
	if err := n.load(); err != nil {
		return nil, err
	}
	return n, nil
}

// Start begins serving RPCs, running the election timer and applying entries.
func (n *Node) Start() {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &RaftRPC{n: n}); err != nil {
		panic(err)
	}

	n.mu.Lock()
	n.resetElectionDeadline()
	n.logf("started on %s, peers: %s, %d entries on disk", n.listener.Addr(), n.peerList(), n.lastIndex())
	n.mu.Unlock()

	go n.acceptLoop(srv)
	go n.ticker()
	go n.applier()
}

// Stop simulates a crash: the node stops answering and stops sending.
// Whatever was saved to disk survives for the next start.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.done)
	n.applyCond.Broadcast()
	n.logf("stopped")
	conns := n.conns
	n.conns = nil
	n.mu.Unlock()

	n.listener.Close()
	for c := range conns {
		c.Close()
	}
	n.clientsMu.Lock()
	for id, c := range n.clients {
		c.Close()
		delete(n.clients, id)
	}
	n.clientsMu.Unlock()
}

// Submit asks this node to add a command to the replicated log.
// Only the leader accepts; ok is false on any other node.
// Accepted does not mean committed: the command is applied later,
// once a majority stores it (watch for it through Options.Apply).
func (n *Node) Submit(command string) (index, term int, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.state != Leader {
		return 0, n.currentTerm, false
	}
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: command})
	n.persist()
	index = n.lastIndex()
	n.logf("new command #%d %q: saved, sending to followers", index, command)
	n.advanceCommit() // only matters in a one-node cluster
	select {
	case n.replicateNow <- struct{}{}:
	default:
	}
	return index, n.currentTerm, true
}

// Status is a snapshot of a node, used by tests and tools.
type Status struct {
	ID, Term, LeaderID     int
	State                  State
	LastIndex, CommitIndex int
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID: n.id, Term: n.currentTerm, LeaderID: n.leaderID, State: n.state,
		LastIndex: n.lastIndex(), CommitIndex: n.commitIndex,
	}
}

// ---------------------------------------------------------------------------
// Small helpers (caller holds n.mu where it matters)
// ---------------------------------------------------------------------------

func (n *Node) lastIndex() int        { return len(n.log) - 1 }
func (n *Node) lastTerm() int         { return n.log[len(n.log)-1].Term }
func (n *Node) clusterSize() int      { return len(n.peers) + 1 }
func (n *Node) isMajority(v int) bool { return v*2 > n.clusterSize() }

func (n *Node) peerList() string {
	ids := make([]int, 0, len(n.peers))
	for id := range n.peers {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprintf("%d=%s", id, n.peers[id])
	}
	return strings.Join(parts, " ")
}

// logf prints a line prefixed with who I am right now.
func (n *Node) logf(format string, args ...any) {
	prefix := fmt.Sprintf("[node %d | term %d | %-9s] ", n.id, n.currentTerm, n.state)
	n.logger.Printf(prefix+format, args...)
}
