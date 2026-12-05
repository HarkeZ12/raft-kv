package raft

import (
	"fmt"
	"net"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"
)

// Fast timing for tests; same ratios as DefaultConfig.
var testConfig = Config{
	HeartbeatInterval:  50 * time.Millisecond,
	ElectionTimeoutMin: 150 * time.Millisecond,
	ElectionTimeoutMax: 300 * time.Millisecond,
}

// cluster runs real nodes on localhost ports, each with its own data directory
// that survives crash/restart, and records what every node applied.
type cluster struct {
	t     *testing.T
	addrs map[int]string
	dirs  map[int]string
	nodes map[int]*Node // only running nodes

	mu      sync.Mutex
	gen     map[int]int      // bumped on every (re)start of a node
	applied map[int][]string // commands applied by the current run of each node
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{
		t:     t,
		addrs: map[int]string{}, dirs: map[int]string{}, nodes: map[int]*Node{},
		gen: map[int]int{}, applied: map[int][]string{},
	}
	listeners := map[int]net.Listener{}
	for id := 1; id <= size; id++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = ln
		c.addrs[id] = ln.Addr().String()
		c.dirs[id] = t.TempDir()
	}
	for id, ln := range listeners {
		c.startNode(id, ln)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

func (c *cluster) startNode(id int, ln net.Listener) {
	peers := map[int]string{}
	for pid, addr := range c.addrs {
		if pid != id {
			peers[pid] = addr
		}
	}

	c.mu.Lock()
	c.gen[id]++
	gen := c.gen[id]
	c.applied[id] = nil
	c.mu.Unlock()

	n, err := NewNode(Options{
		ID: id, Peers: peers, Listener: ln, Config: testConfig, DataDir: c.dirs[id],
		Apply: func(m ApplyMsg) {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.gen[id] != gen {
				return // a late call from a run that was already stopped
			}
			if want := len(c.applied[id]) + 1; m.Index != want {
				c.t.Errorf("node %d applied #%d, expected #%d", id, m.Index, want)
			}
			c.applied[id] = append(c.applied[id], m.Command)
		},
	})
	if err != nil {
		c.t.Fatal(err)
	}
	n.Start()
	c.nodes[id] = n
}

func (c *cluster) crash(id int) {
	c.nodes[id].Stop()
	delete(c.nodes, id)
}

func (c *cluster) restart(id int) {
	ln, err := net.Listen("tcp", c.addrs[id])
	if err != nil {
		c.t.Fatal(err)
	}
	c.startNode(id, ln)
}

func (c *cluster) running() []int {
	var ids []int
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

func (c *cluster) followersOf(leader int) []int {
	var ids []int
	for _, id := range c.running() {
		if id != leader {
			ids = append(ids, id)
		}
	}
	return ids
}

// waitForLeader waits until exactly one running node is leader and every
// other running node follows it. It fails on two leaders in the same term.
func (c *cluster) waitForLeader() Status {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []Status
		leaderOfTerm := map[int]int{}
		var statuses []Status
		for _, n := range c.nodes {
			s := n.Status()
			statuses = append(statuses, s)
			if s.State == Leader {
				if other, ok := leaderOfTerm[s.Term]; ok {
					c.t.Fatalf("two leaders in term %d: nodes %d and %d", s.Term, other, s.ID)
				}
				leaderOfTerm[s.Term] = s.ID
				leaders = append(leaders, s)
			}
		}
		if len(leaders) == 1 && allFollow(statuses, leaders[0]) {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no stable leader after 3s: %v", c.describe())
	return Status{}
}

func allFollow(statuses []Status, leader Status) bool {
	for _, s := range statuses {
		if s.ID != leader.ID && (s.State != Follower || s.LeaderID != leader.ID || s.Term != leader.Term) {
			return false
		}
	}
	return true
}

// submit gives a command to the current leader, retrying if leadership moves.
func (c *cluster) submit(cmd string) int {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		leader := c.waitForLeader()
		if index, _, ok := c.nodes[leader.ID].Submit(cmd); ok {
			return index
		}
	}
	c.t.Fatalf("no leader accepted %q", cmd)
	return 0
}

// appliedCommands is what a node applied, without the leaders' no-op entries.
func (c *cluster) appliedCommands(id int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, cmd := range c.applied[id] {
		if cmd != "" {
			out = append(out, cmd)
		}
	}
	return out
}

// waitApplied waits until each listed node has applied exactly want, in order.
func (c *cluster) waitApplied(ids []int, want ...string) {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		done := true
		for _, id := range ids {
			if !slices.Equal(c.appliedCommands(id), want) {
				done = false
			}
		}
		if done {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	got := ""
	for _, id := range ids {
		got += fmt.Sprintf("node %d: %q  ", id, c.appliedCommands(id))
	}
	c.t.Fatalf("want every node to apply %q, got %s| %s", want, got, c.describe())
}

func (c *cluster) describe() string {
	out := ""
	for _, id := range c.running() {
		s := c.nodes[id].Status()
		out += fmt.Sprintf("[node %d term %d %s leader=%d last=#%d commit=#%d] ",
			s.ID, s.Term, s.State, s.LeaderID, s.LastIndex, s.CommitIndex)
	}
	return out
}
