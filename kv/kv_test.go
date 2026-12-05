package kv

import (
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/HarkeZ12/raft-kv/raft"
)

var testConfig = raft.Config{
	HeartbeatInterval:  50 * time.Millisecond,
	ElectionTimeoutMin: 150 * time.Millisecond,
	ElectionTimeoutMax: 300 * time.Millisecond,
}

// cluster runs full nodes (Raft + store + HTTP API) on localhost.
type cluster struct {
	t         *testing.T
	raftAddrs map[int]string
	apiAddrs  map[int]string
	dirs      map[int]string
	nodes     map[int]*raft.Node
	servers   map[int]*http.Server
}

func newCluster(t *testing.T, size int) *cluster {
	c := &cluster{
		t:         t,
		raftAddrs: map[int]string{}, apiAddrs: map[int]string{}, dirs: map[int]string{},
		nodes: map[int]*raft.Node{}, servers: map[int]*http.Server{},
	}
	raftLns, apiLns := map[int]net.Listener{}, map[int]net.Listener{}
	for id := 1; id <= size; id++ {
		raftLns[id], c.raftAddrs[id] = listen(t, "127.0.0.1:0")
		apiLns[id], c.apiAddrs[id] = listen(t, "127.0.0.1:0")
		c.dirs[id] = t.TempDir()
	}
	for id := 1; id <= size; id++ {
		c.start(id, raftLns[id], apiLns[id])
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.crash(id)
		}
	})
	return c
}

func listen(t *testing.T, addr string) (net.Listener, string) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return ln, ln.Addr().String()
}

func (c *cluster) start(id int, raftLn, apiLn net.Listener) {
	peers := map[int]string{}
	for pid, addr := range c.raftAddrs {
		if pid != id {
			peers[pid] = addr
		}
	}
	store := NewStore()
	node, err := raft.NewNode(raft.Options{
		ID: id, Peers: peers, Listener: raftLn, Config: testConfig,
		DataDir: c.dirs[id], Apply: store.Apply,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	store.Attach(node)
	node.Start()
	srv := &http.Server{Handler: NewHandler(id, store, node, c.apiAddrs)}
	go srv.Serve(apiLn)
	c.nodes[id], c.servers[id] = node, srv
}

func (c *cluster) crash(id int) {
	c.nodes[id].Stop()
	c.servers[id].Close()
	delete(c.nodes, id)
	delete(c.servers, id)
}

func (c *cluster) restart(id int) {
	raftLn, _ := listen(c.t, c.raftAddrs[id])
	apiLn, _ := listen(c.t, c.apiAddrs[id])
	c.start(id, raftLn, apiLn)
}

// client returns a client that knows only the given nodes, in that order.
func (c *cluster) client(ids ...int) *Client {
	var addrs []string
	for _, id := range ids {
		addrs = append(addrs, c.apiAddrs[id])
	}
	cl := NewClient(addrs)
	cl.Timeout = 5 * time.Second
	return cl
}

func (c *cluster) leader() int {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for id, n := range c.nodes {
			if n.Status().State == raft.Leader {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return 0
}

func mustGet(t *testing.T, cl *Client, key, want string) {
	t.Helper()
	ans, err := cl.Get(key)
	if err != nil {
		t.Fatalf("get %q: %v", key, err)
	}
	if !ans.Found || ans.Value != want {
		t.Fatalf("get %q = %q (found %v), want %q", key, ans.Value, ans.Found, want)
	}
}

func TestSetAndGetThroughAnyNode(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()

	for id := 1; id <= 3; id++ {
		// A client that only knows one node, leader or not.
		cl := c.client(id)
		if _, err := cl.Set("city", "Sarajevo"); err != nil {
			t.Fatalf("set via node %d: %v", id, err)
		}
		ans, err := cl.Get("city")
		if err != nil {
			t.Fatalf("get via node %d: %v", id, err)
		}
		if ans.Value != "Sarajevo" || ans.Node != leader {
			t.Fatalf("via node %d: got %+v, want value Sarajevo answered by leader %d", id, ans, leader)
		}
	}
}

func TestDeleteAndMissingKey(t *testing.T) {
	c := newCluster(t, 3)
	cl := c.client(1, 2, 3)

	if ans, err := cl.Get("nothing"); err != nil || ans.Found {
		t.Fatalf("get of a missing key: %+v, %v", ans, err)
	}
	cl.Set("k", "v")
	if ans, err := cl.Delete("k"); err != nil || !ans.Found {
		t.Fatalf("delete of an existing key: %+v, %v", ans, err)
	}
	if ans, err := cl.Get("k"); err != nil || ans.Found {
		t.Fatalf("get after delete: %+v, %v", ans, err)
	}
	if ans, err := cl.Delete("k"); err != nil || ans.Found {
		t.Fatalf("second delete: %+v, %v", ans, err)
	}
}

func TestKeepsWorkingWhenLeaderCrashes(t *testing.T) {
	c := newCluster(t, 3)
	cl := c.client(1, 2, 3)
	if _, err := cl.Set("name", "Harun"); err != nil {
		t.Fatal(err)
	}

	old := c.leader()
	c.crash(old)

	// The client keeps trying other nodes until a new leader is elected.
	mustGet(t, cl, "name", "Harun")
	if _, err := cl.Set("after", "crash"); err != nil {
		t.Fatal(err)
	}
	if ans, _ := cl.Get("after"); ans.Node == old {
		t.Fatalf("answered by the crashed node %d", old)
	}

	// The old leader comes back as a follower and catches up.
	c.restart(old)
	mustGet(t, c.client(old), "after", "crash")
}

func TestDataSurvivesFullRestart(t *testing.T) {
	c := newCluster(t, 3)
	cl := c.client(1, 2, 3)
	cl.Set("a", "1")
	cl.Set("b", "2")
	cl.Set("a", "3")

	for id := 1; id <= 3; id++ {
		c.crash(id)
	}
	for id := 1; id <= 3; id++ {
		c.restart(id)
	}

	// Every store starts empty and rebuilds itself by replaying the log.
	mustGet(t, cl, "a", "3")
	mustGet(t, cl, "b", "2")
}

func TestKeysWithSpecialCharacters(t *testing.T) {
	c := newCluster(t, 3)
	cl := c.client(1, 2, 3)
	key, value := "user/42 name?", "Harun Bukvić & co"
	if _, err := cl.Set(key, value); err != nil {
		t.Fatal(err)
	}
	mustGet(t, cl, key, value)
}
