// Command node runs one Raft server.
//
//	go run ./cmd/node -id 1
//	go run ./cmd/node -id 2
//	go run ./cmd/node -id 3
//
// Each node serves the client API (see package kv) on its -api address;
// use the kv command to talk to the cluster. Stop a node with Ctrl+C to
// simulate a crash, start it again to bring it back. Its term, vote and log
// are kept in data/node-<id>.json.
package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/HarkeZ12/raft-kv/kv"
	"github.com/HarkeZ12/raft-kv/raft"
)

func main() {
	id := flag.Int("id", 0, "this node's id (must appear in -peers)")
	peersFlag := flag.String("peers", "1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003",
		"Raft address of every node as id=host:port, comma separated")
	apiFlag := flag.String("api", "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003",
		"client API (HTTP) address of every node, same format")
	dataDir := flag.String("data", "data", "directory for the saved term, vote and log")
	flag.Parse()

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		fail("bad -peers: %v", err)
	}
	own, ok := peers[*id]
	if !ok {
		fail("-id %d is not in -peers", *id)
	}
	delete(peers, *id)
	apiAddrs, err := parsePeers(*apiFlag)
	if err != nil {
		fail("bad -api: %v", err)
	}
	if _, ok := apiAddrs[*id]; !ok {
		fail("-id %d is not in -api", *id)
	}

	_, port, err := net.SplitHostPort(own)
	if err != nil {
		fail("bad address %q: %v", own, err)
	}
	ln := listen(port)
	_, apiPort, err := net.SplitHostPort(apiAddrs[*id])
	if err != nil {
		fail("bad address %q: %v", apiAddrs[*id], err)
	}
	apiLn := listen(apiPort)

	store := kv.NewStore()

	node, err := raft.NewNode(raft.Options{
		ID:        *id,
		Peers:     peers,
		Listener:  ln,
		Config:    raft.DefaultConfig(),
		DataDir:   *dataDir,
		Apply:     store.Apply,
		LogOutput: os.Stdout,
	})
	if err != nil {
		fail("cannot start: %v", err)
	}
	store.Attach(node)
	node.Start()

	fmt.Printf(">>> client API on http://%s\n", apiAddrs[*id])
	if err := http.Serve(apiLn, kv.NewHandler(*id, store, node, apiAddrs)); err != nil {
		fail("client API stopped: %v", err)
	}
}

// listen on all interfaces so other machines can reach us too.
func listen(port string) net.Listener {
	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		fail("cannot listen on port %s: %v", port, err)
	}
	return ln
}

func parsePeers(s string) (map[int]string, error) {
	peers := make(map[int]string)
	for _, part := range strings.Split(s, ",") {
		idStr, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("%q is not id=host:port", part)
		}
		id, err := strconv.Atoi(idStr)
		if err != nil {
			return nil, fmt.Errorf("%q: id is not a number", part)
		}
		peers[id] = addr
	}
	return peers, nil
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
