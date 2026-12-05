// Command node runs one Raft server.
//
//	go run ./cmd/node -id 1
//	go run ./cmd/node -id 2
//	go run ./cmd/node -id 3
//
// Type a line in the leader's terminal to add it to the replicated log.
// Stop a node with Ctrl+C to simulate a crash, start it again to bring it back.
// Its term, vote and log are kept in data/node-<id>.json.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/HarkeZ12/raft-kv/raft"
)

func main() {
	id := flag.Int("id", 0, "this node's id (must appear in -peers)")
	peersFlag := flag.String("peers", "1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003",
		"all nodes in the cluster as id=host:port, comma separated")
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

	// Listen on all interfaces so other machines can reach us too.
	_, port, err := net.SplitHostPort(own)
	if err != nil {
		fail("bad address %q: %v", own, err)
	}
	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		fail("cannot listen on port %s: %v", port, err)
	}

	node, err := raft.NewNode(raft.Options{
		ID:        *id,
		Peers:     peers,
		Listener:  ln,
		Config:    raft.DefaultConfig(),
		DataDir:   *dataDir,
		LogOutput: os.Stdout,
	})
	if err != nil {
		fail("cannot start: %v", err)
	}
	node.Start()

	fmt.Println(">>> type a command and press Enter (only the leader accepts commands)")
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		cmd := strings.TrimSpace(in.Text())
		if cmd == "" {
			continue
		}
		if index, term, ok := node.Submit(cmd); ok {
			fmt.Printf(">>> accepted as entry #%d in term %d, waiting for a majority\n", index, term)
			continue
		}
		if s := node.Status(); s.LeaderID != -1 {
			fmt.Printf(">>> I am not the leader, type it in node %d's terminal\n", s.LeaderID)
		} else {
			fmt.Println(">>> there is no leader right now, try again in a moment")
		}
	}
	select {} // stdin closed (e.g. started in the background): keep serving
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
