// Command kv is the client for the replicated key-value store.
//
//	go run ./cmd/kv set name Harun
//	go run ./cmd/kv get name
//	go run ./cmd/kv del name
//	go run ./cmd/kv status
//
// It can talk to any node: followers redirect it to the leader, and when a
// node is down it tries the others.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/HarkeZ12/raft-kv/kv"
)

func main() {
	nodesFlag := flag.String("nodes", "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003",
		"client API addresses of the nodes, comma separated")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: kv [-nodes host:port,...] set <key> <value> | get <key> | del <key> | status")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}

	nodes := strings.Split(*nodesFlag, ",")
	c := kv.NewClient(nodes)

	switch {
	case args[0] == "set" && len(args) >= 3:
		ans, err := c.Set(args[1], strings.Join(args[2:], " "))
		check(err)
		fmt.Printf("OK  (leader: node %d, log entry #%d)\n", ans.Node, ans.Index)

	case args[0] == "get" && len(args) == 2:
		ans, err := c.Get(args[1])
		check(err)
		if ans.Found {
			fmt.Printf("%s  (leader: node %d, log entry #%d)\n", ans.Value, ans.Node, ans.Index)
		} else {
			fmt.Printf("(not found)  (leader: node %d, log entry #%d)\n", ans.Node, ans.Index)
		}

	case args[0] == "del" && len(args) == 2:
		ans, err := c.Delete(args[1])
		check(err)
		if ans.Found {
			fmt.Printf("deleted  (leader: node %d, log entry #%d)\n", ans.Node, ans.Index)
		} else {
			fmt.Printf("there was no such key  (leader: node %d, log entry #%d)\n", ans.Node, ans.Index)
		}

	case args[0] == "status" && len(args) == 1:
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "NODE\tADDRESS\tSTATE\tTERM\tLEADER\tLOG\tCOMMITTED\tKEYS")
		for _, addr := range nodes {
			st, err := c.Status(addr)
			if err != nil {
				fmt.Fprintf(w, "?\t%s\tdown\t\t\t\t\t\n", addr)
				continue
			}
			fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%d\t#%d\t#%d\t%d\n",
				st.ID, addr, st.State, st.Term, st.Leader, st.LastIndex, st.CommitIndex, st.Keys)
		}
		w.Flush()

	default:
		flag.Usage()
		os.Exit(2)
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
