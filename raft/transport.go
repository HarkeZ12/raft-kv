package raft

import (
	"net"
	"net/rpc"
	"time"
)

// RaftRPC is the type registered with net/rpc. It only forwards to Node,
// so Node's other exported methods are not exposed over the network.
type RaftRPC struct{ n *Node }

func (r *RaftRPC) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	return r.n.handleRequestVote(args, reply)
}

func (r *RaftRPC) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	return r.n.handleAppendEntries(args, reply)
}

func (n *Node) acceptLoop(srv *rpc.Server) {
	for {
		conn, err := n.listener.Accept()
		if err != nil {
			return // listener closed by Stop
		}
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			conn.Close()
			return
		}
		n.conns[conn] = struct{}{}
		n.mu.Unlock()
		go srv.ServeConn(conn)
	}
}

// call sends one RPC to a peer and reports whether an answer came back in time.
// A crashed or unreachable peer simply never answers, exactly like in a real network.
func (n *Node) call(peer int, method string, args, reply any) bool {
	client, err := n.client(peer)
	if err != nil {
		return false
	}
	c := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-c.Done:
		if c.Error != nil {
			n.dropClient(peer, client)
			return false
		}
		return true
	case <-time.After(rpcTimeout):
		n.dropClient(peer, client)
		return false
	case <-n.done:
		return false
	}
}

func (n *Node) client(peer int) (*rpc.Client, error) {
	n.clientsMu.Lock()
	defer n.clientsMu.Unlock()
	if c, ok := n.clients[peer]; ok {
		return c, nil
	}
	select {
	case <-n.done:
		return nil, errStopped
	default:
	}
	conn, err := net.DialTimeout("tcp", n.peers[peer], rpcTimeout)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	n.clients[peer] = c
	return c, nil
}

// dropClient forgets a broken connection so the next call dials again.
func (n *Node) dropClient(peer int, c *rpc.Client) {
	n.clientsMu.Lock()
	defer n.clientsMu.Unlock()
	if n.clients[peer] == c {
		delete(n.clients, peer)
	}
	c.Close()
}
