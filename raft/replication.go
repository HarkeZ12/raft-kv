package raft

import (
	"fmt"
	"time"
)

// AppendEntriesArgs is sent by the leader: new entries, or none as a heartbeat.
type AppendEntriesArgs struct {
	Term     int
	LeaderID int

	// The entry just before Entries. The follower accepts only if it has the
	// same entry there, which proves the two logs are equal up to that point.
	PrevLogIndex int
	PrevLogTerm  int

	Entries      []LogEntry
	LeaderCommit int // the leader's commitIndex
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// On failure: where the leader should retry from. Lets the leader skip
	// back a whole term at a time instead of one entry per round trip.
	ConflictIndex int
}

// leaderLoop runs while this node is leader of the given term. Every
// heartbeat interval, or right away when a command arrives, it sends each
// follower whatever that follower is still missing.
func (n *Node) leaderLoop(term int) {
	for {
		n.mu.Lock()
		if n.stopped || n.state != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		for peer := range n.peers {
			go n.replicateTo(peer, term)
		}

		select {
		case <-n.done:
			return
		case <-n.replicateNow:
		case <-time.After(n.cfg.HeartbeatInterval):
		}
	}
}

func (n *Node) replicateTo(peer, term int) {
	n.mu.Lock()
	if n.stopped || n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}
	next := n.nextIndex[peer]
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.log[next-1].Term,
		Entries:      append([]LogEntry(nil), n.log[next:]...),
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	var reply AppendEntriesReply
	if !n.call(peer, "Raft.AppendEntries", &args, &reply) {
		return // try again on the next heartbeat
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term, fmt.Sprintf("node %d is in newer term %d", peer, reply.Term))
		return
	}
	if n.state != Leader || n.currentTerm != term {
		return
	}

	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
			n.nextIndex[peer] = match + 1
			n.advanceCommit()
		}
		return
	}

	// The follower's log differs from ours before `next`. Back up and retry.
	// Only react if this answer is about our current guess: replies to older
	// RPCs can arrive late and out of order.
	if args.PrevLogIndex == n.nextIndex[peer]-1 && reply.ConflictIndex > 0 {
		n.nextIndex[peer] = reply.ConflictIndex
		n.logf("node %d's log does not match mine at #%d: will resend from #%d",
			peer, args.PrevLogIndex, reply.ConflictIndex)
	}
}

// advanceCommit commits the highest entry stored on a majority.
// Caller holds n.mu and is the leader.
func (n *Node) advanceCommit() {
	for idx := n.lastIndex(); idx > n.commitIndex; idx-- {
		// Only entries from the current term are committed by counting
		// replicas. An older entry could be on a majority and still be
		// overwritten later (Raft paper, figure 8). It becomes committed
		// indirectly, together with the first entry of this term after it.
		if n.log[idx].Term != n.currentTerm {
			return
		}
		count := 1 // me
		for peer := range n.peers {
			if n.matchIndex[peer] >= idx {
				count++
			}
		}
		if n.isMajority(count) {
			n.logf("entry #%d is stored on %d/%d nodes: committed up to #%d", idx, count, n.clusterSize(), idx)
			n.commitIndex = idx
			n.applyCond.Broadcast()
			return
		}
	}
}

func (n *Node) handleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return errStopped
	}

	reply.Term = n.currentTerm
	if args.Term < n.currentTerm {
		// A leader from an old term (e.g. it was cut off and came back).
		// Our reply tells it about the newer term so it steps down.
		return nil
	}
	if args.Term > n.currentTerm || n.state != Follower {
		n.becomeFollower(args.Term, fmt.Sprintf("message from leader node %d", args.LeaderID))
	}
	if n.leaderID != args.LeaderID {
		n.leaderID = args.LeaderID
		n.logf("node %d is the leader", args.LeaderID)
	}
	n.resetElectionDeadline() // the leader is alive, no election needed
	reply.Term = n.currentTerm

	// 1. Consistency check: do I have the entry the new ones follow?
	if args.PrevLogIndex > n.lastIndex() {
		reply.ConflictIndex = n.lastIndex() + 1
		n.logf("leader sent entries after #%d but my log ends at #%d: asking for older entries",
			args.PrevLogIndex, n.lastIndex())
		return nil
	}
	if t := n.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		first := args.PrevLogIndex
		for first > 1 && n.log[first-1].Term == t {
			first--
		}
		reply.ConflictIndex = first
		n.logf("my entry #%d is from term %d, the leader's is from term %d: asking to resend from #%d",
			args.PrevLogIndex, t, args.PrevLogTerm, first)
		return nil
	}

	// 2. Append the new entries. If one conflicts with mine (same index,
	// different term), mine and everything after it were never committed:
	// delete them. Entries I already have are kept, because an old delayed
	// message must not cut off newer entries.
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= n.lastIndex() {
			if n.log[idx].Term == e.Term {
				continue
			}
			n.logf("deleting my entries #%d..#%d: they conflict with the leader's log", idx, n.lastIndex())
			n.log = n.log[:idx]
		}
		n.log = append(n.log, args.Entries[i:]...)
		n.persist()
		n.logf("stored entries #%d..#%d from the leader", idx, n.lastIndex())
		break
	}

	// 3. Learn how far the leader has committed.
	if args.LeaderCommit > n.commitIndex {
		newCommit := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries))
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.logf("leader says entries up to #%d are committed", newCommit)
			n.applyCond.Broadcast()
		}
	}
	reply.Success = true
	return nil
}

// applier hands committed entries to the application, in order, exactly once
// per run of the node. After a restart it starts again from #1: the
// application rebuilds its state by replaying the log.
func (n *Node) applier() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		for !n.stopped && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			return
		}
		first := n.lastApplied + 1
		entries := append([]LogEntry(nil), n.log[first:n.commitIndex+1]...)
		n.lastApplied = n.commitIndex
		for i, e := range entries {
			if e.Command == "" {
				n.logf("applied #%d: (no-op)", first+i)
			} else {
				n.logf("applied #%d: %s", first+i, e.Command)
			}
		}

		n.mu.Unlock() // never call out to the application while holding the lock
		if n.apply != nil {
			for i, e := range entries {
				n.apply(ApplyMsg{Index: first + i, Term: e.Term, Command: e.Command})
			}
		}
		n.mu.Lock()
	}
}
