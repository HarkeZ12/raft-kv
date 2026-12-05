package raft

import (
	"fmt"
	"math/rand"
	"time"
)

// ticker checks the election deadline. If a follower or candidate hears
// nothing from a leader before the deadline, it starts an election.
func (n *Node) ticker() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-t.C:
		}
		n.mu.Lock()
		if n.state != Leader && time.Now().After(n.electionDeadline) {
			n.startElection()
		}
		n.mu.Unlock()
	}
}

// resetElectionDeadline picks a new random timeout. The randomness is what
// stops all nodes from becoming candidates at the same moment forever.
// Caller holds n.mu.
func (n *Node) resetElectionDeadline() {
	spread := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	timeout := n.cfg.ElectionTimeoutMin + time.Duration(rand.Int63n(int64(spread)))
	n.electionDeadline = time.Now().Add(timeout)
}

// startElection turns this node into a candidate for the next term and asks
// every peer for its vote. Caller holds n.mu.
func (n *Node) startElection() {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = -1
	n.persist()
	n.resetElectionDeadline() // if this election fails, try again later
	term := n.currentTerm
	votes := 1 // my own vote

	n.logf("no heartbeat from a leader: starting election, I vote for myself (1/%d)", n.clusterSize())
	if n.isMajority(votes) { // a one-node cluster wins immediately
		n.becomeLeader()
		return
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: n.lastIndex(),
		LastLogTerm:  n.lastTerm(),
	}
	for peer := range n.peers {
		go func() {
			var reply RequestVoteReply
			if !n.call(peer, "Raft.RequestVote", &args, &reply) {
				return // peer is down or slow: no vote from it
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term, fmt.Sprintf("node %d is already in term %d", peer, reply.Term))
				return
			}
			// The answer may arrive after this election is over.
			if n.state != Candidate || n.currentTerm != term {
				return
			}
			if !reply.VoteGranted {
				n.logf("node %d refused to vote for me", peer)
				return
			}
			votes++
			n.logf("got vote from node %d (%d/%d)", peer, votes, n.clusterSize())
			if n.isMajority(votes) {
				n.becomeLeader()
			}
		}()
	}
}

// becomeLeader is called once a candidate has votes from a majority.
// Caller holds n.mu.
func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id

	// Optimistic start: assume every follower already has my whole log.
	// A wrong guess is corrected by the consistency check in AppendEntries.
	n.nextIndex = make(map[int]int)
	n.matchIndex = make(map[int]int)
	for peer := range n.peers {
		n.nextIndex[peer] = n.lastIndex() + 1
		n.matchIndex[peer] = 0
	}

	// A leader may only count replicas of entries from its own term to commit
	// (see advanceCommit). Writing an empty entry right away lets it commit,
	// and with it every older entry, without waiting for a client command.
	n.log = append(n.log, LogEntry{Term: n.currentTerm})
	n.persist()

	n.logf("won the election with a majority: I am the leader now (no-op entry #%d)", n.lastIndex())
	n.advanceCommit() // only matters in a one-node cluster
	go n.leaderLoop(n.currentTerm)
}

// becomeFollower moves to term (if it is newer) and to the follower role.
// Seeing a higher term anywhere always means: my information is old, step down.
// Caller holds n.mu.
func (n *Node) becomeFollower(term int, reason string) {
	if term > n.currentTerm || n.state != Follower {
		n.logf("%s: becoming follower in term %d", reason, max(term, n.currentTerm))
	}
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = -1 // new term, fresh vote
		n.leaderID = -1
		n.persist()
	}
	n.state = Follower
}

// RequestVoteArgs is sent by a candidate asking for a vote.
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int // so the voter can check the candidate is not behind
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int // the voter's term, so an outdated candidate can step down
	VoteGranted bool
}

func (n *Node) handleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return errStopped
	}

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term, fmt.Sprintf("node %d started election for term %d", args.CandidateID, args.Term))
	}
	reply.Term = n.currentTerm

	// Election restriction: only vote for a candidate whose log is at least as
	// up to date as mine. Every committed entry is on a majority, and a winner
	// needs votes from a majority, so the two groups overlap: a candidate
	// missing a committed entry can never win.
	upToDate := args.LastLogTerm > n.lastTerm() ||
		(args.LastLogTerm == n.lastTerm() && args.LastLogIndex >= n.lastIndex())

	switch {
	case args.Term < n.currentTerm:
		n.logf("refusing vote to node %d: its term %d is old", args.CandidateID, args.Term)
	case n.votedFor != -1 && n.votedFor != args.CandidateID:
		n.logf("refusing vote to node %d: already voted for node %d in this term", args.CandidateID, n.votedFor)
	case !upToDate:
		n.logf("refusing vote to node %d: its log (last #%d, term %d) is behind mine (last #%d, term %d)",
			args.CandidateID, args.LastLogIndex, args.LastLogTerm, n.lastIndex(), n.lastTerm())
	default:
		n.votedFor = args.CandidateID
		n.persist()
		n.resetElectionDeadline() // give the candidate time to win
		reply.VoteGranted = true
		n.logf("voting for node %d", args.CandidateID)
	}
	return nil
}
