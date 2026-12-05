package raft

import (
	"testing"
	"time"
)

func TestReplicatesToAllNodes(t *testing.T) {
	c := newCluster(t, 3)
	c.submit("SET a 1")
	c.submit("SET b 2")
	c.submit("SET c 3")
	c.waitApplied(c.running(), "SET a 1", "SET b 2", "SET c 3")
}

func TestMajorityCommitsWhileOneNodeIsDown(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForLeader()
	c.submit("one")

	down := c.followersOf(leader.ID)[0]
	c.crash(down)
	c.submit("two")
	c.submit("three")
	// 2 of 3 is a majority: work goes on without the crashed node.
	c.waitApplied(c.running(), "one", "two", "three")

	// When it comes back it catches up from the leader.
	c.restart(down)
	c.waitApplied(c.running(), "one", "two", "three")
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForLeader()
	c.submit("before")
	c.waitApplied(c.running(), "before")

	followers := c.followersOf(leader.ID)
	c.crash(followers[0])
	c.crash(followers[1])

	// The leader still accepts the command, but alone it cannot commit it.
	index, _, ok := c.nodes[leader.ID].Submit("alone")
	if !ok {
		t.Fatal("leader refused the command")
	}
	time.Sleep(500 * time.Millisecond)
	if s := c.nodes[leader.ID].Status(); s.CommitIndex >= index {
		t.Fatalf("entry #%d committed with only 1 of 3 nodes: %+v", index, s)
	}

	// One follower back means a majority again: now it commits.
	c.restart(followers[0])
	c.waitApplied([]int{leader.ID, followers[0]}, "before", "alone")
}

func TestStateSurvivesFullRestart(t *testing.T) {
	c := newCluster(t, 3)
	c.submit("x")
	c.submit("y")
	c.waitApplied(c.running(), "x", "y")
	oldTerm := c.waitForLeader().Term

	for _, id := range c.running() {
		c.crash(id)
	}
	for id := 1; id <= 3; id++ {
		c.restart(id)
	}

	// Terms and logs come back from disk. The new leader's no-op commits
	// the old entries again and every node replays them.
	if s := c.waitForLeader(); s.Term <= oldTerm {
		t.Fatalf("term went back after restart: was %d, now %d", oldTerm, s.Term)
	}
	c.waitApplied(c.running(), "x", "y")
}

func TestUncommittedEntryIsOverwritten(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForLeader()
	c.submit("kept")
	c.waitApplied(c.running(), "kept")

	// The leader gets a command while cut off from both followers,
	// so it is only in the leader's own log. Then the leader crashes.
	followers := c.followersOf(old.ID)
	c.crash(followers[0])
	c.crash(followers[1])
	if _, _, ok := c.nodes[old.ID].Submit("lost"); !ok {
		t.Fatal("leader refused the command")
	}
	time.Sleep(100 * time.Millisecond)
	c.crash(old.ID)

	// The followers come back, elect a new leader and move on.
	c.restart(followers[0])
	c.restart(followers[1])
	c.submit("new")
	c.waitApplied(followers, "kept", "new")

	// The old leader rejoins: its "lost" entry conflicts with the new
	// leader's log and is deleted. It was never committed, so no node
	// ever applied it.
	c.restart(old.ID)
	c.waitApplied(c.running(), "kept", "new")
}
