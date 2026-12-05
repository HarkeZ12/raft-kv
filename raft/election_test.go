package raft

import (
	"testing"
	"time"
)

func TestElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	first := c.waitForLeader()

	// With no failures the leader must stay the same: heartbeats keep
	// followers from starting new elections.
	time.Sleep(1 * time.Second)
	again := c.waitForLeader()
	if again.ID != first.ID || again.Term != first.Term {
		t.Fatalf("leader changed without failures: %+v -> %+v", first, again)
	}
}

func TestNewLeaderAfterCrash(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForLeader()

	c.crash(old.ID)
	next := c.waitForLeader()
	if next.ID == old.ID || next.Term <= old.Term {
		t.Fatalf("expected a new leader in a later term, old %+v new %+v", old, next)
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForLeader()

	// Crash the leader and one follower. The surviving follower keeps
	// starting elections but can never collect 2 of 3 votes.
	// (Crashing two followers instead would leave the old leader running:
	// it does not notice it is alone and still believes it leads, which
	// Raft allows. It just cannot commit anything without a majority.)
	c.crash(leader.ID)
	for id := range c.nodes {
		c.crash(id)
		break
	}
	time.Sleep(1 * time.Second)
	for _, n := range c.nodes {
		if s := n.Status(); s.State == Leader {
			t.Fatalf("node %d is leader alone in term %d without a majority", s.ID, s.Term)
		}
	}
}

func TestCrashedNodeRejoinsAsFollower(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForLeader()

	c.crash(old.ID)
	next := c.waitForLeader()

	c.restart(old.ID)
	final := c.waitForLeader()
	if final.ID != next.ID {
		t.Fatalf("restarted node took over leadership: before %+v after %+v", next, final)
	}
}
