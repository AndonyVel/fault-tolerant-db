package raft

import (
	"path/filepath"
	"testing"
	"time"
)

func TestElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	leader, term := c.waitForLeader(c.ids...)
	if term == 0 {
		t.Errorf("leader %s elected in term 0", leader)
	}
}

func TestLeaderStaysWhileHealthy(t *testing.T) {
	c := newCluster(t, 3)
	leader, term := c.waitForLeader(c.ids...)

	// With heartbeats arriving, nobody should time out and start an election.
	time.Sleep(10 * testElection)
	again, termAgain := c.waitForLeader(c.ids...)
	if again != leader || termAgain != term {
		t.Errorf("leadership changed from %s (term %d) to %s (term %d) with no failures",
			leader, term, again, termAgain)
	}
}

func TestNewLeaderAfterLeaderIsCutOff(t *testing.T) {
	c := newCluster(t, 3)
	oldLeader, oldTerm := c.waitForLeader(c.ids...)

	rest := c.others(oldLeader)
	c.nw.partition(rest)
	newLeader, newTerm := c.waitForLeader(rest...)
	if newTerm <= oldTerm {
		t.Errorf("new leader %s has term %d, want more than %d", newLeader, newTerm, oldTerm)
	}

	// Cut off from everyone, the old leader hasn't heard of the new term and
	// still believes it leads. This is why, from Stage 4, a leader will need a
	// majority to acknowledge each write.
	if s := c.nodes[oldLeader].Status(); s.Role != Leader || s.Term != oldTerm {
		t.Errorf("isolated old leader is %v in term %d, want leader in term %d", s.Role, s.Term, oldTerm)
	}

	// Once reconnected, it sees the higher term and steps down.
	c.nw.heal()
	leader, _ := c.waitForLeader(c.ids...)
	if leader == oldLeader {
		t.Errorf("old leader %s took over again; want it to follow %s", oldLeader, newLeader)
	}
}

func TestMinorityCannotElectLeader(t *testing.T) {
	c := newCluster(t, 3)
	leader, _ := c.waitForLeader(c.ids...)
	loner := c.others(leader)[0]
	termBefore := c.nodes[loner].Status().Term

	c.nw.partition(c.others(loner))
	time.Sleep(10 * testElection)

	s := c.nodes[loner].Status()
	if s.Role == Leader {
		t.Fatalf("%s became leader with only its own vote", loner)
	}
	if s.Term <= termBefore {
		t.Errorf("isolated %s stayed in term %d; want it to keep starting elections", loner, s.Term)
	}
}

func TestFiveNodesSurviveTwoFailures(t *testing.T) {
	c := newCluster(t, 5)
	leader, _ := c.waitForLeader(c.ids...)

	// Cut off the leader and one follower: three of five is still a majority.
	follower := c.others(leader)[0]
	rest := c.others(leader, follower)
	c.nw.partition(rest)
	c.waitForLeader(rest...)
}

func TestRejoiningNodeDoesNotDisruptAfterHeal(t *testing.T) {
	c := newCluster(t, 3)
	c.waitForLeader(c.ids...)
	c.nw.partition([]string{"n1"}, []string{"n2"}, []string{"n3"})
	time.Sleep(5 * testElection)

	// Every node campaigned alone in rising terms. Once healed, the cluster
	// must still settle on a single leader everyone agrees on.
	c.nw.heal()
	c.waitForLeader(c.ids...)
}

func TestVoteSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "n1.state")
	cfg := Config{
		ID:                "n1",
		Peers:             []string{"n2", "n3"},
		StatePath:         path,
		HeartbeatInterval: testHeartbeat,
		ElectionTimeout:   testElection,
	}
	node, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reply := node.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "n2"}); !reply.VoteGranted {
		t.Fatal("first vote in term 5 was refused")
	}

	// After a restart, the node must remember it already voted in term 5.
	restarted, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reply := restarted.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "n3"}); reply.VoteGranted {
		t.Error("restarted node voted twice in term 5")
	}
	if reply := restarted.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "n2"}); !reply.VoteGranted {
		t.Error("restarted node refused to repeat its vote for the same candidate")
	}
}

func TestStaleTermsAreRejected(t *testing.T) {
	node, err := New(Config{
		ID:                "n1",
		Peers:             []string{"n2"},
		StatePath:         filepath.Join(t.TempDir(), "n1.state"),
		HeartbeatInterval: testHeartbeat,
		ElectionTimeout:   testElection,
	})
	if err != nil {
		t.Fatal(err)
	}
	node.HandleAppendEntries(AppendEntriesArgs{Term: 7, LeaderID: "n2"})

	if reply := node.HandleRequestVote(RequestVoteArgs{Term: 6, CandidateID: "n2"}); reply.VoteGranted || reply.Term != 7 {
		t.Errorf("vote request from term 6 got %+v, want refusal with term 7", reply)
	}
	if reply := node.HandleAppendEntries(AppendEntriesArgs{Term: 6, LeaderID: "n2"}); reply.Success || reply.Term != 7 {
		t.Errorf("heartbeat from term 6 got %+v, want rejection with term 7", reply)
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	c := newCluster(t, 1)
	if leader, _ := c.waitForLeader("n1"); leader != "n1" {
		t.Errorf("leader = %s, want n1", leader)
	}
}
