// Package raft implements leader election from the Raft consensus algorithm.
//
// Every node starts as a follower. A follower that hears nothing from a leader
// for a randomized election timeout becomes a candidate: it starts a new term,
// votes for itself and asks its peers for their votes. A candidate that gets
// votes from a majority of the cluster becomes leader and sends regular
// heartbeats so the others stay followers. A node that sees a higher term than
// its own adopts it and steps down to follower. Because each node votes at most
// once per term and any two majorities overlap, a term has at most one leader.
package raft

import "time"

// Role is the part a node currently plays in the cluster.
type Role int

// The three roles a node can be in.
const (
	Follower Role = iota
	Candidate
	Leader
)

// String returns the role's name, such as "leader".
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// RequestVoteArgs is a candidate's request for a vote in Term.
type RequestVoteArgs struct {
	Term        uint64
	CandidateID string
}

// RequestVoteReply answers a RequestVote. Term lets an out-of-date candidate
// learn the current term and step down.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader of Term. With no log entries, as here,
// it is a heartbeat telling followers the leader is alive.
type AppendEntriesArgs struct {
	Term     uint64
	LeaderID string
}

// AppendEntriesReply answers an AppendEntries. Success is false if the sender's
// term is out of date, and Term tells it the current one.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
}

// Transport delivers Raft messages to other nodes, identified by node ID.
// It returns an error if the peer cannot be reached.
type Transport interface {
	RequestVote(peer string, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// Status is a snapshot of a node's view of the cluster.
type Status struct {
	ID       string
	Role     Role
	Term     uint64
	LeaderID string // empty if this node does not know a leader for Term
}

// Default timings, from the Raft paper: a heartbeat every 50 ms and elections
// after 150-300 ms of silence, so a new leader takes over in about a third of
// a second.
const (
	DefaultHeartbeat       = 50 * time.Millisecond
	DefaultElectionTimeout = 150 * time.Millisecond
)
