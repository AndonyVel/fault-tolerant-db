package raft

import (
	"errors"
	"log"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

// Config describes one node and the cluster it belongs to.
type Config struct {
	// ID names this node. It must be unique in the cluster and contain no spaces.
	ID string
	// Peers lists the IDs of every other node in the cluster.
	Peers []string
	// Transport delivers messages to peers.
	Transport Transport
	// StatePath is the file where the node keeps its term and vote across restarts.
	StatePath string
	// HeartbeatInterval is how often a leader tells followers it is alive.
	HeartbeatInterval time.Duration
	// ElectionTimeout is the shortest time a follower waits without hearing
	// from a leader before starting an election. Each wait is picked at random
	// between ElectionTimeout and twice ElectionTimeout, so nodes rarely time
	// out together and split the vote.
	ElectionTimeout time.Duration
}

// Node is one member of a Raft cluster. It is safe for use by multiple goroutines.
type Node struct {
	cfg Config

	mu       sync.Mutex
	role     Role
	term     uint64 // saved to disk before use
	votedFor string // saved to disk before use; empty if no vote this term
	leaderID string
	votes    int // votes received in the current election

	electionDeadline time.Time
	lastHeartbeat    time.Time

	stop    chan struct{}
	stopped sync.WaitGroup
}

// New creates a follower from cfg, restoring its term and vote from cfg.StatePath.
// Call Start to begin taking part in elections.
func New(cfg Config) (*Node, error) {
	if cfg.ID == "" || strings.ContainsAny(cfg.ID, " \t\n") || cfg.ID == noVote {
		return nil, errors.New("raft: ID must be non-empty, have no spaces and not be \"-\"")
	}
	if cfg.HeartbeatInterval <= 0 || cfg.ElectionTimeout <= cfg.HeartbeatInterval {
		return nil, errors.New("raft: need 0 < HeartbeatInterval < ElectionTimeout")
	}
	term, votedFor, err := loadState(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	return &Node{cfg: cfg, role: Follower, term: term, votedFor: votedFor}, nil
}

// Start begins the node's timers in a background goroutine. A node with no
// peers is a cluster of one and elects itself straight away.
func (n *Node) Start() {
	n.mu.Lock()
	n.resetElectionDeadlineLocked()
	if len(n.cfg.Peers) == 0 {
		n.electionDeadline = time.Now()
	}
	n.mu.Unlock()

	n.stop = make(chan struct{})
	n.stopped.Add(1)
	go n.run()
}

// Stop halts the node's timers and waits for them to finish.
func (n *Node) Stop() {
	close(n.stop)
	n.stopped.Wait()
}

// Status reports the node's current role, term and known leader.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.cfg.ID, Role: n.role, Term: n.term, LeaderID: n.leaderID}
}

// run checks the node's timers on a short tick until Stop is called.
func (n *Node) run() {
	defer n.stopped.Done()
	ticker := time.NewTicker(max(n.cfg.HeartbeatInterval/5, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case now := <-ticker.C:
			n.tick(now)
		}
	}
}

// tick sends heartbeats if this node leads and one is due, or starts an
// election if it does not lead and has heard nothing for too long.
func (n *Node) tick(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.role == Leader && now.Sub(n.lastHeartbeat) >= n.cfg.HeartbeatInterval:
		n.sendHeartbeatsLocked()
	case n.role != Leader && now.After(n.electionDeadline):
		n.startElectionLocked()
	}
}

// startElectionLocked makes this node a candidate in a new term, votes for
// itself and asks every peer for a vote.
func (n *Node) startElectionLocked() {
	n.resetElectionDeadlineLocked()
	if err := n.saveLocked(n.term+1, n.cfg.ID); err != nil {
		log.Printf("%s: cannot start election: %v", n.cfg.ID, err)
		return
	}
	n.role = Candidate
	n.leaderID = ""
	n.votes = 1
	log.Printf("%s: starting election for term %d", n.cfg.ID, n.term)
	if n.votes >= n.majority() {
		n.becomeLeaderLocked()
		return
	}

	args := RequestVoteArgs{Term: n.term, CandidateID: n.cfg.ID}
	for _, peer := range n.cfg.Peers {
		go n.requestVote(peer, args)
	}
}

// requestVote asks peer for its vote and counts the answer if this node is
// still campaigning in the same term.
func (n *Node) requestVote(peer string, args RequestVoteArgs) {
	reply, err := n.cfg.Transport.RequestVote(peer, args)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.term {
		n.stepDownLocked(reply.Term)
		return
	}
	if n.role != Candidate || n.term != args.Term || !reply.VoteGranted {
		return
	}
	n.votes++
	if n.votes >= n.majority() {
		n.becomeLeaderLocked()
	}
}

// becomeLeaderLocked makes this node leader of its current term and sends
// heartbeats at once, so other nodes stop campaigning.
func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.cfg.ID
	log.Printf("%s: became leader for term %d", n.cfg.ID, n.term)
	n.sendHeartbeatsLocked()
}

// sendHeartbeatsLocked sends an empty AppendEntries to every peer.
func (n *Node) sendHeartbeatsLocked() {
	n.lastHeartbeat = time.Now()
	args := AppendEntriesArgs{Term: n.term, LeaderID: n.cfg.ID}
	for _, peer := range n.cfg.Peers {
		go n.sendHeartbeat(peer, args)
	}
}

// sendHeartbeat sends one heartbeat and steps down if the peer knows a newer term.
func (n *Node) sendHeartbeat(peer string, args AppendEntriesArgs) {
	reply, err := n.cfg.Transport.AppendEntries(peer, args)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.term {
		n.stepDownLocked(reply.Term)
	}
}

// HandleRequestVote answers a candidate asking for this node's vote.
// A node votes at most once per term, for the first candidate that asks.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term > n.term {
		n.stepDownLocked(args.Term)
	}
	if args.Term != n.term {
		return RequestVoteReply{Term: n.term}
	}
	if n.votedFor != "" && n.votedFor != args.CandidateID {
		return RequestVoteReply{Term: n.term}
	}
	if err := n.saveLocked(n.term, args.CandidateID); err != nil {
		log.Printf("%s: cannot record vote: %v", n.cfg.ID, err)
		return RequestVoteReply{Term: n.term}
	}
	// Granting a vote counts as hearing from the cluster: give the candidate
	// time to win before starting a competing election.
	n.resetElectionDeadlineLocked()
	return RequestVoteReply{Term: n.term, VoteGranted: true}
}

// HandleAppendEntries accepts a heartbeat from the leader of args.Term.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term > n.term {
		n.stepDownLocked(args.Term)
	}
	if args.Term != n.term {
		return AppendEntriesReply{Term: n.term}
	}
	// A leader exists for this term, so this node is one of its followers,
	// even if it was campaigning in the same term.
	if n.role != Follower {
		n.stepDownLocked(args.Term)
	}
	if n.leaderID != args.LeaderID {
		n.leaderID = args.LeaderID
		log.Printf("%s: following %s in term %d", n.cfg.ID, args.LeaderID, n.term)
	}
	n.resetElectionDeadlineLocked()
	return AppendEntriesReply{Term: n.term, Success: true}
}

// stepDownLocked makes this node a follower, adopting term if it is newer
// than the current one. A newer term starts with no vote and no known leader.
func (n *Node) stepDownLocked(term uint64) {
	if term > n.term {
		if err := n.saveLocked(term, ""); err != nil {
			log.Printf("%s: cannot adopt term %d: %v", n.cfg.ID, term, err)
			return
		}
		n.leaderID = ""
	}
	if n.role != Follower {
		log.Printf("%s: stepping down to follower in term %d", n.cfg.ID, n.term)
		n.role = Follower
		// A leader never uses its election timer, so it may have expired long
		// ago. Without a fresh one, a leader rejoining after being cut off would
		// start an election on its next tick and depose the healthy new leader.
		n.resetElectionDeadlineLocked()
	}
}

// saveLocked records term and votedFor on disk, then in memory. If the disk
// write fails, memory is left unchanged so the node never acts on a term or
// vote it could forget.
func (n *Node) saveLocked(term uint64, votedFor string) error {
	if err := saveState(n.cfg.StatePath, term, votedFor); err != nil {
		return err
	}
	n.term, n.votedFor = term, votedFor
	return nil
}

// resetElectionDeadlineLocked picks a new random election timeout starting now.
func (n *Node) resetElectionDeadlineLocked() {
	timeout := n.cfg.ElectionTimeout + rand.N(n.cfg.ElectionTimeout)
	n.electionDeadline = time.Now().Add(timeout)
}

// majority is the number of votes needed to win an election: more than half
// of the whole cluster, counting this node.
func (n *Node) majority() int {
	return (len(n.cfg.Peers)+1)/2 + 1
}
