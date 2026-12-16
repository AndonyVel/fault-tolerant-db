package raft

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Test timings: fast enough for quick tests, with a 10x gap between heartbeat
// and election timeout so a slow CI machine doesn't cause spurious elections.
const (
	testHeartbeat = 10 * time.Millisecond
	testElection  = 100 * time.Millisecond
)

var errUnreachable = errors.New("unreachable")

// network is an in-memory Transport for tests. It delivers a message by calling
// the target node's handler directly. Nodes are placed in groups and can only
// reach nodes in the same group, which simulates crashes and network partitions.
type network struct {
	mu    sync.Mutex
	nodes map[string]*Node
	group map[string]int
}

// route returns the node to deliver to, if from can currently reach to.
func (nw *network) route(from, to string) (*Node, bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	target, ok := nw.nodes[to]
	return target, ok && nw.group[from] == nw.group[to]
}

// partition splits the network so that nodes can only reach others in the
// same list. Nodes not listed are cut off from everyone.
func (nw *network) partition(groups ...[]string) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	next := len(groups) + 1
	for id := range nw.group {
		nw.group[id] = next
		next++
	}
	for g, ids := range groups {
		for _, id := range ids {
			nw.group[id] = g + 1
		}
	}
}

// heal reconnects every node to every other.
func (nw *network) heal() {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for id := range nw.group {
		nw.group[id] = 0
	}
}

// endpoint is one node's view of the network: the Transport it sends through.
type endpoint struct {
	nw   *network
	from string
}

func (e endpoint) RequestVote(peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	target, ok := e.nw.route(e.from, peer)
	if !ok {
		return RequestVoteReply{}, errUnreachable
	}
	return target.HandleRequestVote(args), nil
}

func (e endpoint) AppendEntries(peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	target, ok := e.nw.route(e.from, peer)
	if !ok {
		return AppendEntriesReply{}, errUnreachable
	}
	return target.HandleAppendEntries(args), nil
}

// cluster is a set of running nodes connected by an in-memory network.
type cluster struct {
	t     *testing.T
	nw    *network
	ids   []string
	nodes map[string]*Node
}

// newCluster starts size nodes named n1, n2, ... and stops them when the test ends.
func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{
		t:     t,
		nw:    &network{nodes: map[string]*Node{}, group: map[string]int{}},
		nodes: map[string]*Node{},
	}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	dir := t.TempDir()
	for _, id := range c.ids {
		var peers []string
		for _, other := range c.ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		node, err := New(Config{
			ID:                id,
			Peers:             peers,
			Transport:         endpoint{nw: c.nw, from: id},
			StatePath:         filepath.Join(dir, id+".state"),
			HeartbeatInterval: testHeartbeat,
			ElectionTimeout:   testElection,
		})
		if err != nil {
			t.Fatalf("New(%s): %v", id, err)
		}
		c.nodes[id] = node
		c.nw.nodes[id] = node
		c.nw.group[id] = 0
	}
	for _, node := range c.nodes {
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range c.nodes {
			node.Stop()
		}
	})
	return c
}

// waitForLeader waits until the nodes in among agree on a single leader
// (one of them) in the same term, and returns that leader's ID and term.
func (c *cluster) waitForLeader(among ...string) (string, uint64) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if leader, term, ok := c.agreedLeader(among); ok {
			return leader, term
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, id := range among {
		c.t.Logf("%+v", c.nodes[id].Status())
	}
	c.t.Fatalf("no agreed leader among %v", among)
	return "", 0
}

// agreedLeader reports the leader every node in among follows, if they agree.
func (c *cluster) agreedLeader(among []string) (string, uint64, bool) {
	first := c.nodes[among[0]].Status()
	leader, term := first.LeaderID, first.Term
	if leader == "" || !contains(among, leader) {
		return "", 0, false
	}
	for _, id := range among {
		s := c.nodes[id].Status()
		if s.Term != term || s.LeaderID != leader {
			return "", 0, false
		}
		if (s.Role == Leader) != (id == leader) {
			return "", 0, false
		}
	}
	return leader, term, true
}

// others returns every node ID except the given ones.
func (c *cluster) others(except ...string) []string {
	var ids []string
	for _, id := range c.ids {
		if !contains(except, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func contains(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}
