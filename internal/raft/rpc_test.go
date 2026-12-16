package raft

import (
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// rpcNode is a node running over real TCP, as the server runs it.
type rpcNode struct {
	node      *Node
	ln        net.Listener
	transport *RPCTransport
}

// stop halts the node's timers and closes its listener, so it sends no more
// heartbeats. Connections already open may still be answered, but without
// heartbeats the other nodes time out and elect a new leader.
func (r *rpcNode) stop() {
	r.ln.Close()
	r.node.Stop()
	r.transport.Close()
}

func TestRPCClusterElectsNewLeaderWhenLeaderStops(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	listeners := map[string]net.Listener{}
	addrs := map[string]string{}
	for _, id := range ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = ln
		addrs[id] = ln.Addr().String()
	}

	dir := t.TempDir()
	nodes := map[string]*rpcNode{}
	for _, id := range ids {
		var peers []string
		peerAddrs := map[string]string{}
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
				peerAddrs[other] = addrs[other]
			}
		}
		transport := NewRPCTransport(peerAddrs, testElection)
		node, err := New(Config{
			ID:                id,
			Peers:             peers,
			Transport:         transport,
			StatePath:         filepath.Join(dir, id+".state"),
			HeartbeatInterval: testHeartbeat,
			ElectionTimeout:   testElection,
		})
		if err != nil {
			t.Fatal(err)
		}
		go Serve(listeners[id], node)
		node.Start()
		nodes[id] = &rpcNode{node: node, ln: listeners[id], transport: transport}
	}
	stopped := map[string]bool{}
	t.Cleanup(func() {
		for id, n := range nodes {
			if !stopped[id] {
				n.stop()
			}
		}
	})

	leader, term := waitForRPCLeader(t, nodes, ids)

	nodes[leader].stop()
	stopped[leader] = true
	var rest []string
	for _, id := range ids {
		if id != leader {
			rest = append(rest, id)
		}
	}
	newLeader, newTerm := waitForRPCLeader(t, nodes, rest)
	if newLeader == leader || newTerm <= term {
		t.Errorf("after stopping %s (term %d), leader is %s in term %d", leader, term, newLeader, newTerm)
	}
}

// waitForRPCLeader waits until the nodes in among agree on one leader among them.
func waitForRPCLeader(t *testing.T, nodes map[string]*rpcNode, among []string) (string, uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		first := nodes[among[0]].node.Status()
		agreed := first.LeaderID != "" && contains(among, first.LeaderID)
		for _, id := range among {
			s := nodes[id].node.Status()
			if s.Term != first.Term || s.LeaderID != first.LeaderID {
				agreed = false
			}
		}
		if agreed {
			return first.LeaderID, first.Term
		}
		time.Sleep(5 * time.Millisecond)
	}
	var states []string
	for _, id := range among {
		states = append(states, fmt.Sprintf("%+v", nodes[id].node.Status()))
	}
	t.Fatalf("no agreed leader among %v: %v", among, states)
	return "", 0
}
