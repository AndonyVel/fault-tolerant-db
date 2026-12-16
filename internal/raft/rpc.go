package raft

import (
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// RPCTransport sends Raft messages to peers over TCP using Go's net/rpc.
// It keeps one connection per peer, dials lazily, and drops a connection after
// any error so the next message reconnects. It is safe for concurrent use.
type RPCTransport struct {
	addrs   map[string]string // peer ID -> host:port
	timeout time.Duration

	mu      sync.Mutex
	clients map[string]*rpc.Client
}

// NewRPCTransport returns a transport that reaches each peer ID at the address
// in addrs, giving up on any single message after timeout.
func NewRPCTransport(addrs map[string]string, timeout time.Duration) *RPCTransport {
	return &RPCTransport{addrs: addrs, timeout: timeout, clients: map[string]*rpc.Client{}}
}

// RequestVote asks peer for its vote.
func (t *RPCTransport) RequestVote(peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	err := t.call(peer, "Raft.RequestVote", args, &reply)
	return reply, err
}

// AppendEntries sends a heartbeat to peer.
func (t *RPCTransport) AppendEntries(peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	err := t.call(peer, "Raft.AppendEntries", args, &reply)
	return reply, err
}

// Close closes every open connection.
func (t *RPCTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for peer, client := range t.clients {
		client.Close()
		delete(t.clients, peer)
	}
}

// call invokes method on peer and waits at most t.timeout for the reply.
func (t *RPCTransport) call(peer, method string, args, reply any) error {
	client, err := t.client(peer)
	if err != nil {
		return err
	}
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
			t.drop(peer, client)
		}
		return call.Error
	case <-time.After(t.timeout):
		t.drop(peer, client)
		return fmt.Errorf("raft: %s to %s timed out", method, peer)
	}
}

// client returns the open connection to peer, dialing a new one if needed.
func (t *RPCTransport) client(peer string) (*rpc.Client, error) {
	t.mu.Lock()
	if client, ok := t.clients[peer]; ok {
		t.mu.Unlock()
		return client, nil
	}
	addr, ok := t.addrs[peer]
	t.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("raft: unknown peer %q", peer)
	}

	// Dial without holding the lock, so a slow or dead peer doesn't block
	// messages to the others.
	conn, err := net.DialTimeout("tcp", addr, t.timeout)
	if err != nil {
		return nil, err
	}
	client := rpc.NewClient(conn)

	t.mu.Lock()
	defer t.mu.Unlock()
	if existing, ok := t.clients[peer]; ok {
		client.Close()
		return existing, nil
	}
	t.clients[peer] = client
	return client, nil
}

// drop closes client and forgets it, unless it was already replaced.
func (t *RPCTransport) drop(peer string, client *rpc.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[peer] == client {
		delete(t.clients, peer)
	}
	client.Close()
}

// Serve answers Raft messages from peers for node on ln until ln is closed.
func Serve(ln net.Listener, node *Node) error {
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &rpcHandler{node: node}); err != nil {
		return err
	}
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go server.ServeConn(conn)
	}
}

// rpcHandler exposes a Node's message handlers in the form net/rpc requires.
type rpcHandler struct {
	node *Node
}

// RequestVote is called by net/rpc when a peer asks for this node's vote.
func (h *rpcHandler) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	*reply = h.node.HandleRequestVote(args)
	return nil
}

// AppendEntries is called by net/rpc when the leader sends a heartbeat.
func (h *rpcHandler) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	*reply = h.node.HandleAppendEntries(args)
	return nil
}
