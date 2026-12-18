// Package server exposes a store over TCP using a simple line-based text protocol.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/AndonyVel/fault-tolerant-db/internal/raft"
	"github.com/AndonyVel/fault-tolerant-db/internal/store"
	"github.com/AndonyVel/fault-tolerant-db/internal/wal"
)

// Server accepts TCP connections and serves GET, SET, DEL and STATUS commands against a Store.
// Every SET and DEL is saved to a write-ahead log before it is applied, and the
// log is compacted into a snapshot every few thousand writes.
type Server struct {
	dir           string
	store         *store.Store
	wal           *wal.Log
	snapshotEvery int

	// writeMu is held while a write is logged and applied, so writes reach the
	// log and the store in the same order and replaying the log rebuilds exactly
	// the data clients saw. It also guards the fields below.
	writeMu       sync.Mutex
	sinceSnapshot int  // writes logged since the last snapshot started
	snapshotting  bool // a snapshot is being saved in the background
	closed        bool

	// background tracks the goroutine saving a snapshot, so Close can wait for it.
	background sync.WaitGroup

	// node is this server's place in a Raft cluster, or nil when it runs alone.
	node *raft.Node
}

// JoinCluster makes the server answer STATUS from node and accept writes only
// while node is the cluster's leader. Call it before Serve.
func (s *Server) JoinCluster(node *raft.Node) {
	s.node = node
}

// Bounds for the pause after a failed Accept. The pause doubles after each
// consecutive failure so an overloaded server does not spin on errors.
const (
	minAcceptBackoff = 5 * time.Millisecond
	maxAcceptBackoff = time.Second
)

// Serve accepts connections on ln and handles each one in its own goroutine.
// A failed Accept, such as running out of file descriptors, is logged and
// retried after a pause, so clients already connected keep being served.
// Serve returns once ln is closed.
func (s *Server) Serve(ln net.Listener) {
	var backoff time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if backoff == 0 {
				backoff = minAcceptBackoff
			} else {
				backoff = min(backoff*2, maxAcceptBackoff)
			}
			log.Printf("accept: %v; retrying in %v", err, backoff)
			time.Sleep(backoff)
			continue
		}
		backoff = 0
		go s.handleConn(conn)
	}
}

// handleConn reads commands from conn one line at a time and writes one reply line for each.
func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		reply := s.execute(scanner.Text())
		if _, err := fmt.Fprintln(conn, reply); err != nil {
			return
		}
	}
}

// execute runs one line of client input against the store and returns the reply.
func (s *Server) execute(line string) string {
	cmd, err := parseCommand(line)
	if err != nil {
		return "ERR " + err.Error()
	}

	switch cmd.name {
	case "GET":
		value, err := s.store.Get(cmd.key)
		if errors.Is(err, store.ErrNotFound) {
			return "NOT_FOUND"
		}
		return "VALUE " + value
	case "SET", "DEL":
		if reply, ok := s.checkLeader(); !ok {
			return reply
		}
		return s.write(cmd, strings.TrimSpace(line))
	case "STATUS":
		return s.status()
	}
	return "ERR unknown command"
}

// checkLeader reports whether this server may accept a write. If not, it
// returns the error reply naming the leader, when one is known.
func (s *Server) checkLeader() (string, bool) {
	if s.node == nil {
		return "", true
	}
	st := s.node.Status()
	if st.Role == raft.Leader {
		return "", true
	}
	if st.LeaderID == "" {
		return "ERR not leader; no leader elected yet", false
	}
	return "ERR not leader; leader is " + st.LeaderID, false
}

// status describes this server's place in the cluster, such as
// "STATUS id=node1 role=leader term=3 leader=node1".
func (s *Server) status() string {
	if s.node == nil {
		return "ERR not part of a cluster"
	}
	st := s.node.Status()
	leader := st.LeaderID
	if leader == "" {
		leader = "none"
	}
	return fmt.Sprintf("STATUS id=%s role=%s term=%d leader=%s", st.ID, st.Role, st.Term, leader)
}
