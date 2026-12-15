// Package server exposes a store over TCP using a simple line-based text protocol.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/AndonyVel/fault-tolerant-db/internal/store"
)

// Server accepts TCP connections and serves GET, SET and DEL commands against a Store.
type Server struct {
	store *store.Store
}

// New returns a Server that reads and writes data in s.
func New(s *store.Store) *Server {
	return &Server{store: s}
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
	case "SET":
		s.store.Set(cmd.key, cmd.value)
		return "OK"
	case "GET":
		value, err := s.store.Get(cmd.key)
		if errors.Is(err, store.ErrNotFound) {
			return "NOT_FOUND"
		}
		return "VALUE " + value
	case "DEL":
		if err := s.store.Delete(cmd.key); errors.Is(err, store.ErrNotFound) {
			return "NOT_FOUND"
		}
		return "OK"
	}
	return "ERR unknown command"
}
