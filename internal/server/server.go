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

	"github.com/AndonyVel/fault-tolerant-db/internal/store"
	"github.com/AndonyVel/fault-tolerant-db/internal/wal"
)

// Server accepts TCP connections and serves GET, SET and DEL commands against a Store.
// Every SET and DEL is saved to a write-ahead log before it is applied.
type Server struct {
	store *store.Store
	wal   *wal.Log

	// writeMu is held while a write is logged and applied, so writes reach the
	// log and the store in the same order and replaying the log rebuilds exactly
	// the data clients saw.
	writeMu sync.Mutex
}

// New returns a Server that keeps data in s and saves every write to w.
// s should already hold the data replayed from w.
func New(s *store.Store, w *wal.Log) *Server {
	return &Server{store: s, wal: w}
}

// ApplyRecord applies one write-ahead log record, a SET or DEL command line, to s.
// The server uses it both for live writes and to rebuild the store on startup,
// so both paths always interpret a record the same way.
func ApplyRecord(s *store.Store, record string) error {
	cmd, err := parseCommand(record)
	if err != nil {
		return err
	}
	switch cmd.name {
	case "SET":
		s.Set(cmd.key, cmd.value)
		return nil
	case "DEL":
		return s.Delete(cmd.key)
	}
	return fmt.Errorf("%s is not a write command", cmd.name)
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
		return s.write(cmd, strings.TrimSpace(line))
	}
	return "ERR unknown command"
}

// write saves a SET or DEL to the write-ahead log, then applies it to the store.
// The client only hears OK once the record is safely on disk.
func (s *Server) write(cmd command, record string) string {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// Deleting a missing key changes nothing, so there is nothing to log.
	if cmd.name == "DEL" {
		if _, err := s.store.Get(cmd.key); errors.Is(err, store.ErrNotFound) {
			return "NOT_FOUND"
		}
	}

	if err := s.wal.Append(record); err != nil {
		log.Printf("write not saved: %v", err)
		return "ERR write could not be saved"
	}
	if err := ApplyRecord(s.store, record); err != nil {
		return "ERR " + err.Error()
	}
	return "OK"
}
