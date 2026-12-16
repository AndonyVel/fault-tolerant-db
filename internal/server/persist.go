package server

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"

	"github.com/AndonyVel/fault-tolerant-db/internal/snapshot"
	"github.com/AndonyVel/fault-tolerant-db/internal/store"
	"github.com/AndonyVel/fault-tolerant-db/internal/wal"
)

// DefaultSnapshotEvery is how many writes the server logs between snapshots
// unless told otherwise.
const DefaultSnapshotEvery = 10000

// Open rebuilds the store from the newest snapshot and the write-ahead log in
// dir, then returns a Server that saves every write there and takes a new
// snapshot after every snapshotEvery writes.
//
// Open fails if any snapshot or log record cannot be applied: the server
// should not start on data it cannot trust.
func Open(dir string, snapshotEvery int) (*Server, error) {
	if snapshotEvery < 1 {
		return nil, errors.New("snapshotEvery must be at least 1")
	}
	st := store.New()
	apply := func(record string) error { return applyRecord(st, record) }

	through, err := snapshot.Load(dir, apply)
	if err != nil {
		return nil, err
	}
	w, err := wal.Open(dir, through, apply)
	if err != nil {
		return nil, err
	}
	return &Server{dir: dir, store: st, wal: w, snapshotEvery: snapshotEvery}, nil
}

// Keys returns the number of keys the server currently holds.
func (s *Server) Keys() int {
	return s.store.Len()
}

// Close stops accepting writes, waits for any snapshot still being saved, and
// closes the write-ahead log.
func (s *Server) Close() error {
	s.writeMu.Lock()
	s.closed = true
	s.writeMu.Unlock()

	s.background.Wait()
	return s.wal.Close()
}

// applyRecord applies one record, a SET or DEL command line, to st. The same
// function applies live writes and rebuilds the store from snapshots and the
// log, so every path interprets a record the same way.
func applyRecord(st *store.Store, record string) error {
	cmd, err := parseCommand(record)
	if err != nil {
		return err
	}
	switch cmd.name {
	case "SET":
		st.Set(cmd.key, cmd.value)
		return nil
	case "DEL":
		return st.Delete(cmd.key)
	}
	return fmt.Errorf("%s is not a write command", cmd.name)
}

// setRecord returns the SET command that recreates key with exactly value.
// The value is always quoted, because the parser removes one pair of quotes
// and trims spaces; quoting keeps empty, padded and quoted values intact.
func setRecord(key, value string) string {
	return `SET ` + key + ` "` + value + `"`
}

// write saves a SET or DEL to the write-ahead log, then applies it to the store.
// The client only hears OK once the record is safely on disk.
func (s *Server) write(cmd command, record string) string {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.closed {
		return "ERR server is shutting down"
	}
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
	if err := applyRecord(s.store, record); err != nil {
		return "ERR " + err.Error()
	}

	s.sinceSnapshot++
	if s.sinceSnapshot >= s.snapshotEvery && !s.snapshotting {
		s.startSnapshot()
	}
	return "OK"
}

// startSnapshot copies the store, switches the log to a new segment, and saves
// the copy as a snapshot in the background. It must be called with writeMu
// held: no write can land between the copy and the switch, so the snapshot
// holds exactly the writes in the segments it covers.
func (s *Server) startSnapshot() {
	s.sinceSnapshot = 0
	through, err := s.wal.Rotate()
	if err != nil {
		log.Printf("snapshot skipped: %v", err)
		return
	}
	data := s.store.Copy()

	s.snapshotting = true
	s.background.Add(1)
	go func() {
		defer s.background.Done()
		if err := s.saveSnapshot(through, data); err != nil {
			log.Printf("snapshot failed, log kept: %v", err)
		}
		s.writeMu.Lock()
		s.snapshotting = false
		s.writeMu.Unlock()
	}()
}

// saveSnapshot writes data as the snapshot covering log segments up to
// through, then deletes the segments and older snapshots it replaces.
// Each step only removes files once the step before it is safely on disk,
// so a crash at any point leaves enough to rebuild the same data.
func (s *Server) saveSnapshot(through uint64, data map[string]string) error {
	records := make([]string, 0, len(data))
	for _, key := range slices.Sorted(maps.Keys(data)) {
		records = append(records, setRecord(key, data[key]))
	}
	if err := snapshot.Save(s.dir, through, records); err != nil {
		return err
	}
	if err := wal.RemoveThrough(s.dir, through); err != nil {
		return err
	}
	return snapshot.RemoveOlder(s.dir, through)
}
