// Package wal implements a write-ahead log: an append-only file of text records,
// one per line, each synced to disk before Append returns.
package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
)

// Log is an open write-ahead log. It is safe for use by multiple goroutines.
type Log struct {
	mu   sync.Mutex
	file *os.File
	// err is set after a failed write or sync. The log then refuses every later
	// Append, because the operating system may already have dropped the unsynced
	// data, so a retry could report success for a record that never reached disk.
	err error
}

// Open opens the log at path, creating it if it does not exist, and replays it
// by calling apply with every complete record in order.
//
// A final record with no trailing newline was cut off by a crash before it was
// acknowledged, so it is removed. If apply returns an error, Open stops and
// returns that error with the line number, and the server should not start.
func Open(path string, apply func(record string) error) (*Log, error) {
	// O_APPEND is not used because on Windows it forbids the Truncate below.
	// Instead, Open positions the file at the end of the last complete record.
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}

	complete, err := replay(file, path, apply)
	if err == nil {
		err = dropTornRecord(file, path, complete)
	}
	if err == nil {
		_, err = file.Seek(complete, io.SeekStart)
	}
	if err != nil {
		file.Close()
		return nil, err
	}
	return &Log{file: file}, nil
}

// replay calls apply for each complete line in file and returns the number of
// bytes those complete lines take up.
func replay(file *os.File, path string, apply func(record string) error) (int64, error) {
	reader := bufio.NewReader(file)
	var complete int64
	for lineNum := 1; ; lineNum++ {
		line, err := reader.ReadString('\n')
		if errors.Is(err, io.EOF) {
			return complete, nil
		}
		if err != nil {
			return 0, err
		}
		if err := apply(strings.TrimSuffix(line, "\n")); err != nil {
			return 0, fmt.Errorf("%s line %d: %w", path, lineNum, err)
		}
		complete += int64(len(line))
	}
}

// dropTornRecord cuts file back to its last complete line, so the next Append
// starts on a fresh line instead of being glued onto a half-written record.
func dropTornRecord(file *os.File, path string, complete int64) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() == complete {
		return nil
	}
	log.Printf("wal: removing %d bytes of incomplete record at end of %s", info.Size()-complete, path)
	if err := file.Truncate(complete); err != nil {
		return err
	}
	return file.Sync()
}

// Append writes record as one line and syncs it to disk before returning.
// Once Append has returned nil, the record survives a crash or power loss.
func (l *Log) Append(record string) error {
	if strings.Contains(record, "\n") {
		return errors.New("wal: record must not contain a newline")
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	if _, err := l.file.WriteString(record + "\n"); err != nil {
		l.err = fmt.Errorf("wal: write failed, log is no longer usable: %w", err)
		return l.err
	}
	if err := l.file.Sync(); err != nil {
		l.err = fmt.Errorf("wal: sync failed, log is no longer usable: %w", err)
		return l.err
	}
	return nil
}

// Close closes the log file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}
