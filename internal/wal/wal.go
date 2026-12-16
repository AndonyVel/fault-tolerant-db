// Package wal implements a write-ahead log: an append-only sequence of text
// records, one per line, each synced to disk before Append returns.
//
// The log is split into numbered segment files (wal-000001.log, wal-000002.log, ...).
// Rotate starts a new segment, so that once a snapshot covers every older
// segment, RemoveThrough can delete them.
package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/AndonyVel/fault-tolerant-db/internal/fsutil"
)

// Log is an open write-ahead log. It is safe for use by multiple goroutines.
type Log struct {
	dir string

	mu   sync.Mutex
	file *os.File
	seq  uint64 // number of the segment being appended to
	// err is set after a failed write or sync. The log then refuses every later
	// Append, because the operating system may already have dropped the unsynced
	// data, so a retry could report success for a record that never reached disk.
	err error
}

// Open opens the log in dir and replays it by calling apply with every record,
// in order, from the segments numbered after the given one. Segments numbered
// up to and including after are already covered by a snapshot and are deleted.
// Pass 0 when there is no snapshot.
//
// A final record with no trailing newline was cut off by a crash before it was
// acknowledged, so it is removed. Any other problem, such as a record apply
// rejects or a missing segment, stops Open with an error naming the file and
// line, and the server should not start.
func Open(dir string, after uint64, apply func(record string) error) (*Log, error) {
	if err := RemoveThrough(dir, after); err != nil {
		return nil, err
	}
	seqs, err := segments(dir)
	if err != nil {
		return nil, err
	}

	l := &Log{dir: dir}
	if len(seqs) == 0 {
		if l.file, err = createSegment(dir, after+1); err != nil {
			return nil, err
		}
		l.seq = after + 1
		return l, nil
	}

	for i, seq := range seqs {
		if seq != after+1+uint64(i) {
			return nil, fmt.Errorf("wal: segment %d is missing", after+1+uint64(i))
		}
		last := i == len(seqs)-1
		file, err := replaySegment(dir, seq, last, apply)
		if err != nil {
			return nil, err
		}
		if last {
			l.file, l.seq = file, seq
		}
	}
	return l, nil
}

// replaySegment calls apply for each record in segment seq. For the last
// segment it removes a torn final record and returns the file open for
// appending; for earlier segments it closes the file and returns nil.
func replaySegment(dir string, seq uint64, last bool, apply func(record string) error) (*os.File, error) {
	path := segmentPath(dir, seq)
	// O_APPEND is not used because on Windows it forbids the Truncate below.
	// Instead, the file is positioned at the end of the last complete record.
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}

	complete, err := replay(file, path, apply)
	if err == nil {
		err = dropTornRecord(file, path, complete, last)
	}
	if err == nil && last {
		_, err = file.Seek(complete, io.SeekStart)
	}
	if err != nil || !last {
		file.Close()
		return nil, err
	}
	return file, nil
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
// Only the last segment can legitimately end mid-record; in an earlier one
// it means the file was damaged.
func dropTornRecord(file *os.File, path string, complete int64, last bool) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	torn := info.Size() - complete
	if torn == 0 {
		return nil
	}
	if !last {
		return fmt.Errorf("%s: ends with an incomplete record", path)
	}
	log.Printf("wal: removing %d bytes of incomplete record at end of %s", torn, path)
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

// Rotate finishes the current segment and starts appending to a new one.
// It returns the number of the finished segment: a snapshot of the data as it
// is right now covers every segment up to and including that number.
func (l *Log) Rotate() (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return 0, l.err
	}
	next, err := createSegment(l.dir, l.seq+1)
	if err != nil {
		return 0, err
	}
	finished := l.seq
	l.file.Close()
	l.file, l.seq = next, l.seq+1
	return finished, nil
}

// Close closes the current segment file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.file.Close()
}

// RemoveThrough deletes every segment in dir numbered up to and including seq.
// Call it only once a snapshot covering those segments is safely on disk.
func RemoveThrough(dir string, seq uint64) error {
	seqs, err := segments(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, s := range seqs {
		if s > seq {
			break
		}
		if err := os.Remove(segmentPath(dir, s)); err != nil {
			return err
		}
		removed = true
	}
	if !removed {
		return nil
	}
	return fsutil.SyncDir(dir)
}

// createSegment creates the empty segment file numbered seq and makes sure the
// new file itself survives a power loss.
func createSegment(dir string, seq uint64) (*os.File, error) {
	file, err := os.OpenFile(segmentPath(dir, seq), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	if err := fsutil.SyncDir(dir); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

// segments returns the numbers of the segment files in dir, in ascending order.
func segments(dir string) ([]uint64, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	if err != nil {
		return nil, err
	}
	seqs := make([]uint64, 0, len(paths))
	for _, p := range paths {
		var seq uint64
		if _, err := fmt.Sscanf(filepath.Base(p), "wal-%d.log", &seq); err != nil {
			return nil, fmt.Errorf("wal: unexpected file %s", p)
		}
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs, nil
}

// segmentPath returns the file name of segment seq, zero-padded so that
// segments sort in order.
func segmentPath(dir string, seq uint64) string {
	return filepath.Join(dir, fmt.Sprintf("wal-%06d.log", seq))
}
