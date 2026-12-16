// Package snapshot saves and loads snapshots: files of text records, one per
// line, that rebuild the whole store as it was when a write-ahead log segment
// ended.
//
// A snapshot is named after the last log segment it covers (snapshot-000007.snap).
// It is written to a temporary file that is synced and then renamed into place,
// so a crash never leaves a half-written snapshot under a real name.
package snapshot

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AndonyVel/fault-tolerant-db/internal/fsutil"
)

// Save writes records as the snapshot covering every log segment up to and
// including through. When Save returns nil, the snapshot is safely on disk.
func Save(dir string, through uint64, records []string) error {
	final := path(dir, through)
	tmp := final + ".tmp"
	if err := writeSynced(tmp, records); err != nil {
		os.Remove(tmp)
		return err
	}
	// Rename replaces the name in one step: readers see no snapshot or the
	// complete one, never part of it.
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		return err
	}
	return fsutil.SyncDir(dir)
}

// writeSynced writes records to a new file at path, one per line, and syncs it to disk.
func writeSynced(path string, records []string) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()

	w := bufio.NewWriter(file)
	for _, record := range records {
		if strings.Contains(record, "\n") {
			return errors.New("snapshot: record must not contain a newline")
		}
		w.WriteString(record)
		w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return file.Close()
}

// Load finds the newest snapshot in dir and calls apply for each of its
// records in order. It returns the number of the last log segment the
// snapshot covers, or 0 if dir holds no snapshot.
func Load(dir string, apply func(record string) error) (uint64, error) {
	seqs, err := list(dir)
	if err != nil || len(seqs) == 0 {
		return 0, err
	}
	newest := seqs[len(seqs)-1]
	path := path(dir, newest)

	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	for lineNum := 1; ; lineNum++ {
		line, err := reader.ReadString('\n')
		if errors.Is(err, io.EOF) {
			if line != "" {
				return 0, fmt.Errorf("%s: ends with an incomplete record", path)
			}
			return newest, nil
		}
		if err != nil {
			return 0, err
		}
		if err := apply(strings.TrimSuffix(line, "\n")); err != nil {
			return 0, fmt.Errorf("%s line %d: %w", path, lineNum, err)
		}
	}
}

// RemoveOlder deletes every snapshot in dir older than through, and any
// temporary file left behind by a save that crashed.
func RemoveOlder(dir string, through uint64) error {
	seqs, err := list(dir)
	if err != nil {
		return err
	}
	var stale []string
	for _, seq := range seqs {
		if seq < through {
			stale = append(stale, path(dir, seq))
		}
	}
	tmps, err := filepath.Glob(filepath.Join(dir, "snapshot-*.snap.tmp"))
	if err != nil {
		return err
	}
	stale = append(stale, tmps...)
	if len(stale) == 0 {
		return nil
	}
	for _, p := range stale {
		if err := os.Remove(p); err != nil {
			return err
		}
	}
	return fsutil.SyncDir(dir)
}

// list returns the segment numbers of the snapshots in dir, in ascending order.
func list(dir string) ([]uint64, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "snapshot-*.snap"))
	if err != nil {
		return nil, err
	}
	seqs := make([]uint64, 0, len(paths))
	for _, p := range paths {
		var seq uint64
		if _, err := fmt.Sscanf(filepath.Base(p), "snapshot-%d.snap", &seq); err != nil {
			return nil, fmt.Errorf("snapshot: unexpected file %s", p)
		}
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs, nil
}

// path returns the file name of the snapshot covering segments up to through.
func path(dir string, through uint64) string {
	return filepath.Join(dir, fmt.Sprintf("snapshot-%06d.snap", through))
}
