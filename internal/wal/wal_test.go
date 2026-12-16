package wal

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// openAndCollect opens the log in dir and returns it with every record it replayed.
func openAndCollect(t *testing.T, dir string, after uint64) (*Log, []string) {
	t.Helper()
	var records []string
	l, err := Open(dir, after, func(record string) error {
		records = append(records, record)
		return nil
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l, records
}

// appendAll appends each record to l, failing the test on any error.
func appendAll(t *testing.T, l *Log, records ...string) {
	t.Helper()
	for _, record := range records {
		if err := l.Append(record); err != nil {
			t.Fatalf("Append(%q): %v", record, err)
		}
	}
}

func TestAppendThenReplay(t *testing.T) {
	dir := t.TempDir()
	l, records := openAndCollect(t, dir, 0)
	if len(records) != 0 {
		t.Fatalf("new log replayed %q, want nothing", records)
	}

	want := []string{"SET a 1", `SET note "hello world"`, "DEL a"}
	appendAll(t, l, want...)
	l.Close()

	_, got := openAndCollect(t, dir, 0)
	if !slices.Equal(got, want) {
		t.Errorf("replayed %q, want %q", got, want)
	}
}

func TestTornFinalRecordIsRemoved(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(segmentPath(dir, 1), []byte("SET a 1\nSET b 2\nSET c"), 0o644); err != nil {
		t.Fatal(err)
	}

	l, got := openAndCollect(t, dir, 0)
	if want := []string{"SET a 1", "SET b 2"}; !slices.Equal(got, want) {
		t.Errorf("replayed %q, want %q", got, want)
	}

	// The next record must start on its own line, not be glued onto "SET c".
	appendAll(t, l, "SET d 4")
	l.Close()
	_, got = openAndCollect(t, dir, 0)
	if want := []string{"SET a 1", "SET b 2", "SET d 4"}; !slices.Equal(got, want) {
		t.Errorf("after append, replayed %q, want %q", got, want)
	}
}

func TestBadRecordStopsOpen(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(segmentPath(dir, 1), []byte("SET a 1\ngarbage\nSET b 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := Open(dir, 0, func(record string) error {
		if record == "garbage" {
			return errors.New("unknown command")
		}
		return nil
	})
	if err == nil {
		t.Fatal("Open succeeded with a corrupt record, want an error")
	}
	if !strings.Contains(err.Error(), "line 2") {
		t.Errorf("error %q does not name line 2", err)
	}
}

func TestAppendRejectsNewline(t *testing.T) {
	l, _ := openAndCollect(t, t.TempDir(), 0)
	if err := l.Append("SET a 1\nDEL a"); err == nil {
		t.Error("Append accepted a record containing a newline")
	}
}

func TestReplaySpansRotatedSegments(t *testing.T) {
	dir := t.TempDir()
	l, _ := openAndCollect(t, dir, 0)
	appendAll(t, l, "SET a 1")
	finished, err := l.Rotate()
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if finished != 1 {
		t.Errorf("Rotate finished segment %d, want 1", finished)
	}
	appendAll(t, l, "SET b 2")
	l.Close()

	_, got := openAndCollect(t, dir, 0)
	if want := []string{"SET a 1", "SET b 2"}; !slices.Equal(got, want) {
		t.Errorf("replayed %q, want %q", got, want)
	}
}

func TestOpenSkipsAndDeletesSnapshottedSegments(t *testing.T) {
	dir := t.TempDir()
	l, _ := openAndCollect(t, dir, 0)
	appendAll(t, l, "SET a 1")
	l.Rotate()
	appendAll(t, l, "SET b 2")
	l.Close()

	// Pretend a snapshot covers segment 1, and the server crashed before deleting it.
	_, got := openAndCollect(t, dir, 1)
	if want := []string{"SET b 2"}; !slices.Equal(got, want) {
		t.Errorf("replayed %q, want %q", got, want)
	}
	if _, err := os.Stat(segmentPath(dir, 1)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("segment 1 still exists after Open, err = %v", err)
	}
}

func TestMissingSegmentStopsOpen(t *testing.T) {
	dir := t.TempDir()
	for _, seq := range []uint64{1, 3} {
		if err := os.WriteFile(segmentPath(dir, seq), []byte("SET a 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_, err := Open(dir, 0, func(string) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "segment 2 is missing") {
		t.Errorf("Open error = %v, want segment 2 is missing", err)
	}
}

func TestTornRecordInEarlierSegmentStopsOpen(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(segmentPath(dir, 1), []byte("SET a 1\nSET b"), 0o644)
	os.WriteFile(segmentPath(dir, 2), []byte("SET c 3\n"), 0o644)

	_, err := Open(dir, 0, func(string) error { return nil })
	if err == nil || !strings.Contains(err.Error(), filepath.Base(segmentPath(dir, 1))) {
		t.Errorf("Open error = %v, want one naming segment 1", err)
	}
}
