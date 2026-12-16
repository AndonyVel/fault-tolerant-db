package wal

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// openAndCollect opens the log at path and returns it with every record it replayed.
func openAndCollect(t *testing.T, path string) (*Log, []string) {
	t.Helper()
	var records []string
	l, err := Open(path, func(record string) error {
		records = append(records, record)
		return nil
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l, records
}

func TestAppendThenReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	l, records := openAndCollect(t, path)
	if len(records) != 0 {
		t.Fatalf("new log replayed %q, want nothing", records)
	}

	want := []string{"SET a 1", `SET note "hello world"`, "DEL a"}
	for _, record := range want {
		if err := l.Append(record); err != nil {
			t.Fatalf("Append(%q): %v", record, err)
		}
	}
	l.Close()

	_, got := openAndCollect(t, path)
	if !slices.Equal(got, want) {
		t.Errorf("replayed %q, want %q", got, want)
	}
}

func TestTornFinalRecordIsRemoved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	if err := os.WriteFile(path, []byte("SET a 1\nSET b 2\nSET c"), 0o644); err != nil {
		t.Fatal(err)
	}

	l, got := openAndCollect(t, path)
	if want := []string{"SET a 1", "SET b 2"}; !slices.Equal(got, want) {
		t.Errorf("replayed %q, want %q", got, want)
	}

	// The next record must start on its own line, not be glued onto "SET c".
	if err := l.Append("SET d 4"); err != nil {
		t.Fatalf("Append: %v", err)
	}
	l.Close()
	_, got = openAndCollect(t, path)
	if want := []string{"SET a 1", "SET b 2", "SET d 4"}; !slices.Equal(got, want) {
		t.Errorf("after append, replayed %q, want %q", got, want)
	}
}

func TestBadRecordStopsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	if err := os.WriteFile(path, []byte("SET a 1\ngarbage\nSET b 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := Open(path, func(record string) error {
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
	l, _ := openAndCollect(t, filepath.Join(t.TempDir(), "wal.log"))
	if err := l.Append("SET a 1\nDEL a"); err == nil {
		t.Error("Append accepted a record containing a newline")
	}
}
