package snapshot

import (
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
)

// load loads the newest snapshot in dir and returns what it covers and its records.
func load(t *testing.T, dir string) (uint64, []string) {
	t.Helper()
	var records []string
	through, err := Load(dir, func(record string) error {
		records = append(records, record)
		return nil
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return through, records
}

func TestSaveThenLoad(t *testing.T) {
	dir := t.TempDir()
	want := []string{`SET a "1"`, `SET note "hello world"`}
	if err := Save(dir, 7, want); err != nil {
		t.Fatalf("Save: %v", err)
	}

	through, got := load(t, dir)
	if through != 7 {
		t.Errorf("Load covers segment %d, want 7", through)
	}
	if !slices.Equal(got, want) {
		t.Errorf("loaded %q, want %q", got, want)
	}
}

func TestLoadWithoutSnapshot(t *testing.T) {
	through, records := load(t, t.TempDir())
	if through != 0 || len(records) != 0 {
		t.Errorf("empty dir loaded segment %d with %q, want 0 and nothing", through, records)
	}
}

func TestLoadPicksNewestAndIgnoresTempFiles(t *testing.T) {
	dir := t.TempDir()
	Save(dir, 2, []string{"SET old 1"})
	Save(dir, 5, []string{"SET new 1"})
	// A save that crashed before its rename leaves only a temporary file.
	os.WriteFile(path(dir, 9)+".tmp", []byte("SET half"), 0o644)

	through, records := load(t, dir)
	if through != 5 || !slices.Equal(records, []string{"SET new 1"}) {
		t.Errorf("loaded segment %d with %q, want 5 with the newest records", through, records)
	}
}

func TestRemoveOlder(t *testing.T) {
	dir := t.TempDir()
	Save(dir, 2, []string{"SET a 1"})
	Save(dir, 5, []string{"SET a 2"})
	os.WriteFile(path(dir, 9)+".tmp", []byte("SET half"), 0o644)

	if err := RemoveOlder(dir, 5); err != nil {
		t.Fatalf("RemoveOlder: %v", err)
	}
	for _, p := range []string{path(dir, 2), path(dir, 9) + ".tmp"} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists", p)
		}
	}
	if _, err := os.Stat(path(dir, 5)); err != nil {
		t.Errorf("newest snapshot was removed: %v", err)
	}
}

func TestBadRecordStopsLoad(t *testing.T) {
	dir := t.TempDir()
	Save(dir, 1, []string{"SET a 1", "garbage"})

	_, err := Load(dir, func(record string) error {
		if record == "garbage" {
			return errors.New("unknown command")
		}
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Errorf("Load error = %v, want one naming line 2", err)
	}
}
