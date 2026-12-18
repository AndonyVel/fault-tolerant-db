// Package fsutil holds small file-system helpers shared by the storage packages.
package fsutil

import (
	"os"
	"path/filepath"
	"runtime"
)

// SyncDir flushes dir's list of files to disk, so a file just created, renamed
// or deleted in it stays that way after a power loss.
//
// Windows cannot sync a directory; NTFS records such changes in its own
// journal, so SyncDir does nothing there.
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// WriteFileAtomic replaces the file at path with data so that, even after a
// crash or power loss, the file holds either its old contents or the new ones,
// never a mix. It writes a temporary file, syncs it, renames it over path and
// syncs the directory.
func WriteFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := writeSynced(tmp, data); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return SyncDir(filepath.Dir(path))
}

// writeSynced creates the file at path holding data and syncs it to disk.
func writeSynced(path string, data []byte) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
