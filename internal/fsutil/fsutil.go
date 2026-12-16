// Package fsutil holds small file-system helpers shared by the storage packages.
package fsutil

import (
	"os"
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
