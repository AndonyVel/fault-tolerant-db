package raft

import (
	"errors"
	"fmt"
	"os"

	"github.com/AndonyVel/fault-tolerant-db/internal/fsutil"
)

// noVote is how an empty vote is written in the state file.
const noVote = "-"

// loadState reads a node's current term and vote from path. A missing file
// means the node has never voted: term 0 and no vote.
func loadState(path string) (term uint64, votedFor string, err error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	if _, err := fmt.Sscanf(string(data), "%d %s", &term, &votedFor); err != nil {
		return 0, "", fmt.Errorf("raft: corrupt state file %s: %w", path, err)
	}
	if votedFor == noVote {
		votedFor = ""
	}
	return term, votedFor, nil
}

// saveState durably records term and votedFor at path before returning.
// A node must do this before acting on a new term or granting a vote: if it
// forgot its vote after a crash, it could vote twice in one term and let two
// candidates both win.
func saveState(path string, term uint64, votedFor string) error {
	if votedFor == "" {
		votedFor = noVote
	}
	return fsutil.WriteFileAtomic(path, fmt.Appendf(nil, "%d %s\n", term, votedFor))
}
