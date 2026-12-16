package server

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/AndonyVel/fault-tolerant-db/internal/raft"
)

// newNode creates a Raft node for n1 with the given peers, storing its state in dir.
func newNode(t *testing.T, dir string, peers ...string) *raft.Node {
	t.Helper()
	node, err := raft.New(raft.Config{
		ID:                "n1",
		Peers:             peers,
		StatePath:         filepath.Join(dir, "raft-state"),
		HeartbeatInterval: 10 * time.Millisecond,
		ElectionTimeout:   100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("raft.New: %v", err)
	}
	return node
}

func TestFollowerRejectsWritesButServesReads(t *testing.T) {
	dir := t.TempDir()
	srv := open(t, dir, DefaultSnapshotEvery)
	writeAndWait(t, srv, "SET k v")

	// The node is never started, so it stays a follower of n2 after one heartbeat.
	node := newNode(t, dir, "n2", "n3")
	node.HandleAppendEntries(raft.AppendEntriesArgs{Term: 1, LeaderID: "n2"})
	srv.JoinCluster(node)

	steps := []struct{ send, want string }{
		{"SET k other", "ERR not leader; leader is n2"},
		{"DEL k", "ERR not leader; leader is n2"},
		{"GET k", "VALUE v"},
		{"STATUS", "STATUS id=n1 role=follower term=1 leader=n2"},
	}
	for _, step := range steps {
		if got := srv.execute(step.send); got != step.want {
			t.Errorf("%q: got %q, want %q", step.send, got, step.want)
		}
	}
}

func TestWritesRejectedBeforeAnyLeader(t *testing.T) {
	dir := t.TempDir()
	srv := open(t, dir, DefaultSnapshotEvery)
	srv.JoinCluster(newNode(t, dir, "n2", "n3"))

	if got, want := srv.execute("SET k v"), "ERR not leader; no leader elected yet"; got != want {
		t.Errorf("SET: got %q, want %q", got, want)
	}
	if got, want := srv.execute("STATUS"), "STATUS id=n1 role=follower term=0 leader=none"; got != want {
		t.Errorf("STATUS: got %q, want %q", got, want)
	}
}

func TestLeaderAcceptsWrites(t *testing.T) {
	dir := t.TempDir()
	srv := open(t, dir, DefaultSnapshotEvery)
	node := newNode(t, dir) // a cluster of one elects itself
	node.Start()
	t.Cleanup(node.Stop)
	srv.JoinCluster(node)

	deadline := time.Now().Add(5 * time.Second)
	for node.Status().Role != raft.Leader {
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.execute("SET k v"); got != "OK" {
		t.Errorf("SET on leader: got %q, want OK", got)
	}
}

func TestStatusWithoutCluster(t *testing.T) {
	srv := open(t, t.TempDir(), DefaultSnapshotEvery)
	if got, want := srv.execute("STATUS"), "ERR not part of a cluster"; got != want {
		t.Errorf("STATUS: got %q, want %q", got, want)
	}
}
