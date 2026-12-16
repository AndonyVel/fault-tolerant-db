package server

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/AndonyVel/fault-tolerant-db/internal/store"
)

// open opens a Server with its data in dir, closing it when the test ends.
func open(t *testing.T, dir string, snapshotEvery int) *Server {
	t.Helper()
	srv, err := Open(dir, snapshotEvery)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { srv.Close() })
	return srv
}

// startServerIn runs a Server on a free local port with its data in dir.
// It returns the server's address and a function that stops it.
func startServerIn(t *testing.T, dir string, snapshotEvery int) (addr string, stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	srv := open(t, dir, snapshotEvery)
	go srv.Serve(ln)
	return ln.Addr().String(), func() {
		ln.Close()
		srv.Close()
	}
}

// startServer runs a Server with its data in a fresh temporary directory.
func startServer(t *testing.T) string {
	t.Helper()
	addr, _ := startServerIn(t, t.TempDir(), DefaultSnapshotEvery)
	return addr
}

// client is a test connection that sends one command and reads one reply at a time.
type client struct {
	t      *testing.T
	conn   net.Conn
	reader *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return &client{t: t, conn: conn, reader: bufio.NewReader(conn)}
}

func (c *client) send(line string) string {
	c.t.Helper()
	if _, err := fmt.Fprintln(c.conn, line); err != nil {
		c.t.Fatalf("send %q: %v", line, err)
	}
	reply, err := c.reader.ReadString('\n')
	if err != nil {
		c.t.Fatalf("read reply to %q: %v", line, err)
	}
	return strings.TrimRight(reply, "\r\n")
}

func TestServerCommands(t *testing.T) {
	c := dial(t, startServer(t))

	steps := []struct{ send, want string }{
		{`SET cart:user42 "shoes"`, "OK"},
		{"GET cart:user42", "VALUE shoes"},
		{"DEL cart:user42", "OK"},
		{"GET cart:user42", "NOT_FOUND"},
		{"DEL cart:user42", "NOT_FOUND"},
		{"FLY away", `ERR unknown command "FLY"`},
	}
	for _, step := range steps {
		if got := c.send(step.send); got != step.want {
			t.Errorf("send %q: got %q, want %q", step.send, got, step.want)
		}
	}
}

func TestClientsShareData(t *testing.T) {
	addr := startServer(t)
	alice := dial(t, addr)
	bob := dial(t, addr)

	alice.send("SET greeting hello")
	if got := bob.send("GET greeting"); got != "VALUE hello" {
		t.Errorf("bob read %q, want %q", got, "VALUE hello")
	}
}

// failingListener makes the first few Accept calls fail before passing them
// through to a real listener, like a server that has run out of file descriptors.
type failingListener struct {
	net.Listener
	failures int
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.failures > 0 {
		l.failures--
		return nil, errors.New("too many open files")
	}
	return l.Listener.Accept()
}

func TestServeSurvivesAcceptErrors(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go open(t, t.TempDir(), DefaultSnapshotEvery).Serve(&failingListener{Listener: ln, failures: 3})

	c := dial(t, ln.Addr().String())
	if got := c.send("SET k v"); got != "OK" {
		t.Errorf("after accept errors, SET replied %q, want %q", got, "OK")
	}
}

func TestDataSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	addr, stop := startServerIn(t, dir, DefaultSnapshotEvery)
	c := dial(t, addr)
	for _, line := range []string{
		`SET cart:user42 "running shoes"`,
		`SET empty ""`,
		"SET gone soon",
		"DEL gone",
		"DEL never-existed",
	} {
		c.send(line)
	}
	stop()

	addr, _ = startServerIn(t, dir, DefaultSnapshotEvery)
	c = dial(t, addr)
	steps := []struct{ send, want string }{
		{"GET cart:user42", "VALUE running shoes"},
		{"GET empty", "VALUE "},
		{"GET gone", "NOT_FOUND"},
	}
	for _, step := range steps {
		if got := c.send(step.send); got != step.want {
			t.Errorf("after restart, %q: got %q, want %q", step.send, got, step.want)
		}
	}
}

func TestConcurrentWritesReplayInOrder(t *testing.T) {
	dir := t.TempDir()
	addr, stop := startServerIn(t, dir, 7)

	// Many clients overwrite the same key at once. Whatever value wins live
	// must also be the value rebuilt from the log after a restart.
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)
			for j := range 10 {
				fmt.Fprintf(conn, "SET shared %d-%d\n", i, j)
				if _, err := reader.ReadString('\n'); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	live := dial(t, addr).send("GET shared")
	stop()

	addr, _ = startServerIn(t, dir, 7)
	if replayed := dial(t, addr).send("GET shared"); replayed != live {
		t.Errorf("after restart got %q, but clients last saw %q", replayed, live)
	}
}

func TestApplyRecordRejectsInvalidRecords(t *testing.T) {
	for _, record := range []string{"GET k", "FLY away", "DEL missing"} {
		if err := applyRecord(store.New(), record); err == nil {
			t.Errorf("applyRecord(%q) returned no error", record)
		}
	}
}

// writeAndWait runs each command on srv and waits for any snapshot it starts,
// so the files on disk are predictable.
func writeAndWait(t *testing.T, srv *Server, commands ...string) {
	t.Helper()
	for _, command := range commands {
		if reply := srv.execute(command); reply != "OK" {
			t.Fatalf("%q replied %q", command, reply)
		}
		srv.background.Wait()
	}
}

func TestSnapshotCompactsLog(t *testing.T) {
	dir := t.TempDir()
	srv := open(t, dir, 5)
	for i := range 23 {
		writeAndWait(t, srv, fmt.Sprintf("SET counter %d", i))
	}
	srv.Close()

	// Snapshots ran after writes 5, 10, 15 and 20, so one snapshot remains
	// and only the last 3 writes are still in the log.
	snapshots, _ := filepath.Glob(filepath.Join(dir, "snapshot-*.snap"))
	segments, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	if len(snapshots) != 1 || len(segments) != 1 {
		t.Fatalf("found snapshots %v and segments %v, want one of each", snapshots, segments)
	}

	reopened := open(t, dir, 5)
	if got, _ := reopened.store.Get("counter"); got != "22" {
		t.Errorf("after reopening, counter = %q, want %q", got, "22")
	}
}

func TestSnapshotKeepsExactValues(t *testing.T) {
	dir := t.TempDir()
	srv := open(t, dir, 1)
	writeAndWait(t, srv,
		`SET padded "  two spaces  "`,
		`SET empty ""`,
		`SET quoted ""inner quotes""`,
		`SET words plain words`,
		`SET gone x`,
	)
	if reply := srv.execute("DEL gone"); reply != "OK" {
		t.Fatalf("DEL replied %q", reply)
	}
	srv.Close()

	reopened := open(t, dir, 1)
	want := map[string]string{
		"padded": "  two spaces  ",
		"empty":  "",
		"quoted": `"inner quotes"`,
		"words":  "plain words",
	}
	got := reopened.store.Copy()
	if len(got) != len(want) {
		t.Errorf("reopened store has %d keys, want %d: %q", len(got), len(want), got)
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s = %q, want %q", key, got[key], value)
		}
	}
}
