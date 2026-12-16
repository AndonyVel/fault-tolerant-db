package server

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/AndonyVel/fault-tolerant-db/internal/store"
)

// startServer runs a Server on a free local port and returns its address.
func startServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go New(store.New()).Serve(ln)
	return ln.Addr().String()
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
	go New(store.New()).Serve(&failingListener{Listener: ln, failures: 3})

	c := dial(t, ln.Addr().String())
	if got := c.send("SET k v"); got != "OK" {
		t.Errorf("after accept errors, SET replied %q, want %q", got, "OK")
	}
}
