package client

import (
	"bufio"
	"fmt"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AndonyVel/fault-tolerant-db/internal/server"
	"github.com/AndonyVel/fault-tolerant-db/internal/store"
	"github.com/AndonyVel/fault-tolerant-db/internal/wal"
)

// serve runs a real server on ln with its write-ahead log in a temporary directory.
func serve(t testing.TB, ln net.Listener) {
	t.Helper()
	st := store.New()
	w, err := wal.Open(filepath.Join(t.TempDir(), "wal.log"), func(record string) error {
		return server.ApplyRecord(st, record)
	})
	if err != nil {
		t.Fatalf("open write-ahead log: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	go server.New(st, w).Serve(ln)
}

// listen opens a listener on a free local port and closes it when the test ends.
func listen(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

// dial connects a Client to addr with short retry waits so tests run fast.
func dial(t testing.TB, addr string) *Client {
	t.Helper()
	c, err := Dial(addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	c.Backoff = time.Millisecond
	return c
}

func TestDoAgainstRealServer(t *testing.T) {
	ln := listen(t)
	serve(t, ln)
	c := dial(t, ln.Addr().String())

	steps := []struct{ send, want string }{
		{`SET cart:user42 "shoes"`, "OK"},
		{"GET cart:user42", "VALUE shoes"},
	}
	for _, step := range steps {
		got, err := c.Do(step.send)
		if err != nil {
			t.Fatalf("Do(%q): %v", step.send, err)
		}
		if got != step.want {
			t.Errorf("Do(%q) = %q, want %q", step.send, got, step.want)
		}
	}
}

func TestDoReconnectsAndResends(t *testing.T) {
	ln := listen(t)
	var received atomic.Int32

	// The first connection reads one command and hangs up without replying,
	// like a server that crashed after running it. Later connections reply OK.
	go func() {
		first := true
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn, drop bool) {
				defer conn.Close()
				scanner := bufio.NewScanner(conn)
				for scanner.Scan() {
					received.Add(1)
					if drop {
						return
					}
					fmt.Fprintln(conn, "OK")
				}
			}(conn, first)
			first = false
		}
	}()

	c := dial(t, ln.Addr().String())
	got, err := c.Do("SET k v")
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if got != "OK" {
		t.Errorf("Do = %q, want %q", got, "OK")
	}
	if n := received.Load(); n != 2 {
		t.Errorf("server received the command %d times, want 2 (at-least-once)", n)
	}
}

func TestDoGivesUpWhenServerIsGone(t *testing.T) {
	ln := listen(t)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		ln.Close()
		conn.Close()
	}()

	c := dial(t, ln.Addr().String())
	c.Retries = 2
	if _, err := c.Do("GET k"); err == nil {
		t.Error("Do returned no error after the server went away")
	}
}

func TestDoRejectsMultipleLines(t *testing.T) {
	ln := listen(t)
	serve(t, ln)
	c := dial(t, ln.Addr().String())

	if _, err := c.Do("SET a 1\nDEL a"); err == nil {
		t.Error("Do accepted a command containing a newline")
	}
}
