// Package client talks to a key-value server over its line-based text protocol.
package client

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

// dialTimeout bounds how long a single connection attempt may take.
const dialTimeout = 2 * time.Second

// Client sends commands to one server and reconnects if the connection breaks.
// A Client is not safe for use by multiple goroutines at once.
type Client struct {
	addr   string
	conn   net.Conn
	reader *bufio.Reader

	// Retries is how many times Do reconnects before giving up.
	Retries int
	// Backoff is the wait before the first reconnect attempt. It doubles after each one.
	Backoff time.Duration
}

// Dial connects to the server at addr.
func Dial(addr string) (*Client, error) {
	c := &Client{addr: addr, Retries: 5, Backoff: 250 * time.Millisecond}
	if err := c.connect(); err != nil {
		return nil, err
	}
	return c, nil
}

// connect opens a new connection to the server, replacing any previous one.
func (c *Client) connect() error {
	conn, err := net.DialTimeout("tcp", c.addr, dialTimeout)
	if err != nil {
		return err
	}
	c.conn = conn
	c.reader = bufio.NewReader(conn)
	return nil
}

// Do sends one command line, such as `SET cart:user42 shoes`, and returns the server's reply.
//
// If the connection breaks, Do reconnects and sends the command again. Delivery is
// therefore at-least-once: if the server ran the command but the reply was lost,
// the command runs a second time.
func (c *Client) Do(line string) (string, error) {
	if strings.ContainsAny(line, "\r\n") {
		return "", errors.New("command must be a single line")
	}

	reply, err := c.roundTrip(line)
	wait := c.Backoff
	for attempt := 0; err != nil && attempt < c.Retries; attempt++ {
		c.conn.Close()
		time.Sleep(wait)
		wait *= 2
		if err = c.connect(); err == nil {
			reply, err = c.roundTrip(line)
		}
	}
	if err != nil {
		return "", fmt.Errorf("lost connection to %s: %w", c.addr, err)
	}
	return reply, nil
}

// roundTrip writes one command line and reads one reply line on the current connection.
func (c *Client) roundTrip(line string) (string, error) {
	if _, err := fmt.Fprintln(c.conn, line); err != nil {
		return "", err
	}
	reply, err := c.reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(reply, "\r\n"), nil
}

// Close closes the connection to the server.
func (c *Client) Close() error {
	return c.conn.Close()
}
