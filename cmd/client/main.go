// Command client is an interactive prompt for sending commands to a key-value server.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/AndonyVel/fault-tolerant-db/internal/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7379", "server address")
	flag.Parse()

	if err := run(*addr, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run connects to addr, then sends each line read from in and prints each reply to out.
// It returns nil when in reaches end of input.
func run(addr string, in io.Reader, out io.Writer) error {
	c, err := client.Dial(addr)
	if err != nil {
		return err
	}
	defer c.Close()
	fmt.Fprintf(out, "connected to %s (Ctrl+D, or Ctrl+Z then Enter on Windows, to quit)\n", addr)

	input := bufio.NewScanner(in)
	for {
		fmt.Fprint(out, "> ")
		if !input.Scan() {
			fmt.Fprintln(out)
			return input.Err()
		}
		line := strings.TrimSpace(input.Text())
		if line == "" {
			continue
		}
		reply, err := c.Do(line)
		if err != nil {
			return err
		}
		fmt.Fprintln(out, reply)
	}
}
