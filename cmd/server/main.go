// Command server runs a single key-value store node that clients reach over TCP.
package main

import (
	"flag"
	"log"
	"net"

	"github.com/AndonyVel/fault-tolerant-db/internal/server"
	"github.com/AndonyVel/fault-tolerant-db/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7379", "address to listen on")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen on %s: %v", *addr, err)
	}
	log.Printf("listening on %s", ln.Addr())

	if err := server.New(store.New()).Serve(ln); err != nil {
		log.Fatal(err)
	}
}
