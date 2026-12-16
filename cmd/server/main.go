// Command server runs a single key-value store node that clients reach over TCP.
package main

import (
	"flag"
	"log"
	"net"
	"os"

	"github.com/AndonyVel/fault-tolerant-db/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7379", "address to listen on")
	dataDir := flag.String("data", "data", "directory for snapshots and the write-ahead log")
	snapshotEvery := flag.Int("snapshot-every", server.DefaultSnapshotEvery, "number of writes between snapshots")
	flag.Parse()

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("create data directory: %v", err)
	}
	srv, err := server.Open(*dataDir, *snapshotEvery)
	if err != nil {
		log.Fatalf("load data from %s: %v", *dataDir, err)
	}
	defer srv.Close()
	log.Printf("loaded %d keys from %s", srv.Keys(), *dataDir)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen on %s: %v", *addr, err)
	}
	log.Printf("listening on %s", ln.Addr())

	srv.Serve(ln)
}
