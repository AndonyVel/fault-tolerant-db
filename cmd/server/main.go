// Command server runs a single key-value store node that clients reach over TCP.
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"path/filepath"

	"github.com/AndonyVel/fault-tolerant-db/internal/server"
	"github.com/AndonyVel/fault-tolerant-db/internal/store"
	"github.com/AndonyVel/fault-tolerant-db/internal/wal"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7379", "address to listen on")
	dataDir := flag.String("data", "data", "directory for the write-ahead log")
	flag.Parse()

	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("create data directory: %v", err)
	}

	st := store.New()
	walPath := filepath.Join(*dataDir, "wal.log")
	replayed := 0
	w, err := wal.Open(walPath, func(record string) error {
		replayed++
		return server.ApplyRecord(st, record)
	})
	if err != nil {
		log.Fatalf("replay write-ahead log: %v", err)
	}
	defer w.Close()
	log.Printf("replayed %d records from %s", replayed, walPath)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen on %s: %v", *addr, err)
	}
	log.Printf("listening on %s", ln.Addr())

	server.New(st, w).Serve(ln)
}
