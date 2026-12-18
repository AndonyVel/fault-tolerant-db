// Command server runs one node of the key-value store. Clients reach it over
// TCP, and nodes elect a leader among themselves with Raft.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/AndonyVel/fault-tolerant-db/internal/raft"
	"github.com/AndonyVel/fault-tolerant-db/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7379", "address clients connect to")
	dataDir := flag.String("data", "data", "directory for snapshots, the write-ahead log and Raft state")
	snapshotEvery := flag.Int("snapshot-every", server.DefaultSnapshotEvery, "number of writes between snapshots")
	id := flag.String("id", "node1", "this node's unique name in the cluster")
	raftAddr := flag.String("raft-addr", "127.0.0.1:8379", "address other nodes use to reach this one")
	peersFlag := flag.String("peers", "", "other nodes as id=raft-addr pairs separated by commas, e.g. node2=127.0.0.1:8380,node3=127.0.0.1:8381")
	heartbeat := flag.Duration("heartbeat", raft.DefaultHeartbeat, "how often the leader sends heartbeats")
	electionTimeout := flag.Duration("election-timeout", raft.DefaultElectionTimeout, "minimum time without a heartbeat before starting an election (the actual wait is random, up to twice this)")
	flag.Parse()

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		log.Fatalf("-peers: %v", err)
	}
	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatalf("create data directory: %v", err)
	}

	srv, err := server.Open(*dataDir, *snapshotEvery)
	if err != nil {
		log.Fatalf("load data from %s: %v", *dataDir, err)
	}
	defer srv.Close()
	log.Printf("loaded %d keys from %s", srv.Keys(), *dataDir)

	peerIDs := make([]string, 0, len(peers))
	for peer := range peers {
		peerIDs = append(peerIDs, peer)
	}
	transport := raft.NewRPCTransport(peers, *electionTimeout)
	defer transport.Close()
	node, err := raft.New(raft.Config{
		ID:                *id,
		Peers:             peerIDs,
		Transport:         transport,
		StatePath:         filepath.Join(*dataDir, "raft-state"),
		HeartbeatInterval: *heartbeat,
		ElectionTimeout:   *electionTimeout,
	})
	if err != nil {
		log.Fatalf("start Raft: %v", err)
	}

	raftLn, err := net.Listen("tcp", *raftAddr)
	if err != nil {
		log.Fatalf("listen for peers on %s: %v", *raftAddr, err)
	}
	go func() {
		if err := raft.Serve(raftLn, node); err != nil {
			log.Fatalf("serve peers: %v", err)
		}
	}()
	node.Start()
	defer node.Stop()
	srv.JoinCluster(node)
	log.Printf("%s: cluster of %d, peers on %s", *id, len(peers)+1, raftLn.Addr())

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen on %s: %v", *addr, err)
	}
	log.Printf("listening for clients on %s", ln.Addr())

	srv.Serve(ln)
}

// parsePeers turns "node2=host:port,node3=host:port" into a map from node ID
// to address. An empty string means no peers: a cluster of one.
func parsePeers(s string) (map[string]string, error) {
	peers := map[string]string{}
	if s == "" {
		return peers, nil
	}
	for _, pair := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("%q is not id=host:port", pair)
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("peer %q listed twice", id)
		}
		peers[id] = addr
	}
	return peers, nil
}
