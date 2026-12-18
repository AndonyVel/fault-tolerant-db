package main

import "testing"

func TestParsePeers(t *testing.T) {
	peers, err := parsePeers("node2=127.0.0.1:8380, node3=127.0.0.1:8381")
	if err != nil {
		t.Fatal(err)
	}
	if len(peers) != 2 || peers["node2"] != "127.0.0.1:8380" || peers["node3"] != "127.0.0.1:8381" {
		t.Errorf("parsePeers = %v", peers)
	}
	if peers, err := parsePeers(""); err != nil || len(peers) != 0 {
		t.Errorf(`parsePeers("") = %v, %v; want no peers`, peers, err)
	}
	for _, bad := range []string{"node2", "=127.0.0.1:1", "node2=", "a=1,a=2"} {
		if _, err := parsePeers(bad); err == nil {
			t.Errorf("parsePeers(%q) returned no error", bad)
		}
	}
}
