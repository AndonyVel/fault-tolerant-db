# Fault-Tolerant Distributed Database

[![CI](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml/badge.svg)](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/AndonyVel/fault-tolerant-db)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A Redis-style key-value database written from scratch in Go. Clients connect over TCP to store, read and delete values by key. Every write is saved to disk before it is acknowledged, so data survives crashes and power loss, and reads are served from memory at hundreds of thousands of requests per second. Servers run as a cluster that elects a leader with the Raft consensus algorithm and replaces a failed leader automatically, in a median of 0.18 seconds.

```
$ go run ./cmd/client
connected to 127.0.0.1:7379 (Ctrl+D, or Ctrl+Z then Enter on Windows, to quit)
> SET cart:user42 "running shoes"
OK
> GET cart:user42
VALUE running shoes
> DEL cart:user42
OK
> GET cart:user42
NOT_FOUND
```

## Features

- **TCP server** speaking a simple line-based protocol with `GET`, `SET` and `DEL`
- **Durable writes:** every `SET` and `DEL` is appended to a write-ahead log and flushed to disk (fsync) before the client gets `OK`
- **Crash recovery:** on startup the server rebuilds its data from the latest snapshot and the log, discards a write cut off mid-crash, and refuses to start on corrupted data rather than serve wrong values
- **Snapshots and log compaction:** every 10,000 writes the data is saved to a snapshot in the background and older log files are deleted, so restart time stays bounded
- **Leader election with Raft:** nodes elect a single leader by majority vote, detect a failed leader through missed heartbeats and elect a new one; a node cut off from the majority can never become leader
- **Leader-only writes:** followers reject `SET` and `DEL` with the current leader's name, and `STATUS` shows every node's role, term and leader
- **Many clients at once:** each connection is handled concurrently, and all clients share one thread-safe store
- **Interactive client** that reconnects automatically with exponential backoff if the connection drops
- **Resilient under load:** temporary failures accepting new connections (such as running out of file descriptors) are retried instead of crashing the server
- **No third-party dependencies:** built entirely on the Go standard library
- **Tested in CI** on every push, including Go's race detector to catch unsafe concurrent memory access

## Tech stack

| Area | Choice |
|---|---|
| Language | Go 1.27 |
| Networking | Raw TCP sockets (`net` package) with a custom text protocol for clients; Go's `net/rpc` between cluster nodes |
| Consensus | Raft leader election (terms, randomized election timeouts, majority votes, heartbeats), implemented from the paper |
| Storage | Append-only write-ahead log plus snapshot files, written with `fsync` and atomic renames |
| Concurrency | Goroutines (one per connection), `sync.Mutex`, background snapshot goroutine |
| Testing | `go test`: unit, integration, crash-recovery, network-partition and benchmark tests, plus the race detector |
| CI | GitHub Actions: `gofmt`, `go vet`, `go test -race` |
| Dependencies | None (standard library only) |

## Quick start

Requires [Go 1.27+](https://go.dev/dl/).

```sh
git clone https://github.com/AndonyVel/fault-tolerant-db.git
cd fault-tolerant-db

# Terminal 1: start the server on 127.0.0.1:7379, storing data in ./data
go run ./cmd/server

# Terminal 2: connect and type commands
go run ./cmd/client
```

Stop the server at any point, even with a forced kill, and start it again: it reports how many keys it loaded and every acknowledged write is still there.

```
$ go run ./cmd/server
2026/12/15 17:32:08 loaded 4 keys from data
2026/12/15 17:32:08 listening on 127.0.0.1:7379
```

### Run a three-node cluster

Each node needs its own client address, Raft address and data directory, plus the Raft addresses of the other two:

```sh
go run ./cmd/server -id node1 -addr 127.0.0.1:7401 -raft-addr 127.0.0.1:8401 -data data1 \
  -peers node2=127.0.0.1:8402,node3=127.0.0.1:8403
go run ./cmd/server -id node2 -addr 127.0.0.1:7402 -raft-addr 127.0.0.1:8402 -data data2 \
  -peers node1=127.0.0.1:8401,node3=127.0.0.1:8403
go run ./cmd/server -id node3 -addr 127.0.0.1:7403 -raft-addr 127.0.0.1:8403 -data data3 \
  -peers node1=127.0.0.1:8401,node2=127.0.0.1:8402
```

Ask any node who leads, then stop the leader and ask again:

```
$ go run ./cmd/client -addr 127.0.0.1:7402
> STATUS
STATUS id=node2 role=follower term=1 leader=node1
> SET cart:user42 shoes
ERR not leader; leader is node1

(node1 is killed)

> STATUS
STATUS id=node2 role=leader term=2 leader=node2
```

Writes are not copied between nodes: each node keeps its own data, so after a failover the new leader does not have writes accepted by the old one, and reads from a follower return that follower's own data.

## Configuration

| Program | Flag | Default | Description |
|---|---|---|---|
| server | `-addr` | `127.0.0.1:7379` | Address clients connect to |
| server | `-data` | `data` | Directory for snapshots, the write-ahead log and Raft state |
| server | `-snapshot-every` | `10000` | Number of writes between snapshots |
| server | `-id` | `node1` | This node's unique name in the cluster |
| server | `-raft-addr` | `127.0.0.1:8379` | Address other nodes use to reach this one |
| server | `-peers` | none | Other nodes as `id=raft-addr` pairs, comma-separated. With no peers, the server is a cluster of one and leads immediately |
| server | `-heartbeat` | `50ms` | How often the leader sends heartbeats |
| server | `-election-timeout` | `150ms` | Minimum silence before a follower starts an election; each wait is random, up to twice this |
| client | `-addr` | `127.0.0.1:7379` | Server to connect to |

Quit the client with Ctrl+D (Ctrl+Z then Enter on Windows).

## Commands

| Command | Reply | Description |
|---|---|---|
| `SET <key> <value>` | `OK` | Store a value, replacing any existing one |
| `GET <key>` | `VALUE <value>` or `NOT_FOUND` | Read a value |
| `DEL <key>` | `OK` or `NOT_FOUND` | Delete a key |
| `STATUS` | `STATUS id=<id> role=<role> term=<n> leader=<id>` | Show this node's role (`leader`, `follower` or `candidate`), Raft term and known leader |

- Command names are case-insensitive.
- On a node that isn't the leader, `SET` and `DEL` return `ERR not leader; leader is <id>`, or `ERR not leader; no leader elected yet` during an election.
- A `SET` value is everything after the key, so it may contain spaces. One pair of surrounding double quotes is removed, so `SET k ""` stores an empty string.
- Malformed or unknown commands get `ERR <message>`, and the connection stays open.

Because the protocol is plain text, any TCP tool works too, for example `nc 127.0.0.1 7379`.

## Architecture

```mermaid
flowchart LR
    C[Clients] -- TCP --> H[Connection<br/>goroutines]
    H --> P[Command parser]
    P -- GET --> S[(In-memory store<br/>map + mutex)]
    P -- "SET / DEL" --> W[Write path<br/>one write at a time]
    W -- "1. append + fsync" --> L[(Write-ahead log<br/>wal-000003.log)]
    W -- "2. apply" --> S
    S -. "every 10,000 writes,<br/>saved in background" .-> N[(Snapshot<br/>snapshot-000002.snap)]
```

**Reads** go straight to the in-memory map and never touch the disk.

**Writes** take a write lock, append the command to the current log file, fsync it to disk, apply it to the map and only then reply `OK`. Holding one lock across both steps keeps the order of writes in the log identical to the order clients saw them, so replaying the log rebuilds exactly the same data.

**Snapshots:** every 10,000 writes, the server copies the map in memory and switches the log to a new numbered file, both under the write lock, so writes pause only for the copy. A background goroutine then writes the copy to a temporary file, fsyncs it and renames it into place. Only after that are the log files it replaces deleted.

**Recovery:** on startup the server loads the newest snapshot, then replays only the log files written after it. A record cut off by a crash mid-write is removed; any other damaged record stops startup with the file name and line number.

**Data files** (in the `-data` directory; all plain text):

```
snapshot-000002.snap   every key as a SET command, covering log files up to 000002
wal-000003.log         every write since that snapshot, one command per line
raft-state             this node's current Raft term and who it voted for
```

### Leader election

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: no heartbeat before<br/>election timeout
    Candidate --> Candidate: split vote,<br/>timeout again
    Candidate --> Leader: votes from a majority
    Candidate --> Follower: sees current leader<br/>or higher term
    Leader --> Follower: sees higher term
```

- Time is divided into numbered **terms**, each with at most one leader. Every message carries the sender's term, and a node that sees a higher term adopts it and becomes a follower, which is how a leader that was cut off learns it has been replaced.
- The leader sends a **heartbeat** to every follower every 50 ms. A follower that hears nothing for its **election timeout** (random, 150-300 ms) becomes a candidate: it starts a new term, votes for itself and asks the others for votes.
- Each node votes **at most once per term**, and writes its term and vote to disk before replying, so a restart can't make it vote twice. A candidate needs votes from a **majority** of the whole cluster, and any two majorities share a node, so a term can never have two leaders. A cluster of 2f+1 nodes keeps working with f nodes down, and a node cut off from the majority can never become leader.
- Randomized timeouts make it likely that one node times out first and wins before the others start campaigning, avoiding repeated split votes.
- Nodes exchange `RequestVote` and `AppendEntries` (heartbeat) messages with Go's `net/rpc` over TCP. Every call has a timeout, and a broken connection is redialed on the next message.

**Code layout:**

```
cmd/server/          server entry point
cmd/client/          interactive client
internal/server/     TCP server, command parser, write path, snapshots and recovery
internal/raft/       Raft leader election and its net/rpc transport
internal/store/      thread-safe in-memory key-value map
internal/wal/        write-ahead log split into numbered segment files
internal/snapshot/   atomic snapshot files
internal/fsutil/     atomic file writes and directory fsync
internal/client/     client library with automatic reconnect
```

## Design choices

- **Go.** Built for network servers: goroutines make thousands of concurrent connections cheap, and the standard library covers TCP, file I/O and testing. etcd and CockroachDB, two widely used Raft-based databases, are also written in Go.
- **fsync before every acknowledgement.** An `OK` means the write is on disk, even through a power cut. The cost is write throughput, which is bounded by how fast the disk can sync (see [Performance](#performance)). Batching concurrent writes into one fsync ("group commit", as etcd and PostgreSQL do) would raise it without weakening durability.
- **Plain-text log and snapshots.** Each record is the client's own command line, so the log is readable in any editor and recovery reuses the same parser and apply code as live writes. Compared with binary formats such as etcd's, it can't detect a corrupted byte in the middle of a record (they add a checksum per record) and values can't contain newlines.
- **Fail loudly on corruption.** A damaged record that isn't simply the last, half-written one stops the server from starting instead of loading data that may be missing acknowledged writes.
- **Numbered log segments and atomic snapshots.** Each snapshot records the last log file it covers, is written to a temporary file and renamed into place, and old files are deleted only once the snapshot is on disk. A crash at any step leaves enough on disk to rebuild exactly the same data.
- **Raft for leader election.** Raft was designed to be understandable and is what etcd, Consul and CockroachDB use. A majority vote per term guarantees at most one leader per term, and the minority side of a network partition can't elect one, so the cluster chooses consistency over availability when the network splits.
- **Configurable timings, fast by default.** The 50 ms heartbeat and 150-300 ms election timeout come from the Raft paper; on one machine, a killed leader was replaced in a median of 0.18 s (worst 0.43 s over 10 trials). Both are flags, because slower networks need longer timeouts to avoid needless elections.
- **net/rpc between nodes.** Standard library, no code generation, and remote calls read like function calls. gRPC, as etcd uses, would add typed schemas, deadlines and cross-language support at the cost of a dependency. Nodes talk through a small interface, so swapping it touches one file.
- **Line-based text protocol.** One request line, one reply line. It's easy to debug by hand and simple to parse. The trade-off is that values can't contain newlines or arbitrary binary data, which Redis's binary-safe RESP protocol handles at the cost of more parsing code.
- **One goroutine per connection.** The idiomatic Go server model: each handler reads like a simple sequential conversation, and the Go runtime multiplexes thousands of them across CPU cores.
- **A single mutex around the map.** Each operation holds the lock for nanoseconds, so a plain mutex is simpler than read/write locks or a sharded map and, per the benchmarks below, not the bottleneck.
- **Client retries are at-least-once.** If a connection breaks mid-request, the client reconnects and resends, because it can't know whether the server ran the command. That's safe for `SET` and `GET`, but a resent `DEL` can report `NOT_FOUND` for a delete that actually succeeded.

## Performance

Measured with Go's built-in benchmarks. Numbers are the median of three 3-second runs.

**In-memory store alone:** 22 goroutines issuing 80% reads and 20% writes over 1,000 keys: **67 ns per operation, about 15 million operations per second.**

**End-to-end over TCP:** real clients sending commands over loopback, each waiting for its reply before sending the next. Every write is fsynced to disk before it is acknowledged.

| Workload | Clients | Throughput | p50 latency | p99 latency |
|---|---|---|---|---|
| Reads only | 1 | 171,000 ops/s | 5.1 µs | 14 µs |
| | 16 | 155,000 ops/s | 27 µs | 1.6 ms |
| | 64 | 481,000 ops/s | 74 µs | 1.6 ms |
| 80% reads, 20% writes | 1 | 2,200 ops/s | 9.4 µs | 3.5 ms |
| | 16 | 2,500 ops/s | 19 µs | 44 ms |
| | 64 | 2,400 ops/s | 18 µs | 156 ms |
| Writes only | 1 | 481 ops/s | 1.8 ms | 6.2 ms |
| | 16 | 492 ops/s | 31 ms | 65 ms |
| | 64 | 505 ops/s | 125 ms | 175 ms |

**What the numbers show:**
- **Writes are limited by the disk, not the code.** One fsync on this machine takes about 2 ms, and writes are flushed one at a time, so throughput stays near 500 writes per second whether 1 or 64 clients are writing.
- **Extra writers queue rather than add throughput.** Latency grows exactly as Little's Law predicts: 64 clients ÷ 500 writes/s ≈ 128 ms per write, against 125 ms measured.
- **A mixed workload is bounded by its writes:** at 20% writes, 500 writes/s allows at most 2,500 operations/s in total.
- **Reads are unaffected by durability:** they never touch the disk and stay in the microseconds. A TCP round trip (about 5 µs) costs roughly 75 times more than the map operation itself (67 ns).

**Machine:** Intel Core Ultra 7 155H (16 cores, 22 threads), 16 GB RAM, KIOXIA NVMe SSD, Ubuntu 26.04 on WSL2 (Windows 11, ext4 virtual disk), Go 1.27.5. Client and server run on the same machine over loopback.

Reproduce (the log must be on a real disk; on systems where `/tmp` is in memory, fsync costs nothing and write numbers are meaningless):

```sh
mkdir -p ~/benchtmp
TMPDIR=~/benchtmp go test -run '^$' -bench . -benchtime 3s -count 3 ./internal/store ./internal/client
```

**Leader failover:** three server processes on the same machine (running natively on Windows 11) with the default timings. The leader was killed and the other two were polled every 5 ms until one reported `role=leader`.

| Trials | Median | Fastest | Slowest |
|---|---|---|---|
| 10 | 0.18 s | 0.12 s | 0.43 s |

A failover can beat the 150 ms minimum election timeout because each follower's timer starts at the last heartbeat it received, up to 50 ms before the leader died. The slowest trials are ones where the first candidate's timeout was near the top of its random range.

## Testing

```sh
go test ./...          # all tests
go test -race ./...    # with the race detector (as CI runs them)
```

- **Store:** set, get and delete behaviour, independent copies, and 100 goroutines using the store at the same time.
- **Parser:** valid and malformed commands, quoting and whitespace.
- **Write-ahead log:** replay across rotated segments, removing a torn final record without corrupting the next write, and refusing to start on a corrupt record, a torn record in an earlier segment or a missing segment.
- **Snapshots:** atomic save and load, choosing the newest snapshot, ignoring files left by a crashed save, and cleaning up replaced files.
- **Server:** real TCP connections on random free ports, data surviving a restart, empty, padded and quoted values surviving a snapshot exactly, many clients writing one key concurrently while snapshots run and recovering the value they last saw, and recovery from failed accepts.
- **Leader election:** clusters of 1, 3 and 5 nodes on an in-memory network that can partition nodes into groups, verifying a single agreed leader, stable leadership with no failures, a new leader in a higher term when the leader is cut off, the isolated old leader stepping down when reconnected, a minority never electing a leader, five nodes surviving two failures, recovery after every node is isolated, votes surviving a restart and stale terms being rejected. One test runs three nodes over real TCP and stops the leader. Timing-sensitive tests are run repeatedly (`-count=30`) to catch rare races.
- **Cluster server:** followers rejecting writes with the leader's name, serving reads, and reporting `STATUS`.
- **Client:** a fake server that drops the connection mid-request, to verify reconnecting, resending and giving up after the retry limit.

## License

[MIT](LICENSE)
