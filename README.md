# Fault-Tolerant Distributed Database

[![CI](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml/badge.svg)](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/AndonyVel/fault-tolerant-db)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A key-value database written from scratch in Go, built to be replicated across several servers with the Raft consensus algorithm so it keeps working when one of them dies.

Think of it as a small Redis: clients connect over TCP and store, read and delete values by key. The project is built in stages. The current release is a fast, concurrent single-node server; persistence, leader election and replication follow (see [Roadmap](#roadmap)).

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
- **Many clients at once:** each connection is handled concurrently, and all clients share one thread-safe store
- **Interactive client** that reconnects automatically with exponential backoff if the connection drops
- **Resilient under load:** temporary failures accepting new connections (such as running out of file descriptors) are retried instead of crashing the server
- **No third-party dependencies:** built entirely on the Go standard library
- **Tested in CI** on every push, including Go's race detector to catch unsafe concurrent memory access

## Tech stack

| Area | Choice |
|---|---|
| Language | Go 1.27 |
| Networking | Raw TCP sockets (`net` package) with a custom text protocol |
| Concurrency | Goroutines (one per connection) and `sync.Mutex` |
| Testing | `go test`: unit, integration and benchmark tests, plus the race detector |
| CI | GitHub Actions: `gofmt`, `go vet`, `go test -race` |
| Dependencies | None (standard library only) |

## Quick start

Requires [Go 1.27+](https://go.dev/dl/).

```sh
git clone https://github.com/AndonyVel/fault-tolerant-db.git
cd fault-tolerant-db

# Terminal 1: start the server on 127.0.0.1:7379
go run ./cmd/server

# Terminal 2: connect and type commands
go run ./cmd/client
```

Both programs accept `-addr host:port` to use another address. Quit the client with Ctrl+D (Ctrl+Z then Enter on Windows).

## Commands

| Command | Reply | Description |
|---|---|---|
| `SET <key> <value>` | `OK` | Store a value, replacing any existing one |
| `GET <key>` | `VALUE <value>` or `NOT_FOUND` | Read a value |
| `DEL <key>` | `OK` or `NOT_FOUND` | Delete a key |

- Command names are case-insensitive.
- A `SET` value is everything after the key, so it may contain spaces. One pair of surrounding double quotes is removed, so `SET k ""` stores an empty string.
- Malformed or unknown commands get `ERR <message>`, and the connection stays open.

Because the protocol is plain text, any TCP tool works too, for example `nc 127.0.0.1 7379`.

## Architecture

```mermaid
flowchart LR
    C1[Client] -- "SET key value" --> L
    C2[Client] -- "GET key" --> L
    C3[Client] --> L
    subgraph Server process
        L[TCP listener] --> H1[Connection<br/>goroutine]
        L --> H2[Connection<br/>goroutine]
        L --> H3[Connection<br/>goroutine]
        H1 & H2 & H3 --> P[Command parser]
        P --> S[(Store<br/>map + mutex)]
    end
```

1. The listener accepts each new TCP connection and hands it to its own goroutine.
2. The goroutine reads one command per line, parses it, and runs it against the shared store.
3. The store guards its map with a mutex, so concurrent commands never corrupt it.
4. The server writes exactly one reply line per command, so clients always know where a reply ends.

The code is split into small packages under `internal/` so each layer can be tested on its own:

```
cmd/server/        server entry point
cmd/client/        interactive client
internal/store/    thread-safe in-memory key-value map
internal/server/   TCP server and command parser
internal/client/   client library with automatic reconnect
```

## Design choices

- **Go.** Built for network servers: goroutines make thousands of concurrent connections cheap, and the standard library covers TCP, encoding and testing. etcd and CockroachDB, two widely used Raft-based databases, are also written in Go.
- **Line-based text protocol.** One request line, one reply line. It's easy to debug by hand and simple to parse. The trade-off is that values can't contain newlines or arbitrary binary data, which Redis's binary-safe RESP protocol handles at the cost of more parsing code.
- **One goroutine per connection.** The idiomatic Go server model: each handler reads like a simple sequential conversation, and the Go runtime multiplexes thousands of them across CPU cores.
- **A single mutex around the map.** Each operation holds the lock for nanoseconds, so a plain mutex is simpler than read/write locks or a sharded map and, per the benchmarks below, not the bottleneck. Sharding is the planned next step if profiling ever shows lock contention.
- **Client retries are at-least-once.** If a connection breaks mid-request, the client reconnects and resends, because it can't know whether the server ran the command. That's safe for `SET` and `GET`, but a resent `DEL` can report `NOT_FOUND` for a delete that actually succeeded. Request IDs that let the server drop duplicates are planned alongside replication.

## Performance

Measured with Go's built-in benchmarks. Numbers are the median of three 3-second runs.

**In-memory store:** 22 goroutines issuing 80% reads and 20% writes over 1,000 keys.

| Operation | Latency | Throughput |
|---|---|---|
| Store `Get`/`Set` | 67 ns | ~15 million ops/s |

**End-to-end over TCP:** real clients sending commands over loopback (80% `GET`, 20% `SET`). Each client waits for every reply before sending its next command.

| Concurrent clients | Throughput | p50 latency | p99 latency |
|---|---|---|---|
| 1 | 175,000 ops/s | 5.1 µs | 13 µs |
| 16 | 143,000 ops/s | 29 µs | 1.7 ms |
| 64 | 473,000 ops/s | 76 µs | 1.7 ms |

**What the numbers show:**
- A request over TCP costs about 100 times more than the store operation itself, so the network round trip, not the lock, dominates. This is why replication (which adds network hops) will matter far more for performance than the in-memory data structure.
- Median latency stays in microseconds as clients increase, but p99 rises to about 1.7 ms once many clients compete for CPU time. Tracking down this tail latency is on the roadmap.
- These figures are for a single in-memory node with no disk writes. Persistence and replication will lower throughput, and the benchmarks will be re-run at each stage.

**Machine:** Intel Core Ultra 7 155H (16 cores, 22 threads), 16 GB RAM, Ubuntu 26.04 on WSL2 (Windows 11), Go 1.27.5. Client and server run on the same machine over loopback.

Reproduce:

```sh
go test -run '^$' -bench . -benchtime 3s -count 3 ./internal/store ./internal/client
```

## Testing

```sh
go test ./...          # all tests
go test -race ./...    # with the race detector (as CI runs them)
```

- **Store:** set, get and delete behaviour, plus 100 goroutines using the store at the same time.
- **Parser:** valid and malformed commands, quoting and whitespace.
- **Server:** real TCP connections on a random free port, including two clients sharing data and recovery from failed accepts.
- **Client:** a fake server that drops the connection mid-request, to verify reconnecting, resending and giving up after the retry limit.

## Roadmap

1. **Single-node store:** TCP server with `GET`/`SET`/`DEL` on an in-memory map, safe for many concurrent clients. *(done)*
2. **Persistence:** a write-ahead log so data survives crashes, plus snapshots to keep the log bounded.
3. **Leader election:** nodes elect a leader with Raft and replace it automatically when it fails.
4. **Log replication:** writes go through the leader and are committed once a majority of nodes store them, with duplicate-request detection for safe client retries.
5. **Chaos testing:** simulated crashes, network partitions and slow nodes to verify the data stays consistent.
6. **Benchmarks and demo:** cluster throughput and latency, profiling of tail latency, and a shopping-cart demo that keeps working when the leader is killed.

## License

[MIT](LICENSE)
