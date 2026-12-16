# Fault-Tolerant Distributed Database

[![CI](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml/badge.svg)](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/AndonyVel/fault-tolerant-db)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A distributed key-value store written from scratch in Go and replicated across nodes with the Raft consensus algorithm, so it keeps serving reads and writes when a server dies.

```
> SET cart:user42 "shoes"
OK
> GET cart:user42
VALUE shoes
> DEL cart:user42
OK
```

## Features

- **TCP server** with `GET`, `SET` and `DEL` over a simple line-based text protocol
- **Concurrent clients:** each connection is served by its own goroutine, all sharing one thread-safe store
- **Interactive client** that reconnects with exponential backoff if the connection drops
- **Standard library only:** no third-party dependencies
- **CI** runs `gofmt`, `go vet` and the full test suite with Go's race detector on every push

## Quick start

Requires Go 1.27 or later.

```sh
git clone https://github.com/AndonyVel/fault-tolerant-db.git
cd fault-tolerant-db

# Terminal 1: start the server (listens on 127.0.0.1:7379)
go run ./cmd/server

# Terminal 2: start the client and type commands
go run ./cmd/client
```

Both programs accept `-addr host:port` to use a different address. Quit the client with Ctrl+D (Ctrl+Z then Enter on Windows).

Run the tests:

```sh
go test ./...
```

## Architecture

```mermaid
flowchart LR
    C1[Client] -- "SET key value" --> S
    C2[Client] -- "GET key" --> S
    subgraph Node
        S[TCP server<br/>goroutine per connection] --> P[Command parser]
        P --> M[(In-memory store<br/>map + mutex)]
    end
```

The server reads one command per line and writes exactly one reply line back. All connections share a single store protected by a mutex.

## Protocol

| Command | Reply |
|---|---|
| `SET <key> <value>` | `OK` |
| `GET <key>` | `VALUE <value>` or `NOT_FOUND` |
| `DEL <key>` | `OK` or `NOT_FOUND` |

Command names are case-insensitive. A `SET` value is the rest of the line, so it may contain spaces, and one pair of surrounding double quotes is removed. Malformed or unknown commands get `ERR <message>`.

## Roadmap

The project is built in stages, each one working and tested before the next begins.

1. **Single-node store:** TCP server with `GET`/`SET`/`DEL` on an in-memory map, safe for many concurrent clients. *(done)*
2. **Persistence:** a write-ahead log so data survives crashes, plus snapshots to keep the log bounded.
3. **Leader election:** nodes elect a leader and replace it when it fails.
4. **Log replication:** writes go through the leader and are committed once a majority stores them.
5. **Chaos testing:** simulated crashes, network partitions and slow nodes to verify consistency.
6. **Benchmarks and demo:** throughput and p99 latency measurements, and a shopping-cart demo that survives leader failure.

## Project layout

```
cmd/server/        server entry point
cmd/client/        interactive client
internal/store/    thread-safe in-memory key-value map
internal/server/   TCP server and command parser
internal/client/   client library with automatic reconnect
```

## License

[MIT](LICENSE)
