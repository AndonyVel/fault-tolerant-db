# Fault-Tolerant Distributed Database

[![CI](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml/badge.svg)](https://github.com/AndonyVel/fault-tolerant-db/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/AndonyVel/fault-tolerant-db)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A distributed key-value store written from scratch in Go and replicated across nodes with the Raft consensus algorithm, so it keeps serving reads and writes when a server dies.

```
SET cart:user42 "shoes"
GET cart:user42
DEL cart:user42
```

## Roadmap

The project is built in stages, each one working and tested before the next begins.

1. **Single-node store:** TCP server with `GET`/`SET`/`DEL` on an in-memory map, safe for many concurrent clients.
2. **Persistence:** a write-ahead log so data survives crashes, plus snapshots to keep the log bounded.
3. **Leader election:** nodes elect a leader and replace it when it fails.
4. **Log replication:** writes go through the leader and are committed once a majority stores them.
5. **Chaos testing:** simulated crashes, network partitions and slow nodes to verify consistency.
6. **Benchmarks and demo:** throughput and p99 latency measurements, and a shopping-cart demo that survives leader failure.

## Project layout

```
cmd/        entry points: the server and the client CLI
internal/   the store, storage and Raft implementation
scripts/    helpers for running a local cluster
```

## License

[MIT](LICENSE)
