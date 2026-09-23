# FlashKV

FlashKV is a crash-safe, versioned LSM-tree key-value store written in Go from scratch (zero external dependencies) with a Redis-compatible RESP2 TCP server, MVCC point-in-time reads (`GETAT`), and live prefix streaming (`WATCH`).

It started as a hands-on playground to explore storage engine internals, distributed systems primitives, and concurrency in Go—and it's very much a living codebase that will keep evolving as I pick up new ideas and put them to the test here.

## Architecture

Writes are appended to a CRC32-C checksummed Write-Ahead Log (`WAL`) before entering an in-memory versioned `MemTable`. Once the `MemTable` crosses its flush threshold, it is flushed to an immutable `SSTable` with an in-memory sparse index and a 16-byte footer, and the old `WAL` is rotated out. Reads check the `MemTable` first and then scan `SSTable`s newest-to-oldest using lock-free positional `ReadAt`, honoring tombstones and MVCC sequence numbers.

```text
  redis-cli / TCP clients
            │  (RESP2: SET/PUT, GET, GETAT, DEL, WATCH)
            ▼
  ┌───────────────────┐       non-blocking fan-out
  │   RESP2 Server    │◄───────────────────────────┐
  └─────────┬─────────┘                            │
            ▼                                      │
  ┌────────────────────────────────────────────────┴──────┐
  │                       DB Engine                       │
  │         sync.RWMutex  |  atomic.Uint64 (Seq)          │
  └───────┬───────────────────────┬───────────────────────┘
          │ append + fsync        │ put/get/getAt         │ flush & rotate
          ▼                       ▼                       ▼
  ┌───────────────┐       ┌───────────────┐       ┌───────────────────────┐
  │  WAL (CRC32)  │       │ MVCC MemTable │       │  Immutable SSTables   │
  │ data/wal/*.wal│       │ key -> []ver  │──────►│ data/sstable/*.sst    │
  └───────────────┘       └───────────────┘       │ [Data | Index | 16B]  │
                                                  └───────────────────────┘
```

## Benchmarks

On an Apple M2, FlashKV sustains **~94k ops/sec** (`p50 = 23.5 ms`) across **10,000 simultaneous live TCP RESP connections** (80% reads / 20% writes) and passes `go test -race ./...` with zero data races.

## Quick Start

Start the server:

```bash
go run ./cmd/flashdb-server -addr 127.0.0.1:6380 -data ./data
```

Connect with `redis-cli`:

```bash
redis-cli -p 6380
```

```redis
SET user:1 alice      # returns sequence number (e.g. 1)
PUT user:1 bob        # returns 2
GET user:1            # "bob"
GETAT user:1 1        # "alice" (point-in-time MVCC read)
DEL user:1            # writes tombstone, returns 3
```

Run tests and the 10K-user stress test:

```bash
go test -race ./...
go test -v ./bench/...
```
