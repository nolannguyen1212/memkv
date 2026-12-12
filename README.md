# MemKV

MemKV is an in-memory key-value store written in Go. It speaks a subset of the Redis protocol (RESP2), so you can talk to it with `redis-cli`.

Features:

- Five data types: strings, sets, lists, hashes, and sorted sets.
- Key expiration (TTL).
- Transactions with `MULTI` / `EXEC` / `WATCH`.
- Optional persistence to disk (write-ahead log and snapshots).
- Asynchronous primary → replica replication.
- One event loop on `epoll` (Linux) and `kqueue` (macOS), as in Redis.

## Architecture

<p align="center"><img src="assets/architecture.svg" width="800" alt="MemKV architecture: clients reach an epoll or kqueue wait, then one event loop reads and parses, executes, syncs the WAL once per batch and writes replies; the store, the WAL, the replication backlog and the replicas sit below"></p>

### Event loop

One goroutine serves every client, as in Redis. `internal/io_multiplexing` wraps `epoll` on Linux and `kqueue` on macOS. Each iteration of the loop does five things, numbered as in the diagram:

1. **Wait** for ready sockets, for at most 100 ms.
2. **Read and parse** the bytes of each ready client. `resp.DecodeFrame` tells whether a request is complete, incomplete (keep the bytes and wait for more) or invalid (close the client).
3. **Execute** each complete command against the store, one at a time.
4. **Sync** the WAL once for all the writes of this iteration (see [Fsync policy](#fsync-policy)).
5. **Write** the buffered replies to the sockets.

Sockets are non-blocking and level-triggered. Each client has an input and an output buffer, and the loop only asks to be told when a socket is writable while its output buffer is not empty. A client is closed when it is idle for longer than `server.read_timeout`, or when more than 256 MB of its output is waiting.

Background work (snapshots, WAL rewrite, replication) runs in other goroutines. A mutex in the engine keeps it and the event loop from touching data at the same time. A replica leaves the loop at `PSYNC` and gets its own goroutine.

Because commands run one at a time, a slow command or `fsync` delays every client. Windows is not supported.

#### Event loop throughput

Compared with the earlier design (one goroutine per client plus a command queue), measured with `redis-benchmark -c 100 -n 200000` against a Linux build in Docker on an Apple Silicon Mac, with `fsync_policy: always`. Numbers vary between runs, so treat them as rough.

| Pipeline | Command | Before | After |
| --- | --- | --- | --- |
| 1 | `GET` | ~190,000/s | ~220,000/s |
| 1 | `SET` | ~30,000/s | ~32,000/s |
| 16 | `GET` | ~280,000/s | ~950,000/s |
| 16 | `SET` | ~33,000/s | ~95,000/s |

Pipelined `SET` replies come later (about 16 ms median instead of 3 ms), because they wait for the shared flush.

### Store

Each key holds one entry with a type, a value, a version number, and an optional expiration time.

| Type       | Implementation                         |
| ---------- | -------------------------------------- |
| String     | Plain value                            |
| Set        | Hash set                               |
| List       | Circular deque that grows as needed    |
| Hash       | Hash map of field → value              |
| Sorted set | Score map plus a sorted slice          |

- **Versions**: every write bumps the key's version. `WATCH` uses this to detect conflicts.
- **Expiration**: expired keys are removed when accessed, and also in small background batches.
- **Eviction**: if `memory.max_keys` is set, creating a new key beyond the limit deletes the oldest key (FIFO).
- **Sorted sets** rebuild their sorted slice on each change (`O(n log n)`), which keeps the code simple but is slow for very large sets.

### Persistence

Both mechanisms are optional.

- **WAL (write-ahead log)**: each write is appended to the log and flushed to disk before the client gets a reply. If the log write or flush fails, later writes are rejected. On startup, MemKV replays the log. A half-written last record is trimmed; corruption in the middle stops startup. See [Fsync policy](#fsync-policy) for how often the log is flushed.
- **Snapshot**: the full dataset is saved to a file on graceful shutdown. The snapshot remembers how far into the WAL it covers, so on startup MemKV loads the snapshot and replays only the newer part of the log.

#### Fsync policy

`persistence.wal.fsync_policy` sets when the WAL is flushed to disk:

| Policy | Behavior | Data at risk after a crash |
| --- | --- | --- |
| `always` (default) | A write is acknowledged only after its record is flushed | None of the acknowledged writes |
| `everysec` | A background goroutine flushes once per second | Up to one second of acknowledged writes |
| `no` | Flushed on shutdown only, the OS decides otherwise | Whatever the OS had not flushed |

With `always`, `persistence.wal.group_commit` (default `true`) lets the event loop run every command it read in one iteration, flush once, and then reply to all of them. Concurrent writers share one flush instead of paying for one each. Nothing waits on a timer, so a lone write is flushed immediately, and a group is capped at 256 commands. Replies and replica propagation still wait for the flush.

In this mode the write is applied to memory before the flush. If the flush fails, the affected clients get an error, later writes are rejected, and memory can hold writes that were never acknowledged until the process restarts from the WAL. Set `group_commit: false` to flush before applying each command instead.

A background flush failure under `everysec` is reported by the next write, and later writes are then rejected. `INFO persistence` reports `wal_group_commit_syncs` and `wal_group_commit_writes`, so the average group size is `writes / syncs`.

Durable write throughput, from `go test -run '^$' -bench DurableSet -benchtime=3s ./internal/wal` (`SET` through the engine with a real WAL file and 50 concurrent clients, no TCP layer, Go 1.26.4, Apple M1 Pro):

| Configuration | Time/op | Writes/sec |
| --- | --- | --- |
| `always`, no group commit | 4.130 ms | ~242 |
| `always`, group commit | 140.4 µs | ~7,100 |
| `everysec` | 4.067 µs | ~246,000 |
| `no` | 4.026 µs | ~248,000 |

macOS flushes to the physical disk on every `fsync`, so the per-write cost is much higher than on a typical Linux SSD. Group commit spreads that cost across clients that wait together and does not speed up a single sequential client.

### Replication

- Replication is **asynchronous**: the primary replies to the client without waiting for replicas.
- A new replica receives a full snapshot, then a live stream of writes.
- A replica that reconnects quickly only receives the writes it missed (from an in-memory backlog).
- A replica that falls too far behind is disconnected, so it never slows down the primary.
- Replicas are read-only, do not persist to disk, and cannot be promoted to primary.

### Supported commands

| Category    | Commands                                                |
| ----------- | ------------------------------------------------------- |
| String/TTL  | `SET`, `GET`, `DEL`, `EXPIRE`, `PEXPIREAT`, `TTL`       |
| Set         | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`        |
| List        | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`      |
| Hash        | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HEXISTS`, `HLEN`    |
| Sorted set  | `ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZCARD`, `ZRANGE`    |
| Transaction | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`          |
| Server      | `PING`, `AUTH`, `INFO`, `KEYS`, `FLUSHDB`, `FLUSHALL`   |

Not implemented: ACL users, scripting, pub/sub, clustering, sharding, and replica promotion.

## Getting Started

### Requirements

- Go 1.25 or newer
- Linux or macOS
- Make
- `redis-cli` (optional, for trying commands)

### Build

```bash
git clone https://github.com/nolannguyen1212/memkv.git
cd memkv
make build
```

The binary is written to `bin/memkv`.

### Run

Start a primary using `config.yaml`:

```bash
make run
```

Connect with the password from `server.auth`:

```bash
redis-cli -p 6379 -a secretpassword --no-auth-warning
```

```text
127.0.0.1:6379> SET greeting hello
OK
127.0.0.1:6379> GET greeting
"hello"
```

Start the sample replica on port `6380`:

```bash
make replica
redis-cli -p 6380 -a secretpassword --no-auth-warning GET greeting
```

Use other config files with `make run CONFIG=path/to/primary.yaml` or `make replica REPLICA_CONFIG=path/to/replica.yaml`. Each replica needs its own `server.addr`.

### Configuration

MemKV reads a YAML file and rejects unknown fields.

```yaml
server:
  addr: ":6379"
  read_timeout: 300          # seconds, idle clients are closed
  write_timeout: 300         # seconds, replication links
  auth: secretpassword
  resp:
    max_bulk_length: 16777216
    max_array_length: 1024
    max_depth: 8
    max_line_length: 65536

replication:
  role: primary              # primary | replica
  primary_addr: ""           # replica only
  username: ""               # replica only: empty or "default"
  password: ""               # replica only
  backlog_size: 1048576      # bytes

persistence:
  wal:
    enabled: true
    filename: memkv.wal
    rewrite_interval: 3600   # seconds
    max_size_mb: 64
    fsync_policy: always     # always | everysec | no
    group_commit: true       # share one flush across a batch of writes (always only)
  snapshot:
    enabled: false
    filename: dump.mksp

datastructure:
  expiration:
    check_interval: 1        # seconds

memory:
  max_keys: 5000000          # omit for no limit
```

Notes:

- A replica must set `role: replica`, set `primary_addr` and the primary's credentials, and disable both WAL and snapshot.
- When WAL and snapshot are both enabled, automatic WAL rewrite is turned off.

## Testing

```bash
make test
go test -race -count=1 ./...
go vet ./...
golangci-lint run
```

Fuzz tests:

```bash
go test -run '^$' -fuzz FuzzDecode -fuzztime 30s ./internal/resp
go test -run '^$' -fuzz FuzzDecodeRecord -fuzztime 30s ./internal/wal
go test -run '^$' -fuzz FuzzDecode -fuzztime 30s ./internal/snapshot
go test -run '^$' -fuzz FuzzParseCommand -fuzztime 30s ./internal/server
```
