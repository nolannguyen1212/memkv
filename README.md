# MemKV

[![CI](https://github.com/nolannguyen1212/memkv/actions/workflows/ci.yml/badge.svg)](https://github.com/nolannguyen1212/memkv/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

MemKV is an in-memory key-value store written in Go. It speaks the RESP2 wire protocol, so command-line clients can talk to it directly. It is a study of how an in-memory database works end to end: networking, durability and replication.

A single-threaded event loop serves every client. A write-ahead log makes writes durable, and group commit keeps that affordable. Snapshots speed up restarts, and asynchronous replication keeps copies on other nodes. On top sit strings, lists, hashes, sets, sorted sets, key expiration and `MULTI` / `EXEC` transactions.

Pub/sub, scripting, clustering and Windows are out of scope. [How it works](#how-it-works) explains how the parts that are there fit together and why they are built the way they are.

## How to run

### Requirements

- Go 1.25 or newer
- Linux or macOS
- `make`
- `redis-cli` (optional, to try it out)

### Start a server

```bash
git clone https://github.com/nolannguyen1212/memkv.git
cd memkv
make run
```

This starts a primary on port 6379 with the settings in `config.yaml`. Use `make run CONFIG=path/to/primary.yaml` for your own file, or `make build` to get a binary in `bin/memkv`.

### Connect

In another terminal, use the password from `config.yaml`:

```bash
redis-cli -p 6379 -a secretpassword --no-auth-warning
```

```text
127.0.0.1:6379> SET greeting hello
OK
127.0.0.1:6379> GET greeting
"hello"
```

### Add a replica

```bash
make replica
redis-cli -p 6380 -a secretpassword --no-auth-warning GET greeting
```

This starts a replica on port 6380 using `config.replica.yaml`. It first receives a full copy of the data and then follows the primary's writes. Each replica needs its own `server.addr`, and `make replica REPLICA_CONFIG=path/to/replica.yaml` uses your own file.

### Configuration

MemKV reads a YAML file and rejects unknown fields. The settings you are most likely to change:

| Setting | Effect |
| --- | --- |
| `persistence.wal.fsync_policy` and `group_commit` | The durability and throughput trade-off, see [Durability](#durability) |
| `persistence.snapshot.enabled` | Save a snapshot on shutdown for fast restarts; turns off automatic WAL rewrite |
| `replication.role`, `primary_addr`, `username`, `password` | A replica must set `role: replica` and the primary's address and credentials, with both WAL and snapshot disabled |
| `replication.backlog_size` | How many bytes of recent writes the primary keeps for partial resync, see [Replication](#replication) |
| `server.read_timeout` | Seconds before an idle client is closed |
| `memory.max_keys` | Key limit that triggers FIFO eviction; omit for no limit |

## How it works

<p align="center"><img src="assets/architecture.svg" width="880" alt="MemKV architecture: clients reach an epoll or kqueue wait, then one event loop reads and parses, executes, syncs the WAL once per batch and writes replies; the store, the WAL, the snapshot, the replication backlog and the replicas sit below, with dashed arrows for the load and replay that happen at startup"></p>

### Single-threaded event loop

Commands run on a single-threaded event loop built on I/O multiplexing (`epoll` on Linux, `kqueue` on macOS), so one thread can watch thousands of sockets without blocking on any of them. Commands execute one at a time on that thread, so every command is atomic and the store needs no per-key locking.

Each pass of the loop does five things, numbered in the diagram: wait until some sockets are ready, read and parse their bytes, execute the commands one after another, sync the WAL once for all the writes of this pass, and write the replies back.

Network bytes do not arrive as neat commands. A request can be split across reads, or one read can hold several pipelined requests. So each client has an input buffer, and the parser says whether it holds a complete request, an incomplete one (wait for more bytes) or an invalid one (close the connection).

Replication, snapshots and WAL rewrites run in the background and take the same mutex as the loop, so they never touch the data at the same time. A replica's connection leaves the loop and is served by a worker of its own.

The trade-off is head-of-line blocking: commands run one at a time, so a slow command, or a slow disk during `fsync`, delays every client.

### Durability

Every write is appended to a write-ahead log (WAL) before the client hears `OK`. Each record carries a checksum, and a `MULTI` / `EXEC` block is one record, so a transaction is recovered whole or not at all. On startup MemKV replays the log. A half-written record at the end, which a crash mid-write leaves, is trimmed, while corruption anywhere else stops the startup instead of silently dropping data.

The expensive part is `fsync`, which forces the data onto the disk. The policy `persistence.wal.fsync_policy` decides how often it happens:

| Policy | When the log is flushed | Acknowledged writes lost in a crash |
| --- | --- | --- |
| `always` (default) | Before the reply | None |
| `everysec` | By a background worker, once per second | Up to one second |
| `no` | On shutdown only; the OS decides otherwise | Whatever the OS had not flushed |

<p align="center"><img src="assets/group-commit.svg" width="880" alt="Without group commit every write pays for its own fsync. With group commit three writes are executed, flushed once, and then answered together"></p>

With `always`, one `fsync` per write caps a disk at a few hundred writes per second. The event loop avoids that with **group commit**. It runs every command it read in one pass, flushes once, and only then replies to all of them, so concurrent writers share the cost of one flush. Nothing waits on a timer, which means a lone write is flushed immediately, and a group is capped at 256 commands. Replies, and the stream sent to replicas, are held back until the flush has succeeded. The [numbers](#group-commit) show how much this matters.

There is a trade-off in this mode. The write is applied to memory before the flush, so if the flush fails, the affected clients get an error, later writes are rejected with `MISCONF`, and memory may hold writes that were never acknowledged until the process restarts from the log. Setting `group_commit: false` flushes before applying each command instead, at the cost of throughput.

### Snapshots and log rewrite

Snapshots exist to make restarts fast. When they are enabled, MemKV saves the whole dataset on graceful shutdown together with how far into the WAL it reaches. On the next start it loads the snapshot and replays only the newer part of the log. When snapshots are off, the log would grow forever, so MemKV rewrites it periodically (by size or by time) as a compact log of the current state, swapped in with an atomic rename.

### Replication

Replication is asynchronous: the primary replies to the client without waiting for any replica. This keeps writes fast and means a slow or dead replica can never hold the primary back, but it also means a write acknowledged by the primary can be lost if the primary dies before the replica saw it.

#### The backlog

The primary turns its writes into a stream of commands and numbers every byte of it, so any position in the stream is an offset. The backlog keeps the most recent part of that stream in a fixed-size ring buffer in memory, one byte per slot. With the default `replication.backlog_size` of 1 MiB that is 1,048,576 slots, and the byte at offset `o` lives in slot `o mod 1,048,576`.

<p align="center"><img src="assets/ring-buffer.svg" width="880" alt="A ring buffer of 1,048,576 slots numbered 0 to 1,048,575 with the middle slots elided; slots 0 to 2 are written, the head points at slot 0 and the tail at slot 3"></p>

Two offsets describe the buffer: the `head` is the oldest byte still kept, and the `tail` is where the next write goes. At first the `head` stays at slot 0 while the `tail` moves forward. When the `tail` reaches the last slot it wraps around to slot 0 and starts overwriting the oldest bytes, and from then on the `head` moves forward together with it. Offsets only grow, so the primary can always tell whether a replica's offset is still inside the window between `head` and `tail`.

#### Command propagation

<p align="center"><img src="assets/replication.svg" width="880" alt="Top: a write is encoded as RESP commands, copied into the backlog and queued for each replica, which applies it. Bottom: a reconnecting replica gets only the missing commands if its offset is still in the backlog, otherwise a snapshot, and then propagation resumes"></p>

A replica is kept up to date by receiving commands, not by copying the WAL file. For every write:

1. **Write.** The primary waits until the write is in the WAL, and flushed when the policy asks for it, and only then hands it to replication. A write that failed to reach the log is never sent.
2. **Encode.** The write becomes RESP commands. These are not the client's original text: a relative expiry such as `EX` is turned into an absolute time (`PXAT`), so replaying the command later gives the same result. A `MULTI` / `EXEC` block is encoded as one batch, so the replica applies it as a unit, and a key that expires on the primary is sent as a `DEL`.
3. **Queue.** The bytes are appended to the backlog and put on a bounded queue that belongs to each replica. A writer takes them off in order and sends them over the connection. A replica that cannot keep up and fills its queue is disconnected instead of letting memory grow.
4. **Apply.** The replica decodes each command, applies it to its own data, and moves its offset forward by the number of bytes it consumed. The primary counts the same bytes, so the offset says exactly how much of the stream the replica has seen.

#### Reconnecting

When a replica connects it sends `PSYNC` with the id of the stream it last followed and the offset it reached, and the primary answers in one of two ways:

- **Partial resync** (`+CONTINUE`). If the id matches and the offset is still inside the backlog window, the primary sends only the commands the replica missed. This is the common case after a short network blip.
- **Full resync** (`+FULLRESYNC`). If the replica is new, or its offset has already been overwritten, the primary sends a snapshot of the dataset together with the offset it corresponds to, then keeps sending commands from that offset.

Either way, propagation then continues as above. Replicas are read-only and keep no files of their own. There is no failover: nothing promotes a replica when the primary dies, and there is no consensus protocol deciding who is the primary.

### Data, expiration and transactions

Each key holds one entry with a type, a value, a version number and an optional expiry time. Strings are plain values, sets are hash sets, lists are circular deques, hashes are maps, and sorted sets keep a score map plus a sorted slice.

Keys expire in two ways: a key is checked when it is read, and a background pass deletes due keys in small batches, using a min-heap ordered by expiry time.

That version number also powers optimistic transactions. Every write bumps the key's version. `WATCH` remembers the versions it saw, and `EXEC` gives up and returns a null reply if any of them changed. Commands between `MULTI` and `EXEC` are validated and queued. On `EXEC`, they run first against a staged copy of the data. If they all succeed, their writes go to the WAL as one record and the copy is swapped in, which is what makes a transaction atomic and recoverable.

With `memory.max_keys` set, creating a key beyond the limit evicts the oldest key first (FIFO), and the eviction is logged and replicated as a deletion like any other write.

## Performance

Both measurements are rough and vary between runs.

### Event loop

Pipelined reads are about three times faster than with a thread per connection and a command queue, because a batch of commands now costs one pass instead of one channel round trip each.

| Pipeline | Command | Thread per connection | Event loop |
| --- | --- | --- | --- |
| 1 | `GET` | ~190,000/s | ~220,000/s |
| 1 | `SET` | ~30,000/s | ~32,000/s |
| 16 | `GET` | ~280,000/s | ~950,000/s |
| 16 | `SET` | ~33,000/s | ~95,000/s |

Measured with `redis-benchmark -c 100 -n 200000` against a Linux build in Docker on an Apple Silicon Mac, with `fsync_policy: always`. Pipelined `SET` replies arrive later (about 16 ms median instead of 3 ms) because they wait for the shared flush.

### Group commit

| Configuration | Time per write | Writes per second |
| --- | --- | --- |
| `always`, no group commit | 4.130 ms | ~242 |
| `always`, group commit | 140.4 µs | ~7,100 |
| `everysec` | 4.067 µs | ~246,000 |
| `no` | 4.026 µs | ~248,000 |

Measured through the engine with a real WAL file and 50 concurrent clients (Apple M1 Pro, no network). macOS flushes to the physical disk on every `fsync`, so the numbers are harsher than on a typical Linux SSD. Group commit helps concurrent clients and does nothing for a single sequential one.

## Testing

```bash
go test -race -count=1 ./...
go vet ./...
golangci-lint run
```

The parsers for the protocol, the WAL, the snapshot and server commands also have fuzz tests, for example `go test -run '^$' -fuzz FuzzDecode -fuzztime 30s ./internal/resp`, and `make bench` runs the benchmarks.
