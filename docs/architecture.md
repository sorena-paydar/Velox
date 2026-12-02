# Velox — System Architecture

> Living document; updated as the system evolves.

## What Velox is

Velox is a Redis-compatible key-value store built from scratch in Rust. It is
wire-compatible with Redis clients via the RESP2 protocol and explores a
design Redis deliberately avoids: executing commands on many cores at once
against a sharded keyspace.

| Capability      | Vanilla Redis              | Velox                                   |
| --------------- | -------------------------- | --------------------------------------- |
| Threading model | Single-threaded commands   | Multi-threaded, sharded keyspace        |
| Concurrency     | Serialized                 | Parallel; per-shard reader-writer locks |
| TTL tracking    | Separate `expires` dict    | Embedded in the entry (one lookup)      |
| Memory safety   | Hand-audited C             | Safe Rust (no `unsafe` in the tree)     |

## Threading model

Velox runs on tokio's multi-threaded runtime with one worker thread per
logical core (configurable via `--threads`). Each accepted connection becomes
a task; the runtime schedules tasks across workers with work stealing, so a
hot connection can't starve the rest and no application-level routing is
needed.

Command handlers are deliberately **synchronous**: they parse, take one shard
lock, mutate, and return. No handler ever holds a lock across an `await`,
which keeps lock hold times bounded to the duration of one in-memory
operation. Parallelism comes from the keyspace sharding, not from making
individual commands async.

```mermaid
graph TD
    subgraph runtime["tokio runtime — N workers (1/core)"]
        T0["worker 0"]
        T1["worker 1"]
        TN["worker N…"]
    end
    subgraph conns["connection tasks (M ≫ N)"]
        C0["conn task"]
        C1["conn task"]
        CM["conn task …"]
    end
    conns -->|work stealing| runtime
    runtime --> S["sharded store"]
```

## The sharded keyspace

The store is `256` shards, each a plain `HashMap<Vec<u8>, Entry>` behind its
own `parking_lot::RwLock`. A key's shard is chosen by FNV-1a hash. The rules:

- **Single-key commands** lock exactly one shard, for the whole
  read-modify-write — `INCR`, `APPEND`, `ZADD` etc. are atomic.
- **Readers don't block readers**: `GET`s against the same shard proceed in
  parallel under the read lock.
- **Two-key commands** (`SMOVE`) lock both shards in index order, so the move
  is atomic and deadlock-free.
- **Multi-key commands** (`MGET`, `MSET`, `SUNIONSTORE`, `DEL k1 k2 …`) lock
  shard-by-shard sequentially. Each per-key step is atomic; the command as a
  whole is not a transaction. This mirrors the trade-off a sharded design
  makes everywhere (Redis Cluster makes the same one).

```mermaid
graph LR
    K["key bytes"] -->|FNV-1a & 255| X["shard index"]
    X --> S0["shard 0<br/>RwLock(HashMap)"]
    X --> S1["shard 1<br/>RwLock(HashMap)"]
    X --> SN["shard 255<br/>RwLock(HashMap)"]
```

### Values

```rust
enum Value {
    Str(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Hash(HashMap<Vec<u8>, Vec<u8>>),
    Set(HashSet<Vec<u8>>),
    ZSet(ZSet), // HashMap<member, score> + BTreeSet<(Score, member)>
}
```

The sorted set pairs a hash (O(1) `ZSCORE`) with a B-tree ordered by
`(score, member)` (ordered iteration for `ZRANGE*`). A skiplist would give
O(log n) `ZRANK` instead of O(n), but the B-tree keeps the implementation
100% safe Rust; swap it if rank-heavy workloads matter.

Collections follow Redis semantics: a collection that becomes empty deletes
its key; writing to a missing key creates it.

## Expiry

The expiry deadline is an `Option<u64>` (ms since epoch) **inside the
entry** — checking it costs nothing extra on the hot path, versus Redis'
second lookup into a separate `expires` dict. Enforcement is two-layered:

1. **Lazy**: every read filters expired entries out (write paths also reap
   them on the spot).
2. **Active**: a background task sweeps 4 shards every 25 ms (full keyspace
   cycle ≈ 1.6 s), removing expired entries so memory is actually reclaimed
   even for keys nobody touches again.

## Memory limit and eviction

Used memory is exact: a counting global allocator (sharded over 64 padded
slots to stay contention-free at millions of ops/s) tracks every live heap
byte, the same approach as Redis' zmalloc. With `--maxmemory` set, each write
first checks the counter; over the limit, victims are evicted one at a time —
sampled from randomly-seeded shard maps, picked by policy (approximate LRU
via a 16-bit clock packed into the entry's spare expiry bits, soonest-TTL, or
random; all-keys or volatile-only) — until the process is back under. If
nothing is evictable, the write answers the standard `OOM` error; reads
always proceed. Evictions propagate to the AOF as `DEL`s.

## Protocol layer

`src/resp.rs` implements an incremental RESP2 parser: it consumes complete
commands from the connection buffer and returns "need more bytes" otherwise,
so partial reads and pipelining fall out naturally. The connection loop
drains *every* complete pipelined command before flushing one combined write
back — one syscall per batch, not per reply. Inline (telnet-style) commands
are supported. Protocol bounds (max argc, max bulk length, max inline length)
mirror Redis and malformed input closes the connection.

## Persistence

### Snapshots (`velox.rdb`)

`SAVE` (blocking) and `BGSAVE` (background thread) serialize the whole
keyspace to a length-prefixed binary format, shard by shard under each
shard's read lock, then atomically rename into place after an `fsync`. The
snapshot is loaded on startup; already-expired entries are skipped. On
ctrl-c the server snapshots before exiting (unless running append-only).

### Append-only file (`velox.aof`, `--appendonly`)

Every effective write command is RESP-encoded and fed over a channel to a
single writer task that batches and fsyncs once per second (`everysec`).
Replay runs the log through the normal dispatcher before the server accepts
connections. Two rewrites keep replay deterministic:

- Relative TTLs become absolute: `EXPIRE k 10` is logged as
  `PEXPIREAT k <now+10000>`; `SETEX`/`PSETEX`/`SET … EX n` likewise.
- Nondeterministic commands log their effect: `SPOP` is logged as the `SREM`
  of the members it actually removed.

A truncated final command (crash mid-append) is detected and ignored.

## Testing strategy

- **Unit tests** per module: parser round-trips and incremental feeding, glob
  matcher, zset ordering, shard expiry, RDB round-trip.
- **End-to-end tests** (`tests/integration.rs`) boot real servers on
  ephemeral ports and speak RESP2 over TCP: every data type, SET options,
  TTL behavior, WRONGTYPE errors, pipelining, 8 concurrent clients hitting a
  shared counter (asserting no lost updates), SCAN completeness over 500
  keys, snapshot restore, and AOF replay including the SPOP/EXPIRE rewrites.

## Transactions

`MULTI`/`EXEC`/`DISCARD` follow Redis semantics: commands queue with
`+QUEUED`, queue-time validation failures poison the transaction
(`EXECABORT`), runtime errors inside EXEC do not abort the rest, and
`DISCARD` drops the queue. Atomicity comes from EXEC taking every shard's
write lock in index order for the duration of the queue — heavyweight for
the transaction, but **zero cost on the normal path**: non-transactional
commands take exactly the same single-shard locks as before. `WATCH` is not
implemented yet. `SAVE` is refused inside MULTI (the snapshot writer takes
shard locks the transaction already holds); `BGSAVE` is fine.

## Known trade-offs

- `ZRANK` and score-range scans are O(n) over the B-tree iterator (vs. a
  skiplist's O(log n) seek). Fine until sorted sets get large.
- `SCAN` cursors are positional per shard; like Redis, a scan concurrent with
  writes is best-effort — keys present for the whole scan are always
  returned, but the guarantee is only per stable keyspace.
- Multi-key commands are not cross-shard transactions outside MULTI/EXEC
  (see above).
- Per-key memory is ~170 bytes for small values (boxed collection variants,
  `Box<[u8]>` storage, sentinel expiry) vs ~151 for Redis — a 13% premium,
  down from 75% before the layout pass.
- Deeply pipelined write bursts contend on shard write-locks: SET tracks
  Redis through pipeline depth 16 and pulls ahead ~2× at depth 32, where
  reads lead from depth 16. The write path is the optimization frontier.
- One logical database; `FLUSHDB` == `FLUSHALL`. No `SELECT`, pub/sub,
  MULTI/EXEC, or replication yet — see the roadmap below.

## Roadmap

- [x] `MULTI`/`EXEC`/`DISCARD` (queue per connection, EXEC locks all shards)
- [ ] `WATCH` (optimistic locking; needs cheap per-key versioning)
- [ ] Pub/Sub
- [ ] Skiplist-backed zset for O(log n) ranks
- [ ] AOF rewrite/compaction (`BGREWRITEAOF`)
- [ ] `INFO`, `CONFIG GET/SET`, keyspace notifications
