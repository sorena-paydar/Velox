# Velox

A multi-threaded, Redis-compatible key-value store written in Rust.

Velox speaks the RESP2 wire protocol, so any Redis client works against it
unchanged. Where vanilla Redis executes commands on a single thread, Velox
shards its keyspace across 256 independently locked shards and runs commands
in parallel on one worker thread per core.

```
┌─ clients ──────────────────────────────────────────┐
│  redis-cli · redis-py · ioredis · any RESP2 client │
└───────────────┬────────────────────────────────────┘
                │ TCP :6399
┌───────────────▼────────────────────────────────────┐
│  tokio multi-threaded runtime (1 worker / core)    │
│  each connection = 1 task · pipelining supported   │
└───────────────┬────────────────────────────────────┘
┌───────────────▼────────────────────────────────────┐
│  sharded keyspace: 256 shards × parking_lot RwLock │
│  Str · List · Hash · Set · ZSet  (+ embedded TTL)  │
└───────────────┬────────────────────────────────────┘
┌───────────────▼────────────────────────────────────┐
│  persistence: RDB-style snapshots · everysec AOF   │
└────────────────────────────────────────────────────┘
```

## Features

- **~100 Redis commands** across strings, lists, hashes, sets, sorted sets,
  key expiry, and scanning (`SCAN`/`SSCAN`/`HSCAN`/`ZSCAN`, `KEYS`,
  glob `MATCH` patterns).
- **True multi-core execution** — commands from different connections run in
  parallel; per-shard `RwLock`s mean readers of the same shard don't block
  each other.
- **Expiry done once** — the deadline lives inside the entry (one lookup, no
  separate expires dict), enforced lazily on access and actively by a
  background sweeper.
- **Persistence** — point-in-time binary snapshots (`SAVE` / `BGSAVE`,
  auto-save on shutdown) and an optional append-only file with `everysec`
  fsync and deterministic replay (relative TTLs are rewritten to absolute
  `PEXPIREAT`s; `SPOP` is propagated as the `SREM` of what it actually
  popped).
- **Full pipelining** and inline (telnet-style) commands.

## Quick start

```sh
cargo run --release                  # listens on 0.0.0.0:6399
redis-cli -p 6399 ping               # PONG
```

Options:

```
velox [port] [--dir <path>] [--appendonly] [--threads <n>]
```

| Flag           | Default | Meaning                                   |
| -------------- | ------- | ----------------------------------------- |
| `port`         | `6399`  | TCP port to listen on                     |
| `--dir`        | `.`     | Directory for `velox.rdb` / `velox.aof`   |
| `--appendonly` | off     | Log every write; replay it on startup     |
| `--threads`    | cores   | Worker threads for the runtime            |

## Testing

```sh
cargo test        # unit tests + end-to-end RESP tests over real sockets
cargo clippy      # zero warnings policy
```

The integration suite boots real servers on ephemeral ports and covers every
data type, pipelining, concurrent writers (8 clients × 200 increments against
a shared counter), SCAN completeness, snapshot restore, and AOF replay.

## Design notes

See [docs/architecture.md](docs/architecture.md) for the full picture:
threading model, shard locking rules, TTL strategy, persistence formats, and
the trade-offs taken versus Redis semantics.

## License

MIT
