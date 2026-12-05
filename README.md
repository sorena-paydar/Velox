# Velox

[![CI](https://github.com/sorena-paydar/Velox/actions/workflows/ci.yml/badge.svg)](https://github.com/sorena-paydar/Velox/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A multi-threaded, Redis-compatible key-value store written in Rust.
**Website & docs:** [sorena-paydar.github.io/Velox](https://sorena-paydar.github.io/Velox/)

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

- **106 Redis commands** across strings, lists, hashes, sets, sorted sets,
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
- **maxmemory + eviction** — bound the cache and evict by approximate LRU,
  TTL, or random, over all keys or only volatile ones; exact used-memory
  accounting via a sharded counting allocator (zmalloc-style).
- **Transactions** — `MULTI`/`EXEC`/`DISCARD` with Redis semantics;
  EXEC is atomic across the whole keyspace at zero cost to
  non-transactional commands.
- **Full pipelining** and inline (telnet-style) commands.
- **Secure by default** — binds loopback only, protected mode, `AUTH`
  (`--requirepass`), and optional TLS via rustls.

## Quick start

```sh
cargo run --release                  # listens on 127.0.0.1:6399
redis-cli -p 6399 ping               # PONG
```

Or on Docker (the intended way to run it on macOS — the target platform is
Linux servers):

```sh
docker build -t velox .
docker run -d --name velox -p 6399:6399 -v velox-data:/data velox
```

Options:

```
velox [port] [--bind <addr>] [--dir <path>] [--appendonly] [--threads <n>]
      [--maxmemory <size>] [--maxmemory-policy <policy>]
      [--requirepass <password>] [--protected-mode yes|no]
      [--tls-cert <pem>] [--tls-key <pem>]
```

| Flag           | Default | Meaning                                   |
| -------------- | ------- | ----------------------------------------- |
| `port`         | `6399`  | TCP port to listen on                     |
| `--bind`       | `127.0.0.1` | Listen address; exposing is opt-in    |
| `--dir`        | `.`     | Directory for `velox.rdb` / `velox.aof`   |
| `--appendonly` | off     | Log every write; replay it on startup     |
| `--threads`    | cores   | Worker threads for the runtime            |
| `--maxmemory`  | 0 (off) | Memory limit, e.g. `512mb`, `4gb`         |
| `--maxmemory-policy` | noeviction | `allkeys-lru`, `volatile-ttl`, …    |
| `--requirepass` | none   | Require `AUTH` before any other command   |
| `--protected-mode` | yes  | Refuse non-loopback bind without password |
| `--tls-cert` / `--tls-key` | none | Serve TLS instead of plaintext (PEM) |

## Security

Velox ships with modern defaults: it listens on loopback only, and
**protected mode** refuses to start on a public address without a password —
exposure is a decision, never an accident. `AUTH` uses Redis's own
`NOAUTH`/`WRONGPASS` replies (including the ACL-style
`AUTH default <password>` form) so existing client libraries work unchanged,
and password comparison is constant-time. With `--tls-cert`/`--tls-key` the
port serves TLS (rustls) instead of plaintext.

## Testing

```sh
cargo test        # unit tests + end-to-end RESP tests over real sockets
cargo clippy      # zero warnings policy

# Differential testing against a real Redis (CI runs this on every push):
# seeded random command sequences hit Velox and Redis side by side and every
# reply is diffed — any divergence reports the seed for exact reproduction.
docker run -d -p 127.0.0.1:16379:6379 redis:7
VELOX_DIFF_REDIS=127.0.0.1:16379 cargo test --test differential
```

The integration suite boots real servers on ephemeral ports and covers every
data type, pipelining, concurrent writers (8 clients × 200 increments against
a shared counter), SCAN completeness, snapshot restore, and AOF replay.

## Benchmarks

A 54-point sweep with `redis-benchmark` and `memtier_benchmark` against Redis 7.4.12, both in Linux
containers on the same 10-CPU Docker VM (Apple M5), persistence disabled on
both, load generator in the same Docker network. Headlines:

| Workload                                  | Velox       | Redis 7.4   |
| ----------------------------------------- | ----------- | ----------- |
| Sustained 60 s mixed (memtier, 400 conns) | 669k ops/s  | 283k ops/s  |
| GET, 10,000 connections                   | 556k req/s  | 166k req/s  |
| &nbsp;&nbsp;&nbsp;p50 at 10,000 conns     | 9.2 ms      | 59.6 ms     |
| GET, peak (1,000 conns)                   | 724k req/s  | 420k req/s  |
| GET across a 3.2M-key dataset             | 470k req/s  | 285k req/s  |
| SET, pipeline 16                          | 2.67M req/s | 2.0M req/s  |
| Memory for 3.16M keys (Redis wins)        | 539 MiB     | 476 MiB     |

Redis saturates one core at 50 connections and plateaus; Velox keeps scaling.
Stated honestly: at light load Redis has tighter p95/p99 tails while Velox
wins the median and throughput, and deep write pipelines track Redis through
depth 16 before pulling ahead. Full curves, percentile tables, methodology
and caveats: [the benchmarks page](https://sorena-paydar.github.io/Velox/#benchmarks).
Reproduce with:

```sh
docker network create bench
docker run -d --name vx --network bench velox
docker run -d --name rd --network bench redis:7 redis-server --save '' --appendonly no
docker run --rm --network bench redis:7 redis-benchmark -h vx -p 6399 \
  -t set,get -n 1000000 -c 200 --threads 8 -r 100000 -q
docker run --rm --network bench redis:7 redis-benchmark -h rd -p 6379 \
  -t set,get -n 1000000 -c 200 --threads 8 -r 100000 -q
```

## Roadmap

What stands between Velox and replacing your Redis is written down honestly
in [ROADMAP.md](ROADMAP.md): security, AOF rewrite, differential testing,
WATCH/pub-sub/Lua, and replication — in the order that removes the most
reasons to say no.

## Design notes

See [docs/architecture.md](docs/architecture.md) for the full picture:
threading model, shard locking rules, TTL strategy, persistence formats, and
the trade-offs taken versus Redis semantics.

## License

MIT
