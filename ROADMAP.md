# Roadmap: from benchmark winner to deployable cache

The architecture is validated (see the [benchmarks](https://sorena-paydar.github.io/Velox/#benchmarks)).
What stands between Velox and production use is not speed — it is trust,
compatibility, and operability. This roadmap is ordered by what removes the
most reasons to say "no".

## Phase 1 — safe to run (in progress)

- [x] `maxmemory` + eviction policies (noeviction, allkeys-lru,
      allkeys-random, volatile-lru, volatile-random, volatile-ttl) — a cache
      that cannot bound its memory is not a cache
- [x] `AUTH` (`requirepass`), TLS via rustls, bind 127.0.0.1 by default,
      protected mode (public bind without a password refuses to start)
- [ ] AOF rewrite (`BGREWRITEAOF` + auto-trigger on growth)
- [x] Differential testing: randomized command sequences fired at Velox and
      real Redis side by side, every reply diffed, running in CI
      (found 4 real divergences on day one; see tests/differential.rs)
- [x] RESP parser fuzzing (seeded + reproducible, runs inside `cargo test` on
      every CI push) and protocol hardening: 1 GB query-buffer cap, strict
      (string2ll) protocol integers, inline length enforced
- [ ] Crash-recovery tests (kill -9 mid-AOF)
- [ ] `SLOWLOG`, richer `INFO`, Prometheus metrics endpoint

## Phase 2 — drop-in compatibility

Ordered by ecosystem impact (one missing command breaks a whole library):

- [ ] `WATCH`/`UNWATCH` (optimistic locking)
- [ ] Pub/Sub (`SUBSCRIBE`/`PUBLISH`/patterns)
- [ ] Blocking ops (`BLPOP`, `BRPOP`)
- [ ] Lua scripting (`EVAL`/`EVALSHA`) — rate limiters and distributed locks
      depend on it
- [ ] RESP3 / `HELLO`
- [ ] Streams (`XADD` family)
- [ ] Published compatibility matrix, enforced in CI
- [ ] **Replicate *from* Redis** (speak PSYNC, ingest Redis RDB): attach →
      sync → flip traffic → flip back. Reversible migration is the feature
      that makes ops teams willing to try.

## Phase 3 — high availability

- [ ] Primary → replica replication (`REPLICAOF`)
- [ ] Failover story
- [ ] Jepsen-style consistency testing

## Phase 4 — keep the performance lead honest

- [ ] Multi-machine benchmarks over a real network; compare against Dragonfly
      and KeyDB, not only Redis
- [ ] Close the last of the memory gap (small-string encoding)
- [ ] Skiplist-backed sorted set (O(log n) ZRANK)
- [ ] Shard write-lock contention under deep write pipelining

## Phase 5 — adoption mechanics

- [ ] Semver releases, prebuilt binaries, Docker Hub image
- [ ] Changelog, security disclosure policy
- [ ] Ops runbook

## Positioning

Velox targets the **cache** niche first: a single-binary, memory-bounded,
multithreaded, MIT-licensed cache with modern defaults. Caches tolerate a
weak HA story (the data is reconstructible), which makes Phase 3 optional
for the first real users while Phases 1–2 are achievable without a team.
