//! Differential testing: Velox vs a real Redis, reply by reply.
//!
//! A seeded generator produces randomized command sequences over a small,
//! colliding keyspace (so NX/XX branches, wrong-type errors, and empty-key
//! edge cases all fire constantly). Every command is sent to both servers and
//! the replies are compared; at the end the full keyspaces are dumped and
//! diffed too. Any divergence panics with the seed and the recent history, so
//! a failure is reproducible with `VELOX_DIFF_SEED=<seed>`.
//!
//! Comparison rules:
//! - Multi-bulk replies of unordered collections (SMEMBERS, HGETALL, KEYS, …)
//!   are sorted first (HGETALL as field/value pairs).
//! - When BOTH servers answer an error, only the error class (first word:
//!   ERR, WRONGTYPE, …) must match — wording is not part of the protocol.
//!
//! Needs a real Redis to compare against:
//!   VELOX_DIFF_REDIS=127.0.0.1:16379 cargo test --test differential
//! Knobs: VELOX_DIFF_OPS (default 20000), VELOX_DIFF_SEED (default random).
//! Without VELOX_DIFF_REDIS the test is a no-op, so plain `cargo test`
//! stays self-contained. CI runs it against a redis:7 service container.

mod common;

use common::{boot, temp_dir, Client, Resp};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::VecDeque;
use velox::config::Config;

const HISTORY: usize = 25;

struct Gen {
    rng: StdRng,
}

impl Gen {
    /// A key from one of five typed pools; 10% of the time deliberately from
    /// another type's pool to provoke WRONGTYPE paths.
    fn key(&mut self, kind: &str) -> String {
        let kinds = ["str", "list", "hash", "set", "zset"];
        let kind = if self.rng.gen_bool(0.1) {
            kinds[self.rng.gen_range(0..kinds.len())]
        } else {
            kind
        };
        format!("{kind}:{}", self.rng.gen_range(0..8))
    }

    fn val(&mut self) -> String {
        const POOL: &[&str] = &[
            "0", "1", "42", "-7", "100000", "hello", "world", "", "a b c", "x",
        ];
        if self.rng.gen_bool(0.15) {
            self.rng.gen_range(-1000i64..1000).to_string()
        } else {
            POOL[self.rng.gen_range(0..POOL.len())].to_string()
        }
    }

    fn int(&mut self, lo: i64, hi: i64) -> String {
        self.rng.gen_range(lo..hi).to_string()
    }

    fn field(&mut self) -> String {
        format!("f{}", self.rng.gen_range(0..6))
    }

    fn member(&mut self) -> String {
        format!("m{}", self.rng.gen_range(0..10))
    }

    fn command(&mut self) -> Vec<String> {
        let g = self;
        let pick = g.rng.gen_range(0..46u32);
        let cmd: Vec<String> = match pick {
            // --- strings ---
            0 => {
                let mut c = vec!["SET".into(), g.key("str"), g.val()];
                match g.rng.gen_range(0..4) {
                    0 => c.push("NX".into()),
                    1 => c.push("XX".into()),
                    _ => {}
                }
                c
            }
            1 => vec!["GET".into(), g.key("str")],
            2 => vec!["APPEND".into(), g.key("str"), g.val()],
            3 => vec!["STRLEN".into(), g.key("str")],
            4 => vec![
                "GETRANGE".into(),
                g.key("str"),
                g.int(-20, 20),
                g.int(-20, 20),
            ],
            5 => vec![
                if g.rng.gen_bool(0.5) { "INCR" } else { "DECR" }.into(),
                g.key("str"),
            ],
            6 => vec![
                if g.rng.gen_bool(0.5) {
                    "INCRBY"
                } else {
                    "DECRBY"
                }
                .into(),
                g.key("str"),
                g.int(-1000, 1000),
            ],
            7 => vec!["GETSET".into(), g.key("str"), g.val()],
            8 => vec!["GETDEL".into(), g.key("str")],
            9 => vec!["SETNX".into(), g.key("str"), g.val()],
            10 => vec!["MSET".into(), g.key("str"), g.val(), g.key("str"), g.val()],
            11 => vec!["MGET".into(), g.key("str"), g.key("str"), g.key("str")],
            12 => vec![
                "MSETNX".into(),
                g.key("str"),
                g.val(),
                g.key("str"),
                g.val(),
            ],
            // --- keyspace ---
            13 => vec!["DEL".into(), g.key("str"), g.key("list")],
            14 => vec!["EXISTS".into(), g.key("hash"), g.key("set")],
            15 => vec!["TYPE".into(), g.key("zset")],
            16 => vec!["PERSIST".into(), g.key("str")],
            17 => vec!["EXPIRE".into(), g.key("str"), "10000".into()],
            18 => vec!["SETEX".into(), g.key("str"), "10000".into(), g.val()],
            // --- lists ---
            19 => {
                let mut c = vec![
                    if g.rng.gen_bool(0.5) {
                        "LPUSH"
                    } else {
                        "RPUSH"
                    }
                    .into(),
                    g.key("list"),
                ];
                for _ in 0..g.rng.gen_range(1..4) {
                    c.push(g.val());
                }
                c
            }
            20 => vec![
                if g.rng.gen_bool(0.5) {
                    "LPUSHX"
                } else {
                    "RPUSHX"
                }
                .into(),
                g.key("list"),
                g.val(),
            ],
            21 => {
                let mut c = vec![
                    if g.rng.gen_bool(0.5) { "LPOP" } else { "RPOP" }.into(),
                    g.key("list"),
                ];
                if g.rng.gen_bool(0.3) {
                    c.push(g.int(0, 4));
                }
                c
            }
            22 => vec!["LLEN".into(), g.key("list")],
            23 => vec![
                "LRANGE".into(),
                g.key("list"),
                g.int(-10, 10),
                g.int(-10, 10),
            ],
            24 => vec!["LINDEX".into(), g.key("list"), g.int(-10, 10)],
            25 => vec!["LSET".into(), g.key("list"), g.int(-5, 5), g.val()],
            26 => vec!["LREM".into(), g.key("list"), g.int(-3, 3), g.val()],
            27 => vec![
                "LTRIM".into(),
                g.key("list"),
                g.int(-10, 10),
                g.int(-10, 10),
            ],
            28 => vec![
                "LINSERT".into(),
                g.key("list"),
                if g.rng.gen_bool(0.5) {
                    "BEFORE"
                } else {
                    "AFTER"
                }
                .into(),
                g.val(),
                g.val(),
            ],
            // --- hashes ---
            29 => vec![
                "HSET".into(),
                g.key("hash"),
                g.field(),
                g.val(),
                g.field(),
                g.val(),
            ],
            30 => vec!["HGET".into(), g.key("hash"), g.field()],
            31 => vec!["HDEL".into(), g.key("hash"), g.field(), g.field()],
            32 => vec!["HEXISTS".into(), g.key("hash"), g.field()],
            33 => vec!["HLEN".into(), g.key("hash")],
            34 => vec![
                "HINCRBY".into(),
                g.key("hash"),
                g.field(),
                g.int(-1000, 1000),
            ],
            35 => vec!["HMGET".into(), g.key("hash"), g.field(), g.field()],
            36 => vec!["HSETNX".into(), g.key("hash"), g.field(), g.val()],
            37 => vec![
                match g.rng.gen_range(0..3) {
                    0 => "HGETALL",
                    1 => "HKEYS",
                    _ => "HVALS",
                }
                .into(),
                g.key("hash"),
            ],
            // --- sets ---
            38 => {
                let mut c = vec!["SADD".into(), g.key("set")];
                for _ in 0..g.rng.gen_range(1..4) {
                    c.push(g.member());
                }
                c
            }
            39 => vec!["SREM".into(), g.key("set"), g.member()],
            40 => match g.rng.gen_range(0..4) {
                0 => vec!["SISMEMBER".into(), g.key("set"), g.member()],
                1 => vec!["SMISMEMBER".into(), g.key("set"), g.member(), g.member()],
                2 => vec!["SCARD".into(), g.key("set")],
                _ => vec!["SMEMBERS".into(), g.key("set")],
            },
            41 => vec!["SMOVE".into(), g.key("set"), g.key("set"), g.member()],
            42 => match g.rng.gen_range(0..4) {
                0 => vec!["SUNION".into(), g.key("set"), g.key("set")],
                1 => vec!["SINTER".into(), g.key("set"), g.key("set")],
                2 => vec!["SDIFF".into(), g.key("set"), g.key("set")],
                _ => vec!["SINTERCARD".into(), "2".into(), g.key("set"), g.key("set")],
            },
            // --- sorted sets ---
            43 => vec![
                "ZADD".into(),
                g.key("zset"),
                g.int(-100, 100),
                g.member(),
                g.int(-100, 100),
                g.member(),
            ],
            44 => match g.rng.gen_range(0..6) {
                0 => vec!["ZSCORE".into(), g.key("zset"), g.member()],
                1 => vec![
                    "ZINCRBY".into(),
                    g.key("zset"),
                    g.int(-100, 100),
                    g.member(),
                ],
                2 => vec!["ZREM".into(), g.key("zset"), g.member()],
                3 => vec!["ZCARD".into(), g.key("zset")],
                4 => vec![
                    "ZCOUNT".into(),
                    g.key("zset"),
                    g.int(-100, 0),
                    g.int(0, 100),
                ],
                _ => vec![
                    if g.rng.gen_bool(0.5) {
                        "ZRANK"
                    } else {
                        "ZREVRANK"
                    }
                    .into(),
                    g.key("zset"),
                    g.member(),
                ],
            },
            _ => {
                let mut c = vec![
                    "ZRANGE".into(),
                    g.key("zset"),
                    g.int(-10, 10),
                    g.int(-10, 10),
                ];
                if g.rng.gen_bool(0.5) {
                    c.push("WITHSCORES".into());
                }
                c
            }
        };
        cmd
    }
}

/// Sort replies of unordered collections so both servers' iteration orders
/// compare equal. HGETALL sorts (field, value) pairs.
fn normalize(cmd: &str, resp: Resp) -> Resp {
    match cmd {
        "HGETALL" => {
            if let Resp::Array(items) = resp {
                let mut pairs: Vec<(Resp, Resp)> = items
                    .chunks(2)
                    .map(|c| (c[0].clone(), c.get(1).cloned().unwrap_or(Resp::Nil)))
                    .collect();
                pairs.sort();
                Resp::Array(pairs.into_iter().flat_map(|(k, v)| [k, v]).collect())
            } else {
                resp
            }
        }
        "HKEYS" | "HVALS" | "SMEMBERS" | "SUNION" | "SINTER" | "SDIFF" | "KEYS" => {
            if let Resp::Array(mut items) = resp {
                items.sort();
                Resp::Array(items)
            } else {
                resp
            }
        }
        _ => resp,
    }
}

/// Exact equality, except that two errors only need the same class.
fn agree(a: &Resp, b: &Resp) -> bool {
    match (a, b) {
        (Resp::Err(x), Resp::Err(y)) => x.split(' ').next() == y.split(' ').next(),
        _ => a == b,
    }
}

struct Diff {
    velox: Client,
    redis: Client,
    seed: u64,
    history: VecDeque<String>,
}

impl Diff {
    async fn run(&mut self, args: Vec<String>, step: String) {
        let parts: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
        let cmd = parts[0];
        let rv = normalize(cmd, self.velox.cmd(&parts).await);
        let rr = normalize(cmd, self.redis.cmd(&parts).await);
        if !agree(&rv, &rr) {
            let history: Vec<&String> = self.history.iter().collect();
            panic!(
                "DIVERGENCE at {step} (reproduce with VELOX_DIFF_SEED={seed})\n\
                 command: {args:?}\n  velox: {rv:?}\n  redis: {rr:?}\n\
                 recent history:\n{history:#?}",
                seed = self.seed,
            );
        }
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        self.history.push_back(format!("{args:?} -> {rv:?}"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn differential_vs_real_redis() {
    let Ok(redis_addr) = std::env::var("VELOX_DIFF_REDIS") else {
        eprintln!(
            "differential test skipped: set VELOX_DIFF_REDIS=host:port \
             (e.g. a `docker run -p 127.0.0.1:16379:6379 redis:7` container)"
        );
        return;
    };
    let ops: usize = std::env::var("VELOX_DIFF_OPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20_000);
    let seed: u64 = std::env::var("VELOX_DIFF_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(rand::random);
    println!("differential run: {ops} ops, seed {seed}");

    let velox_addr = boot(Config {
        dir: temp_dir("diff"),
        ..Config::default()
    })
    .await;
    let mut d = Diff {
        velox: Client::connect(velox_addr).await,
        redis: Client::connect(redis_addr.as_str()).await,
        seed,
        history: VecDeque::new(),
    };
    // Both sides must start empty.
    d.velox.cmd(&["FLUSHALL"]).await;
    d.redis.cmd(&["FLUSHALL"]).await;

    let mut gen = Gen {
        rng: StdRng::seed_from_u64(seed),
    };
    for i in 0..ops {
        let cmd = gen.command();
        d.run(cmd, format!("op {i}/{ops}")).await;
    }

    // End-state: both keyspaces must be identical, key by key.
    let keys = match normalize("KEYS", d.velox.cmd(&["KEYS", "*"]).await) {
        Resp::Array(items) => items,
        other => panic!("KEYS * failed: {other:?}"),
    };
    d.run(vec!["KEYS".into(), "*".into()], "end-state KEYS".into())
        .await;
    for key in keys {
        let Resp::Bulk(k) = key else { continue };
        let k = String::from_utf8(k).unwrap();
        d.run(
            vec!["TYPE".into(), k.clone()],
            format!("end-state TYPE {k}"),
        )
        .await;
        let ty = match d.velox.cmd(&["TYPE", &k]).await {
            Resp::Simple(t) => t,
            other => panic!("TYPE {k} failed: {other:?}"),
        };
        let dump: Vec<String> = match ty.as_str() {
            "string" => vec!["GET".into(), k.clone()],
            "list" => vec!["LRANGE".into(), k.clone(), "0".into(), "-1".into()],
            "hash" => vec!["HGETALL".into(), k.clone()],
            "set" => vec!["SMEMBERS".into(), k.clone()],
            "zset" => vec![
                "ZRANGE".into(),
                k.clone(),
                "0".into(),
                "-1".into(),
                "WITHSCORES".into(),
            ],
            other => panic!("unexpected TYPE for {k}: {other}"),
        };
        d.run(dump, format!("end-state dump of {k}")).await;
    }
    println!("differential run passed: {ops} ops + end-state dump, seed {seed}");
}
