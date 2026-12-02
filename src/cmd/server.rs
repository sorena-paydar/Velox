//! Server / connection commands.

use super::{read_shard, write_shard, Ctx};
use crate::persist::rdb;
use crate::resp::{Args, Reply};
use crate::store::N_SHARDS;
use std::sync::Arc;

pub fn ping(_ctx: &mut Ctx, args: &Args) -> Reply {
    match args.len() {
        1 => Reply::Simple("PONG"),
        2 => Reply::Bulk(args[1].clone()),
        _ => Reply::wrong_args("PING"),
    }
}

pub fn echo(_ctx: &mut Ctx, args: &Args) -> Reply {
    Reply::Bulk(args[1].clone())
}

/// Stub: enough for clients (like redis-cli) that probe COMMAND / COMMAND DOCS
/// on connect.
pub fn command(_ctx: &mut Ctx, _args: &Args) -> Reply {
    Reply::Array(vec![])
}

pub fn dbsize(ctx: &mut Ctx, _args: &Args) -> Reply {
    let mut n = 0usize;
    for i in 0..N_SHARDS {
        n += read_shard(ctx, i, |shard, now| {
            shard.map.values().filter(|e| !e.is_expired(now)).count()
        });
    }
    Reply::Int(n as i64)
}

/// FLUSHALL / FLUSHDB (one database, so they are the same).
pub fn flushall(ctx: &mut Ctx, _args: &Args) -> Reply {
    for i in 0..N_SHARDS {
        write_shard(ctx, i, |shard, _| {
            shard.map.clear();
            shard.map.shrink_to_fit();
        });
    }
    Reply::OK
}

pub fn save(ctx: &mut Ctx, _args: &Args) -> Reply {
    if ctx.world.is_some() {
        // The snapshot writer takes its own shard locks, which a transaction
        // already holds — refuse instead of deadlocking.
        return Reply::err("ERR SAVE is not allowed inside MULTI (use BGSAVE)");
    }
    match rdb::save(ctx.store, &rdb::rdb_path(ctx.dir)) {
        Ok(()) => Reply::OK,
        Err(e) => Reply::err(format!("ERR save failed: {e}")),
    }
}

pub fn bgsave(ctx: &mut Ctx, _args: &Args) -> Reply {
    let store = Arc::clone(ctx.store);
    let path = rdb::rdb_path(ctx.dir);
    std::thread::spawn(move || {
        if let Err(e) = rdb::save(&store, &path) {
            eprintln!("[velox] background save failed: {e}");
        }
    });
    Reply::Simple("Background saving started")
}

/// INFO [section] — the fields monitoring tools and clients most often probe.
/// `redis_version` is reported for compatibility gating, as other
/// Redis-compatible servers do; `velox_version` is the real one.
pub fn info(ctx: &mut Ctx, _args: &Args) -> Reply {
    let uptime = crate::server::STARTED_AT
        .get()
        .map(|t| t.elapsed().as_secs())
        .unwrap_or(0);
    let clients = crate::server::CONNECTED_CLIENTS.load(std::sync::atomic::Ordering::Relaxed);
    let (mut keys, mut expires) = (0usize, 0usize);
    for i in 0..N_SHARDS {
        let (k, x) = read_shard(ctx, i, |shard, now| {
            let mut k = 0;
            let mut x = 0;
            for e in shard.map.values() {
                if !e.is_expired(now) {
                    k += 1;
                    if e.expire_at().is_some() {
                        x += 1;
                    }
                }
            }
            (k, x)
        });
        keys += k;
        expires += x;
    }
    let body = format!(
        "# Server\r\n\
         velox_version:{}\r\n\
         redis_version:7.0.0\r\n\
         os:{}\r\n\
         arch_bits:{}\r\n\
         process_id:{}\r\n\
         uptime_in_seconds:{}\r\n\
         \r\n# Clients\r\n\
         connected_clients:{}\r\n\
         \r\n# Memory\r\n\
         used_memory:{}\r\n\
         used_memory_human:{}\r\n\
         maxmemory:{}\r\n\
         maxmemory_policy:{}\r\n\
         \r\n# Keyspace\r\n\
         db0:keys={},expires={}\r\n",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::mem::size_of::<usize>() * 8,
        std::process::id(),
        uptime,
        clients,
        crate::alloc::used_memory(),
        human_bytes(crate::alloc::used_memory()),
        ctx.maxmemory,
        ctx.policy.name(),
        keys,
        expires,
    );
    Reply::Bulk(body.into_bytes())
}

fn human_bytes(n: usize) -> String {
    if n >= 1 << 30 {
        format!("{:.2}G", n as f64 / (1u64 << 30) as f64)
    } else if n >= 1 << 20 {
        format!("{:.2}M", n as f64 / (1 << 20) as f64)
    } else if n >= 1 << 10 {
        format!("{:.2}K", n as f64 / (1 << 10) as f64)
    } else {
        format!("{n}B")
    }
}

/// CONFIG GET answers the handful of parameters Velox actually has (clients
/// and tools probe these on connect); CONFIG SET is refused honestly since
/// nothing is configurable at runtime yet.
pub fn config(ctx: &mut Ctx, args: &Args) -> Reply {
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "GET" => {
            let pattern = args.get(2).cloned().unwrap_or_else(|| b"*".to_vec());
            let known: [(&str, String); 3] = [
                ("maxmemory", ctx.maxmemory.to_string()),
                ("maxmemory-policy", ctx.policy.name().to_string()),
                (
                    "appendonly",
                    if ctx.aof_on { "yes" } else { "no" }.to_string(),
                ),
            ];
            let mut out = Vec::new();
            for (name, value) in known {
                if crate::cmd::scan::glob_match(&pattern, name.as_bytes()) {
                    out.push(Reply::Bulk(name.as_bytes().to_vec()));
                    out.push(Reply::Bulk(value.into_bytes()));
                }
            }
            Reply::Array(out)
        }
        "RESETSTAT" | "REWRITE" => Reply::OK,
        "SET" => Reply::err("ERR CONFIG SET is not supported"),
        other => Reply::err(format!("ERR Unknown CONFIG subcommand '{other}'")),
    }
}
