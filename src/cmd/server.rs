//! Server / connection commands.

use super::Ctx;
use crate::persist::rdb;
use crate::resp::{Args, Reply};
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
    Reply::Int(ctx.store.len() as i64)
}

/// FLUSHALL / FLUSHDB (one database, so they are the same).
pub fn flushall(ctx: &mut Ctx, _args: &Args) -> Reply {
    ctx.store.flush();
    Reply::OK
}

pub fn save(ctx: &mut Ctx, _args: &Args) -> Reply {
    match rdb::save(ctx.store, &rdb::rdb_path(ctx.dir)) {
        Ok(()) => Reply::OK,
        Err(e) => Reply::err(format!("ERR save failed: {e}")),
    }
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
    let (keys, expires) = ctx.store.counts();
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
         \r\n# Keyspace\r\n\
         db0:keys={},expires={}\r\n",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::mem::size_of::<usize>() * 8,
        std::process::id(),
        uptime,
        clients,
        keys,
        expires,
    );
    Reply::Bulk(body.into_bytes())
}

/// CONFIG GET/RESETSTAT/REWRITE are accepted as benign stubs (redis-benchmark
/// and several clients probe CONFIG GET on connect); CONFIG SET is refused
/// honestly since nothing is configurable at runtime.
pub fn config(_ctx: &mut Ctx, args: &Args) -> Reply {
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    match sub.as_str() {
        "GET" => Reply::Array(vec![]),
        "RESETSTAT" | "REWRITE" => Reply::OK,
        "SET" => Reply::err("ERR CONFIG SET is not supported"),
        other => Reply::err(format!("ERR Unknown CONFIG subcommand '{other}'")),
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
