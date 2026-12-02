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
