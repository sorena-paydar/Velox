//! Command dispatch.
//!
//! Every command is a plain synchronous function over the sharded store; the
//! dispatcher looks the name up in a static table, checks arity, and runs it.
//! Handlers never await and never hold a shard lock across an await, so
//! commands from different connections execute in parallel on the runtime's
//! worker threads.

pub mod hash;
pub mod keyspace;
pub mod list;
pub mod scan;
pub mod server;
pub mod set;
pub mod string;
pub mod zset;

use crate::resp::{Args, Reply};
use crate::store::{now_ms, Shard, Store};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};

/// Per-command execution context.
pub struct Ctx<'a> {
    pub store: &'a Arc<Store>,
    /// Directory holding persistence files.
    pub dir: &'a Path,
    /// A write handler may set this to replace what gets propagated to the
    /// AOF (e.g. a nondeterministic command propagates its actual effect).
    pub prop_override: Option<Vec<Args>>,
}

pub struct Cmd {
    pub name: &'static str,
    /// Redis-style arity: positive = exact argc (incl. name), negative = minimum.
    pub arity: i32,
    pub handler: fn(&mut Ctx, &Args) -> Reply,
    pub write: bool,
}

macro_rules! cmd {
    ($name:literal, $arity:literal, $handler:path) => {
        Cmd {
            name: $name,
            arity: $arity,
            handler: $handler,
            write: false,
        }
    };
    ($name:literal, $arity:literal, $handler:path, w) => {
        Cmd {
            name: $name,
            arity: $arity,
            handler: $handler,
            write: true,
        }
    };
}

pub static COMMANDS: &[Cmd] = &[
    // --- server / connection ---
    cmd!("PING", -1, server::ping),
    cmd!("ECHO", 2, server::echo),
    cmd!("COMMAND", -1, server::command),
    cmd!("DBSIZE", 1, server::dbsize),
    cmd!("FLUSHALL", -1, server::flushall, w),
    cmd!("FLUSHDB", -1, server::flushall, w),
    cmd!("SAVE", 1, server::save),
    cmd!("BGSAVE", 1, server::bgsave),
    // --- keyspace ---
    cmd!("DEL", -2, keyspace::del, w),
    cmd!("EXISTS", -2, keyspace::exists),
    cmd!("TYPE", 2, keyspace::type_cmd),
    cmd!("KEYS", 2, keyspace::keys),
    cmd!("SCAN", -2, keyspace::scan),
    cmd!("EXPIRE", 3, keyspace::expire, w),
    cmd!("PEXPIRE", 3, keyspace::expire, w),
    cmd!("EXPIREAT", 3, keyspace::expire, w),
    cmd!("PEXPIREAT", 3, keyspace::expire, w),
    cmd!("TTL", 2, keyspace::ttl),
    cmd!("PTTL", 2, keyspace::ttl),
    cmd!("EXPIRETIME", 2, keyspace::expiretime),
    cmd!("PEXPIRETIME", 2, keyspace::expiretime),
    cmd!("PERSIST", 2, keyspace::persist, w),
    // --- strings ---
    cmd!("GET", 2, string::get),
    cmd!("SET", -3, string::set, w),
    cmd!("SETNX", 3, string::setnx, w),
    cmd!("SETEX", 4, string::setex, w),
    cmd!("PSETEX", 4, string::setex, w),
    cmd!("GETSET", 3, string::getset, w),
    cmd!("GETDEL", 2, string::getdel, w),
    cmd!("APPEND", 3, string::append, w),
    cmd!("STRLEN", 2, string::strlen),
    cmd!("GETRANGE", 4, string::getrange),
    cmd!("SUBSTR", 4, string::getrange),
    cmd!("INCR", 2, string::incr, w),
    cmd!("DECR", 2, string::incr, w),
    cmd!("INCRBY", 3, string::incr, w),
    cmd!("DECRBY", 3, string::incr, w),
    cmd!("INCRBYFLOAT", 3, string::incrbyfloat, w),
    cmd!("MGET", -2, string::mget),
    cmd!("MSET", -3, string::mset, w),
    cmd!("MSETNX", -3, string::msetnx, w),
    // --- lists ---
    cmd!("LPUSH", -3, list::push, w),
    cmd!("RPUSH", -3, list::push, w),
    cmd!("LPUSHX", -3, list::push, w),
    cmd!("RPUSHX", -3, list::push, w),
    cmd!("LPOP", -2, list::pop, w),
    cmd!("RPOP", -2, list::pop, w),
    cmd!("LLEN", 2, list::llen),
    cmd!("LRANGE", 4, list::lrange),
    cmd!("LINDEX", 3, list::lindex),
    cmd!("LSET", 4, list::lset, w),
    cmd!("LREM", 4, list::lrem, w),
    cmd!("LTRIM", 4, list::ltrim, w),
    cmd!("LINSERT", 5, list::linsert, w),
    // --- hashes ---
    cmd!("HSET", -4, hash::hset, w),
    cmd!("HMSET", -4, hash::hset, w),
    cmd!("HSETNX", 4, hash::hsetnx, w),
    cmd!("HGET", 3, hash::hget),
    cmd!("HMGET", -3, hash::hmget),
    cmd!("HGETALL", 2, hash::hgetall),
    cmd!("HDEL", -3, hash::hdel, w),
    cmd!("HEXISTS", 3, hash::hexists),
    cmd!("HKEYS", 2, hash::hkeys),
    cmd!("HVALS", 2, hash::hvals),
    cmd!("HLEN", 2, hash::hlen),
    cmd!("HINCRBY", 4, hash::hincrby, w),
    cmd!("HINCRBYFLOAT", 4, hash::hincrbyfloat, w),
    cmd!("HSCAN", -3, hash::hscan),
    // --- sets ---
    cmd!("SADD", -3, set::sadd, w),
    cmd!("SREM", -3, set::srem, w),
    cmd!("SPOP", -2, set::spop, w),
    cmd!("SRANDMEMBER", -2, set::srandmember),
    cmd!("SCARD", 2, set::scard),
    cmd!("SISMEMBER", 3, set::sismember),
    cmd!("SMISMEMBER", -3, set::smismember),
    cmd!("SMEMBERS", 2, set::smembers),
    cmd!("SMOVE", 4, set::smove, w),
    cmd!("SUNION", -2, set::setop),
    cmd!("SINTER", -2, set::setop),
    cmd!("SDIFF", -2, set::setop),
    cmd!("SUNIONSTORE", -3, set::setop_store, w),
    cmd!("SINTERSTORE", -3, set::setop_store, w),
    cmd!("SDIFFSTORE", -3, set::setop_store, w),
    cmd!("SINTERCARD", -3, set::sintercard),
    cmd!("SSCAN", -3, set::sscan),
    // --- sorted sets ---
    cmd!("ZADD", -4, zset::zadd, w),
    cmd!("ZCARD", 2, zset::zcard),
    cmd!("ZSCORE", 3, zset::zscore),
    cmd!("ZCOUNT", 4, zset::zcount),
    cmd!("ZINCRBY", 4, zset::zincrby, w),
    cmd!("ZPOPMIN", -2, zset::zpop, w),
    cmd!("ZPOPMAX", -2, zset::zpop, w),
    cmd!("ZRANGE", -4, zset::zrange),
    cmd!("ZRANGEBYSCORE", -4, zset::zrangebyscore),
    cmd!("ZREVRANGEBYSCORE", -4, zset::zrangebyscore),
    cmd!("ZRANK", 3, zset::zrank),
    cmd!("ZREVRANK", 3, zset::zrank),
    cmd!("ZREM", -3, zset::zrem, w),
    cmd!("ZSCAN", -3, zset::zscan),
];

fn table() -> &'static HashMap<&'static str, &'static Cmd> {
    static TABLE: OnceLock<HashMap<&'static str, &'static Cmd>> = OnceLock::new();
    TABLE.get_or_init(|| COMMANDS.iter().map(|c| (c.name, c)).collect())
}

pub fn lookup(name: &str) -> Option<&'static Cmd> {
    table().get(name).copied()
}

/// Run one command. Returns the reply plus the command spec (when known), so
/// the caller can act on command metadata.
pub fn dispatch(ctx: &mut Ctx, args: &Args) -> (Reply, Option<&'static Cmd>) {
    if args.is_empty() {
        return (Reply::err("ERR empty command"), None);
    }
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let Some(cmd) = lookup(&name) else {
        return (
            Reply::err(format!(
                "ERR unknown command '{}'",
                String::from_utf8_lossy(&args[0])
            )),
            None,
        );
    };
    let argc = args.len() as i32;
    let arity_ok = if cmd.arity >= 0 {
        argc == cmd.arity
    } else {
        argc >= -cmd.arity
    };
    if !arity_ok {
        return (Reply::wrong_args(cmd.name), Some(cmd));
    }
    ((cmd.handler)(ctx, args), Some(cmd))
}

// ---------------------------------------------------------------------------
// Shared shard-access helpers
// ---------------------------------------------------------------------------

/// Run `f` with read access to the shard holding `key`.
pub fn read_key<T>(store: &Store, key: &[u8], f: impl FnOnce(&Shard, u64) -> T) -> T {
    let now = now_ms();
    let shard = store.shard_for(key).read();
    f(&shard, now)
}

/// Run `f` with write access to the shard holding `key`.
pub fn write_key<T>(store: &Store, key: &[u8], f: impl FnOnce(&mut Shard, u64) -> T) -> T {
    let now = now_ms();
    let mut shard = store.shard_for(key).write();
    f(&mut shard, now)
}
