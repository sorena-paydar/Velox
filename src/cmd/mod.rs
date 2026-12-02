//! Command dispatch.
//!
//! Every command is a plain synchronous function over the sharded store; the
//! dispatcher looks the name up in a static table, checks arity, and runs it.
//! Handlers never await and never hold a shard lock across I/O, so commands
//! from different connections execute in parallel on the runtime's worker
//! threads.
//!
//! Handlers reach the keyspace only through the access helpers below. Outside
//! a transaction they lock the one shard a key lives in; inside EXEC the
//! transaction holds every shard's write lock (a `World`), and the same
//! helpers use those pre-acquired guards instead — which is what makes a
//! transaction atomic without any per-command cost on the normal path.

pub mod hash;
pub mod keyspace;
pub mod list;
pub mod scan;
pub mod server;
pub mod set;
pub mod string;
pub mod zset;

use crate::resp::{Args, Reply};
use crate::store::{now_ms, Shard, Store, N_SHARDS};
use parking_lot::RwLockWriteGuard;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};

/// Exclusive ownership of the whole keyspace: every shard's write lock,
/// acquired in index order. Held for the duration of an EXEC.
pub struct World<'w> {
    guards: Vec<RwLockWriteGuard<'w, Shard>>,
}

impl<'w> World<'w> {
    pub fn lock(store: &'w Store) -> World<'w> {
        World {
            guards: (0..N_SHARDS).map(|i| store.shard_at(i).write()).collect(),
        }
    }

    pub fn shard(&self, idx: usize) -> &Shard {
        &self.guards[idx]
    }

    pub fn shard_mut(&mut self, idx: usize) -> &mut Shard {
        &mut self.guards[idx]
    }

    /// Two distinct shards, mutably.
    pub fn two_mut(&mut self, a: usize, b: usize) -> (&mut Shard, &mut Shard) {
        assert_ne!(a, b);
        let (lo, hi) = (a.min(b), a.max(b));
        let (left, right) = self.guards.split_at_mut(hi);
        let (lo_g, hi_g) = (&mut *left[lo], &mut *right[0]);
        if a < b {
            (lo_g, hi_g)
        } else {
            (hi_g, lo_g)
        }
    }
}

/// Per-command execution context.
pub struct Ctx<'a, 'w> {
    pub store: &'a Arc<Store>,
    /// Directory holding persistence files (for SAVE/BGSAVE).
    pub dir: &'a Path,
    /// A write handler may set this to replace what gets propagated to the
    /// AOF (e.g. SPOP propagates the deterministic SREM of what it popped).
    pub prop_override: Option<Vec<Args>>,
    /// Present while executing inside MULTI/EXEC: the whole keyspace, locked.
    pub world: Option<&'a mut World<'w>>,
    /// Config facts some commands report (INFO, CONFIG GET).
    pub maxmemory: usize,
    pub policy: crate::config::EvictionPolicy,
    pub aof_on: bool,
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
    cmd!("INFO", -1, server::info),
    cmd!("CONFIG", -2, server::config),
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

/// Resolve a command and validate its arity — shared by the dispatcher and by
/// MULTI's queue-time validation.
pub fn check(args: &Args) -> Result<&'static Cmd, Reply> {
    if args.is_empty() {
        return Err(Reply::err("ERR empty command"));
    }
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let Some(cmd) = lookup(&name) else {
        return Err(Reply::err(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(&args[0])
        )));
    };
    let argc = args.len() as i32;
    let arity_ok = if cmd.arity >= 0 {
        argc == cmd.arity
    } else {
        argc >= -cmd.arity
    };
    if !arity_ok {
        return Err(Reply::wrong_args(cmd.name));
    }
    Ok(cmd)
}

/// Run one command. Returns the reply plus the command spec (when known), so
/// the caller can decide on AOF propagation.
pub fn dispatch(ctx: &mut Ctx, args: &Args) -> (Reply, Option<&'static Cmd>) {
    match check(args) {
        Ok(cmd) => ((cmd.handler)(ctx, args), Some(cmd)),
        Err(reply) => (reply, None),
    }
}

// ---------------------------------------------------------------------------
// Shared shard-access helpers — the only way handlers touch the keyspace
// ---------------------------------------------------------------------------

/// Run `f` with read access to the shard holding `key`.
pub fn read_key<T>(ctx: &Ctx, key: &[u8], f: impl FnOnce(&Shard, u64) -> T) -> T {
    let now = now_ms();
    let idx = ctx.store.shard_index(key);
    match &ctx.world {
        Some(world) => f(world.shard(idx), now),
        None => f(&ctx.store.shard_at(idx).read(), now),
    }
}

/// Run `f` with write access to the shard holding `key`.
pub fn write_key<T>(ctx: &mut Ctx, key: &[u8], f: impl FnOnce(&mut Shard, u64) -> T) -> T {
    let now = now_ms();
    let idx = ctx.store.shard_index(key);
    match &mut ctx.world {
        Some(world) => f(world.shard_mut(idx), now),
        None => f(&mut ctx.store.shard_at(idx).write(), now),
    }
}

/// Run `f` with read access to shard `idx` (keyspace-wide commands).
pub fn read_shard<T>(ctx: &Ctx, idx: usize, f: impl FnOnce(&Shard, u64) -> T) -> T {
    let now = now_ms();
    match &ctx.world {
        Some(world) => f(world.shard(idx), now),
        None => f(&ctx.store.shard_at(idx).read(), now),
    }
}

/// Run `f` with write access to shard `idx` (keyspace-wide commands).
pub fn write_shard<T>(ctx: &mut Ctx, idx: usize, f: impl FnOnce(&mut Shard, u64) -> T) -> T {
    let now = now_ms();
    match &mut ctx.world {
        Some(world) => f(world.shard_mut(idx), now),
        None => f(&mut ctx.store.shard_at(idx).write(), now),
    }
}

/// Rewrite a successful write command into the form that should land in the
/// AOF: relative TTLs become absolute `PEXPIREAT`s so a replay hours later
/// restores the same deadlines.
pub fn rewrite_for_aof(name: &str, args: &Args) -> Vec<Args> {
    let now = now_ms() as i64;
    let to_ms = |v: &[u8], mult: i64, base: i64| -> Option<Vec<u8>> {
        let n = crate::resp::parse_i64(v)?;
        Some((base + n.saturating_mul(mult)).to_string().into_bytes())
    };
    match name {
        "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" if args.len() == 3 => {
            let (mult, base) = match name {
                "EXPIRE" => (1000, now),
                "PEXPIRE" => (1, now),
                "EXPIREAT" => (1000, 0),
                _ => (1, 0),
            };
            match to_ms(&args[2], mult, base) {
                Some(at) => vec![vec![b"PEXPIREAT".to_vec(), args[1].clone(), at]],
                None => vec![args.clone()],
            }
        }
        "SETEX" | "PSETEX" if args.len() == 4 => {
            let mult = if name == "SETEX" { 1000 } else { 1 };
            match to_ms(&args[2], mult, now) {
                Some(at) => vec![vec![
                    b"SET".to_vec(),
                    args[1].clone(),
                    args[3].clone(),
                    b"PXAT".to_vec(),
                    at,
                ]],
                None => vec![args.clone()],
            }
        }
        "SET" => {
            // Rewrite EX/PX/EXAT into absolute PXAT; drop NX/XX/GET (they
            // already took effect) so the replay is unconditional.
            let mut out = vec![args[0].clone(), args[1].clone(), args[2].clone()];
            let mut i = 3;
            while i < args.len() {
                let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
                match opt.as_str() {
                    "EX" | "PX" | "EXAT" | "PXAT" if i + 1 < args.len() => {
                        let (mult, base) = match opt.as_str() {
                            "EX" => (1000, now),
                            "PX" => (1, now),
                            "EXAT" => (1000, 0),
                            _ => (1, 0),
                        };
                        if let Some(at) = to_ms(&args[i + 1], mult, base) {
                            out.push(b"PXAT".to_vec());
                            out.push(at);
                        }
                        i += 2;
                    }
                    "KEEPTTL" => {
                        out.push(b"KEEPTTL".to_vec());
                        i += 1;
                    }
                    _ => i += 1, // NX / XX / GET: drop
                }
            }
            vec![out]
        }
        _ => vec![args.clone()],
    }
}
