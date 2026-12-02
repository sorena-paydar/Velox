//! Generic keyspace commands: DEL, EXISTS, TYPE, KEYS, SCAN, and expiry.

use super::scan::{glob_match, parse_scan_opts};
use super::{read_key, write_key, Ctx};
use crate::resp::{parse_i64, Args, Reply};
use crate::store::{now_ms, N_SHARDS};

pub fn del(ctx: &mut Ctx, args: &Args) -> Reply {
    let mut n = 0;
    for key in &args[1..] {
        if write_key(ctx.store, key, |shard, now| shard.remove(key, now)) {
            n += 1;
        }
    }
    Reply::Int(n)
}

pub fn exists(ctx: &mut Ctx, args: &Args) -> Reply {
    let mut n = 0;
    for key in &args[1..] {
        if read_key(ctx.store, key, |shard, now| shard.get(key, now).is_some()) {
            n += 1;
        }
    }
    Reply::Int(n)
}

pub fn type_cmd(ctx: &mut Ctx, args: &Args) -> Reply {
    read_key(ctx.store, &args[1], |shard, now| {
        match shard.get(&args[1], now) {
            Some(e) => Reply::Simple(e.val.type_name()),
            None => Reply::Simple("none"),
        }
    })
}

pub fn keys(ctx: &mut Ctx, args: &Args) -> Reply {
    let pattern = &args[1];
    let now = now_ms();
    let mut out = Vec::new();
    for i in 0..ctx.store.shard_count() {
        let shard = ctx.store.shard_at(i).read();
        for (key, e) in shard.map.iter() {
            if !e.is_expired(now) && glob_match(pattern, key) {
                out.push(Reply::Bulk(key.clone()));
            }
        }
    }
    Reply::Array(out)
}

/// SCAN cursor layout: low 8 bits = shard index, the rest = offset within it.
pub fn scan(ctx: &mut Ctx, args: &Args) -> Reply {
    let opts = match parse_scan_opts(args, 1) {
        Ok(o) => o,
        Err(r) => return r,
    };
    let mut shard_idx = (opts.cursor & 0xFF) as usize;
    let mut offset = (opts.cursor >> 8) as usize;
    let now = now_ms();
    let mut out = Vec::new();
    let mut budget = opts.count;

    while shard_idx < N_SHARDS && budget > 0 {
        let shard = ctx.store.shard_at(shard_idx).read();
        let mut seen = 0usize;
        let mut exhausted = true;
        for (key, e) in shard.map.iter() {
            if seen < offset {
                seen += 1;
                continue;
            }
            if budget == 0 {
                exhausted = false;
                break;
            }
            seen += 1;
            budget -= 1;
            if e.is_expired(now) {
                continue;
            }
            if opts.pattern.as_deref().is_none_or(|p| glob_match(p, key)) {
                out.push(Reply::Bulk(key.clone()));
            }
        }
        if exhausted {
            shard_idx += 1;
            offset = 0;
        } else {
            offset = seen;
            break;
        }
    }

    let next = if shard_idx >= N_SHARDS {
        0
    } else {
        ((offset as u64) << 8) | shard_idx as u64
    };
    Reply::Array(vec![
        Reply::Bulk(next.to_string().into_bytes()),
        Reply::Array(out),
    ])
}

/// EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT
pub fn expire(ctx: &mut Ctx, args: &Args) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let Some(n) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    let now = now_ms() as i64;
    let at_ms = match name.as_str() {
        "EXPIRE" => now.saturating_add(n.saturating_mul(1000)),
        "PEXPIRE" => now.saturating_add(n),
        "EXPIREAT" => n.saturating_mul(1000),
        _ => n,
    };
    write_key(ctx.store, &args[1], |shard, now| {
        match shard.get_mut(&args[1], now) {
            None => Reply::Int(0),
            Some(e) => {
                if at_ms <= now as i64 {
                    shard.map.remove(&args[1]);
                } else {
                    e.expire_at = Some(at_ms as u64);
                }
                Reply::Int(1)
            }
        }
    })
}

/// TTL / PTTL
pub fn ttl(ctx: &mut Ctx, args: &Args) -> Reply {
    let in_seconds = args[0].eq_ignore_ascii_case(b"TTL");
    read_key(ctx.store, &args[1], |shard, now| {
        match shard.get(&args[1], now) {
            None => Reply::Int(-2),
            Some(e) => match e.expire_at {
                None => Reply::Int(-1),
                Some(at) => {
                    let ms = at.saturating_sub(now) as i64;
                    Reply::Int(if in_seconds { (ms + 999) / 1000 } else { ms })
                }
            },
        }
    })
}

/// EXPIRETIME / PEXPIRETIME
pub fn expiretime(ctx: &mut Ctx, args: &Args) -> Reply {
    let in_seconds = args[0].eq_ignore_ascii_case(b"EXPIRETIME");
    read_key(ctx.store, &args[1], |shard, now| {
        match shard.get(&args[1], now) {
            None => Reply::Int(-2),
            Some(e) => match e.expire_at {
                None => Reply::Int(-1),
                Some(at) => Reply::Int(if in_seconds {
                    (at / 1000) as i64
                } else {
                    at as i64
                }),
            },
        }
    })
}

pub fn persist(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx.store, &args[1], |shard, now| {
        match shard.get_mut(&args[1], now) {
            Some(e) if e.expire_at.is_some() => {
                e.expire_at = None;
                Reply::Int(1)
            }
            _ => Reply::Int(0),
        }
    })
}
