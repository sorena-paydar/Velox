//! Hash commands.

use super::scan::{glob_match, parse_scan_opts, scan_collection};
use super::{read_key, write_key, Ctx};
use crate::resp::{fmt_f64, parse_f64, parse_i64, Args, Reply};
use crate::store::value::Value;
use crate::store::Entry;
use std::collections::HashMap;

/// HSET / HMSET
pub fn hset(ctx: &mut Ctx, args: &Args) -> Reply {
    let is_hmset = args[0].eq_ignore_ascii_case(b"HMSET");
    if !args.len().is_multiple_of(2) {
        return Reply::wrong_args(if is_hmset { "HMSET" } else { "HSET" });
    }
    write_key(ctx.store, &args[1], |shard, now| {
        let map = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Hash(m) => m,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(args[1].clone(), Entry::new(Value::Hash(HashMap::new())));
                match &mut shard.map.get_mut(&args[1]).unwrap().val {
                    Value::Hash(m) => m,
                    _ => unreachable!(),
                }
            }
        };
        let mut added = 0;
        for pair in args[2..].chunks(2) {
            if map.insert(pair[0].clone(), pair[1].clone()).is_none() {
                added += 1;
            }
        }
        if is_hmset {
            Reply::OK
        } else {
            Reply::Int(added)
        }
    })
}

pub fn hsetnx(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx.store, &args[1], |shard, now| {
        let map = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Hash(m) => m,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(args[1].clone(), Entry::new(Value::Hash(HashMap::new())));
                match &mut shard.map.get_mut(&args[1]).unwrap().val {
                    Value::Hash(m) => m,
                    _ => unreachable!(),
                }
            }
        };
        if map.contains_key(&args[2]) {
            Reply::Int(0)
        } else {
            map.insert(args[2].clone(), args[3].clone());
            Reply::Int(1)
        }
    })
}

fn with_hash<T>(
    ctx: &Ctx,
    key: &[u8],
    missing: T,
    f: impl FnOnce(&HashMap<Vec<u8>, Vec<u8>>) -> T,
) -> Result<T, Reply> {
    read_key(ctx.store, key, |shard, now| match shard.get(key, now) {
        None => Ok(missing),
        Some(e) => match &e.val {
            Value::Hash(m) => Ok(f(m)),
            _ => Err(Reply::wrong_type()),
        },
    })
}

pub fn hget(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_hash(ctx, &args[1], Reply::Nil, |m| {
        m.get(&args[2])
            .map(|v| Reply::Bulk(v.clone()))
            .unwrap_or(Reply::Nil)
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hmget(ctx: &mut Ctx, args: &Args) -> Reply {
    let nils = Reply::Array(args[2..].iter().map(|_| Reply::Nil).collect());
    match with_hash(ctx, &args[1], nils, |m| {
        Reply::Array(
            args[2..]
                .iter()
                .map(|f| {
                    m.get(f)
                        .map(|v| Reply::Bulk(v.clone()))
                        .unwrap_or(Reply::Nil)
                })
                .collect(),
        )
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hgetall(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_hash(ctx, &args[1], Reply::Array(vec![]), |m| {
        let mut out = Vec::with_capacity(m.len() * 2);
        for (f, v) in m {
            out.push(Reply::Bulk(f.clone()));
            out.push(Reply::Bulk(v.clone()));
        }
        Reply::Array(out)
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hdel(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx.store, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::Int(0);
        };
        let Value::Hash(map) = &mut e.val else {
            return Reply::wrong_type();
        };
        let mut removed = 0;
        for f in &args[2..] {
            if map.remove(f).is_some() {
                removed += 1;
            }
        }
        if map.is_empty() {
            shard.map.remove(&args[1]);
        }
        Reply::Int(removed)
    })
}

pub fn hexists(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_hash(ctx, &args[1], Reply::Int(0), |m| {
        Reply::Int(m.contains_key(&args[2]) as i64)
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hkeys(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_hash(ctx, &args[1], Reply::Array(vec![]), |m| {
        Reply::Array(m.keys().map(|f| Reply::Bulk(f.clone())).collect())
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hvals(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_hash(ctx, &args[1], Reply::Array(vec![]), |m| {
        Reply::Array(m.values().map(|v| Reply::Bulk(v.clone())).collect())
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hlen(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_hash(ctx, &args[1], Reply::Int(0), |m| Reply::Int(m.len() as i64)) {
        Ok(r) | Err(r) => r,
    }
}

pub fn hincrby(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(step) = parse_i64(&args[3]) else {
        return Reply::not_int();
    };
    write_key(ctx.store, &args[1], |shard, now| {
        let map = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Hash(m) => m,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(args[1].clone(), Entry::new(Value::Hash(HashMap::new())));
                match &mut shard.map.get_mut(&args[1]).unwrap().val {
                    Value::Hash(m) => m,
                    _ => unreachable!(),
                }
            }
        };
        let cur = match map.get(&args[2]) {
            Some(v) => match parse_i64(v) {
                Some(n) => n,
                None => return Reply::err("ERR hash value is not an integer"),
            },
            None => 0,
        };
        let Some(next) = cur.checked_add(step) else {
            return Reply::err("ERR increment or decrement would overflow");
        };
        map.insert(args[2].clone(), next.to_string().into_bytes());
        Reply::Int(next)
    })
}

pub fn hincrbyfloat(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(step) = parse_f64(&args[3]) else {
        return Reply::not_float();
    };
    write_key(ctx.store, &args[1], |shard, now| {
        let map = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Hash(m) => m,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(args[1].clone(), Entry::new(Value::Hash(HashMap::new())));
                match &mut shard.map.get_mut(&args[1]).unwrap().val {
                    Value::Hash(m) => m,
                    _ => unreachable!(),
                }
            }
        };
        let cur = match map.get(&args[2]) {
            Some(v) => match parse_f64(v) {
                Some(n) => n,
                None => return Reply::err("ERR hash value is not a float"),
            },
            None => 0.0,
        };
        let next = cur + step;
        if next.is_nan() || next.is_infinite() {
            return Reply::err("ERR increment would produce NaN or Infinity");
        }
        let encoded = fmt_f64(next).into_bytes();
        map.insert(args[2].clone(), encoded.clone());
        Reply::Bulk(encoded)
    })
}

pub fn hscan(ctx: &mut Ctx, args: &Args) -> Reply {
    let opts = match parse_scan_opts(args, 2) {
        Ok(o) => o,
        Err(r) => return r,
    };
    read_key(ctx.store, &args[1], |shard, now| {
        match shard.get(&args[1], now) {
            None => Reply::Array(vec![Reply::Bulk(b"0".to_vec()), Reply::Array(vec![])]),
            Some(e) => match &e.val {
                Value::Hash(m) => scan_collection(
                    m.iter(),
                    &opts,
                    |(f, _)| opts.pattern.as_deref().is_none_or(|p| glob_match(p, f)),
                    |(f, v), out| {
                        out.push(Reply::Bulk(f.to_vec()));
                        out.push(Reply::Bulk(v.to_vec()));
                    },
                ),
                _ => Reply::wrong_type(),
            },
        }
    })
}
