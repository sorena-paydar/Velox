//! Sorted-set commands.

use super::scan::{glob_match, parse_scan_opts, scan_collection};
use super::{read_key, write_key, Ctx};
use crate::resp::{fmt_f64, parse_f64, parse_i64, Args, Reply};
use crate::store::value::{Value, ZSet};
use crate::store::Entry;

fn with_zset<T>(ctx: &Ctx, key: &[u8], missing: T, f: impl FnOnce(&ZSet) -> T) -> Result<T, Reply> {
    read_key(ctx.store, key, |shard, now| match shard.get(key, now) {
        None => Ok(missing),
        Some(e) => match &e.val {
            Value::ZSet(z) => Ok(f(z)),
            _ => Err(Reply::wrong_type()),
        },
    })
}

/// A score bound: `(5.0` is exclusive, `5.0` inclusive, `±inf` open.
#[derive(Clone, Copy)]
struct Bound {
    value: f64,
    exclusive: bool,
}

fn parse_bound(bytes: &[u8]) -> Option<Bound> {
    let (exclusive, rest) = match bytes.split_first() {
        Some((b'(', rest)) => (true, rest),
        _ => (false, bytes),
    };
    parse_f64(rest).map(|value| Bound { value, exclusive })
}

impl Bound {
    fn admits_min(&self, score: f64) -> bool {
        if self.exclusive {
            score > self.value
        } else {
            score >= self.value
        }
    }
    fn admits_max(&self, score: f64) -> bool {
        if self.exclusive {
            score < self.value
        } else {
            score <= self.value
        }
    }
}

pub fn zadd(ctx: &mut Ctx, args: &Args) -> Reply {
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, false);
    let mut i = 2;
    while i < args.len() {
        match String::from_utf8_lossy(&args[i])
            .to_ascii_uppercase()
            .as_str()
        {
            "NX" => nx = true,
            "XX" => xx = true,
            "GT" => gt = true,
            "LT" => lt = true,
            "CH" => ch = true,
            "INCR" => incr = true,
            _ => break,
        }
        i += 1;
    }
    if nx && xx {
        return Reply::err("ERR XX and NX options at the same time are not compatible");
    }
    if (gt && lt) || (nx && (gt || lt)) {
        return Reply::err("ERR GT, LT, and/or NX options at the same time are not compatible");
    }
    let pairs = &args[i..];
    if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
        return Reply::syntax();
    }
    if incr && pairs.len() != 2 {
        return Reply::err("ERR INCR option supports a single increment-element pair");
    }
    let mut parsed = Vec::with_capacity(pairs.len() / 2);
    for pair in pairs.chunks(2) {
        let Some(score) = parse_f64(&pair[0]) else {
            return Reply::not_float();
        };
        parsed.push((score, pair[1].clone()));
    }

    write_key(ctx.store, &args[1], |shard, now| {
        let exists = shard.get(&args[1], now).is_some();
        if !exists && xx {
            return if incr { Reply::Nil } else { Reply::Int(0) };
        }
        let z = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::ZSet(z) => z,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(args[1].clone(), Entry::new(Value::ZSet(ZSet::default())));
                match &mut shard.map.get_mut(&args[1]).unwrap().val {
                    Value::ZSet(z) => z,
                    _ => unreachable!(),
                }
            }
        };
        let (mut added, mut changed) = (0i64, 0i64);
        let mut incr_result: Option<f64> = None;
        for (score, member) in parsed {
            let old = z.score(&member);
            let new_score = if incr {
                match old {
                    Some(o) => {
                        let s = o + score;
                        if s.is_nan() {
                            return Reply::err("ERR resulting score is not a number (NaN)");
                        }
                        s
                    }
                    None => score,
                }
            } else {
                score
            };
            let skip = match old {
                Some(o) => nx || (gt && new_score <= o) || (lt && new_score >= o),
                None => xx,
            };
            if skip {
                if incr {
                    return Reply::Nil;
                }
                continue;
            }
            match old {
                Some(o) => {
                    if o != new_score {
                        z.insert(member, new_score);
                        changed += 1;
                    }
                }
                None => {
                    z.insert(member, new_score);
                    added += 1;
                    changed += 1;
                }
            }
            incr_result = Some(new_score);
        }
        if z.is_empty() {
            shard.map.remove(&args[1]);
        }
        if incr {
            match incr_result {
                Some(s) => Reply::bulk_from_f64(s),
                None => Reply::Nil,
            }
        } else {
            Reply::Int(if ch { changed } else { added })
        }
    })
}

pub fn zcard(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_zset(ctx, &args[1], Reply::Int(0), |z| Reply::Int(z.len() as i64)) {
        Ok(r) | Err(r) => r,
    }
}

pub fn zscore(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_zset(ctx, &args[1], Reply::Nil, |z| {
        z.score(&args[2])
            .map(Reply::bulk_from_f64)
            .unwrap_or(Reply::Nil)
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn zcount(ctx: &mut Ctx, args: &Args) -> Reply {
    let (Some(min), Some(max)) = (parse_bound(&args[2]), parse_bound(&args[3])) else {
        return Reply::err("ERR min or max is not a float");
    };
    match with_zset(ctx, &args[1], Reply::Int(0), |z| {
        Reply::Int(
            z.iter()
                .filter(|(s, _)| min.admits_min(*s) && max.admits_max(*s))
                .count() as i64,
        )
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn zincrby(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(step) = parse_f64(&args[2]) else {
        return Reply::not_float();
    };
    write_key(ctx.store, &args[1], |shard, now| {
        let z = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::ZSet(z) => z,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(args[1].clone(), Entry::new(Value::ZSet(ZSet::default())));
                match &mut shard.map.get_mut(&args[1]).unwrap().val {
                    Value::ZSet(z) => z,
                    _ => unreachable!(),
                }
            }
        };
        let next = z.score(&args[3]).unwrap_or(0.0) + step;
        if next.is_nan() {
            return Reply::err("ERR resulting score is not a number (NaN)");
        }
        z.insert(args[3].clone(), next);
        Reply::bulk_from_f64(next)
    })
}

/// ZPOPMIN / ZPOPMAX
pub fn zpop(ctx: &mut Ctx, args: &Args) -> Reply {
    let min = args[0].eq_ignore_ascii_case(b"ZPOPMIN");
    let count = match args.get(2) {
        None => 1usize,
        Some(a) => match parse_i64(a) {
            Some(n) if n >= 0 => n as usize,
            _ => return Reply::err("ERR value is out of range, must be positive"),
        },
    };
    write_key(ctx.store, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::Array(vec![]);
        };
        let Value::ZSet(z) = &mut e.val else {
            return Reply::wrong_type();
        };
        let mut out = Vec::new();
        for _ in 0..count {
            let popped = if min { z.pop_min() } else { z.pop_max() };
            match popped {
                Some((score, member)) => {
                    out.push(Reply::Bulk(member));
                    out.push(Reply::bulk_from_f64(score));
                }
                None => break,
            }
        }
        if z.is_empty() {
            shard.map.remove(&args[1]);
        }
        Reply::Array(out)
    })
}

/// ZRANGE key start stop [REV] [WITHSCORES] — index form.
pub fn zrange(ctx: &mut Ctx, args: &Args) -> Reply {
    let (Some(start), Some(stop)) = (parse_i64(&args[2]), parse_i64(&args[3])) else {
        return Reply::not_int();
    };
    let (mut withscores, mut rev) = (false, false);
    for opt in &args[4..] {
        match String::from_utf8_lossy(opt).to_ascii_uppercase().as_str() {
            "WITHSCORES" => withscores = true,
            "REV" => rev = true,
            _ => return Reply::syntax(),
        }
    }
    match with_zset(ctx, &args[1], Reply::Array(vec![]), |z| {
        let items: Vec<(f64, &Vec<u8>)> = if rev {
            z.iter().rev().collect()
        } else {
            z.iter().collect()
        };
        match super::string::clamp_range(start, stop, items.len()) {
            None => Reply::Array(vec![]),
            Some((a, b)) => {
                let mut out = Vec::new();
                for (score, member) in &items[a..=b] {
                    out.push(Reply::Bulk((*member).clone()));
                    if withscores {
                        out.push(Reply::bulk_from_f64(*score));
                    }
                }
                Reply::Array(out)
            }
        }
    }) {
        Ok(r) | Err(r) => r,
    }
}

/// ZRANGEBYSCORE / ZREVRANGEBYSCORE
pub fn zrangebyscore(ctx: &mut Ctx, args: &Args) -> Reply {
    let rev = args[0].eq_ignore_ascii_case(b"ZREVRANGEBYSCORE");
    // For the REV form the bounds arrive as (max, min).
    let (lo_raw, hi_raw) = if rev {
        (&args[3], &args[2])
    } else {
        (&args[2], &args[3])
    };
    let (Some(min), Some(max)) = (parse_bound(lo_raw), parse_bound(hi_raw)) else {
        return Reply::err("ERR min or max is not a float");
    };
    let mut withscores = false;
    let (mut offset, mut count) = (0usize, usize::MAX);
    let mut i = 4;
    while i < args.len() {
        match String::from_utf8_lossy(&args[i])
            .to_ascii_uppercase()
            .as_str()
        {
            "WITHSCORES" => {
                withscores = true;
                i += 1;
            }
            "LIMIT" if i + 2 < args.len() => {
                let (Some(o), Some(c)) = (parse_i64(&args[i + 1]), parse_i64(&args[i + 2])) else {
                    return Reply::not_int();
                };
                offset = o.max(0) as usize;
                count = if c < 0 { usize::MAX } else { c as usize };
                i += 3;
            }
            _ => return Reply::syntax(),
        }
    }
    match with_zset(ctx, &args[1], Reply::Array(vec![]), |z| {
        let mut out = Vec::new();
        let mut push = |score: f64, member: &Vec<u8>| {
            out.push(Reply::Bulk(member.clone()));
            if withscores {
                out.push(Reply::bulk_from_f64(score));
            }
        };
        let matched = z
            .iter()
            .filter(|(s, _)| min.admits_min(*s) && max.admits_max(*s));
        if rev {
            let matched: Vec<_> = matched.collect();
            for (s, m) in matched.into_iter().rev().skip(offset).take(count) {
                push(s, m);
            }
        } else {
            for (s, m) in matched.skip(offset).take(count) {
                push(s, m);
            }
        }
        Reply::Array(out)
    }) {
        Ok(r) | Err(r) => r,
    }
}

/// ZRANK / ZREVRANK
pub fn zrank(ctx: &mut Ctx, args: &Args) -> Reply {
    let rev = args[0].eq_ignore_ascii_case(b"ZREVRANK");
    match with_zset(ctx, &args[1], Reply::Nil, |z| match z.rank(&args[2]) {
        Some(r) => Reply::Int(if rev {
            (z.len() - 1 - r) as i64
        } else {
            r as i64
        }),
        None => Reply::Nil,
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn zrem(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx.store, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::Int(0);
        };
        let Value::ZSet(z) = &mut e.val else {
            return Reply::wrong_type();
        };
        let mut removed = 0;
        for m in &args[2..] {
            if z.remove(m) {
                removed += 1;
            }
        }
        if z.is_empty() {
            shard.map.remove(&args[1]);
        }
        Reply::Int(removed)
    })
}

pub fn zscan(ctx: &mut Ctx, args: &Args) -> Reply {
    let opts = match parse_scan_opts(args, 2) {
        Ok(o) => o,
        Err(r) => return r,
    };
    read_key(ctx.store, &args[1], |shard, now| {
        match shard.get(&args[1], now) {
            None => Reply::Array(vec![Reply::Bulk(b"0".to_vec()), Reply::Array(vec![])]),
            Some(e) => match &e.val {
                Value::ZSet(z) => scan_collection(
                    z.iter(),
                    &opts,
                    |(_, m)| opts.pattern.as_deref().is_none_or(|p| glob_match(p, m)),
                    |(s, m), out| {
                        out.push(Reply::Bulk((*m).clone()));
                        out.push(Reply::Bulk(fmt_f64(*s).into_bytes()));
                    },
                ),
                _ => Reply::wrong_type(),
            },
        }
    })
}
