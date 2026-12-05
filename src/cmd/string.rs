//! String commands.

use super::{read_key, write_key, Ctx};
use crate::resp::{fmt_f64, parse_f64, parse_i64, Args, Reply};
use crate::store::value::{blob, Value};
use crate::store::{now_ms, Entry};

fn as_str(e: &Entry) -> Result<&[u8], Reply> {
    match &e.val {
        Value::Str(s) => Ok(s),
        _ => Err(Reply::wrong_type()),
    }
}

pub fn get(ctx: &mut Ctx, args: &Args) -> Reply {
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Nil,
        Some(e) => match as_str(e) {
            Ok(s) => Reply::Bulk(s.to_vec()),
            Err(r) => r,
        },
    })
}

pub fn set(ctx: &mut Ctx, args: &Args) -> Reply {
    let key = &args[1];
    let mut expire_at: Option<u64> = None;
    let (mut nx, mut xx, mut keepttl, mut get_old) = (false, false, false, false);
    let now = now_ms();
    let mut i = 3;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        match opt.as_str() {
            "NX" => nx = true,
            "XX" => xx = true,
            "GET" => get_old = true,
            "KEEPTTL" => keepttl = true,
            "EX" | "PX" | "EXAT" | "PXAT" => {
                i += 1;
                let Some(n) = args.get(i).and_then(|a| parse_i64(a)) else {
                    return Reply::syntax();
                };
                if (opt == "EX" || opt == "PX") && n <= 0 {
                    return Reply::err("ERR invalid expire time in 'set' command");
                }
                expire_at = Some(match opt.as_str() {
                    "EX" => now + (n as u64) * 1000,
                    "PX" => now + n as u64,
                    "EXAT" => (n.max(0) as u64) * 1000,
                    _ => n.max(0) as u64,
                });
            }
            _ => return Reply::syntax(),
        }
        i += 1;
    }
    if nx && xx {
        return Reply::syntax();
    }

    write_key(ctx, key, |shard, now| {
        let existing = shard.get_mut(key, now);
        let old_reply = if get_old {
            match &existing {
                Some(e) => match as_str(e) {
                    Ok(s) => Some(Reply::Bulk(s.to_vec())),
                    Err(r) => return r,
                },
                None => Some(Reply::Nil),
            }
        } else {
            None
        };
        if (nx && existing.is_some()) || (xx && existing.is_none()) {
            return old_reply.unwrap_or(Reply::Nil);
        }
        let kept = if keepttl {
            existing.and_then(|e| e.expire_at())
        } else {
            None
        };
        shard.map.insert(
            blob(key),
            Entry::with_expire(Value::Str(blob(&args[2])), expire_at.or(kept)),
        );
        old_reply.unwrap_or(Reply::OK)
    })
}

pub fn setnx(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx, &args[1], |shard, now| {
        if shard.get(&args[1], now).is_some() {
            Reply::Int(0)
        } else {
            shard
                .map
                .insert(blob(&args[1]), Entry::new(Value::Str(blob(&args[2]))));
            Reply::Int(1)
        }
    })
}

/// SETEX / PSETEX
pub fn setex(ctx: &mut Ctx, args: &Args) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let Some(n) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    if n <= 0 {
        return Reply::err(format!(
            "ERR invalid expire time in '{}' command",
            name.to_lowercase()
        ));
    }
    let ms = if name == "SETEX" {
        (n as u64) * 1000
    } else {
        n as u64
    };
    write_key(ctx, &args[1], |shard, now| {
        shard.map.insert(
            blob(&args[1]),
            Entry::with_expire(Value::Str(blob(&args[3])), Some(now + ms)),
        );
        Reply::OK
    })
}

pub fn getset(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx, &args[1], |shard, now| {
        let old = match shard.get(&args[1], now) {
            Some(e) => match as_str(e) {
                Ok(s) => Reply::Bulk(s.to_vec()),
                Err(r) => return r,
            },
            None => Reply::Nil,
        };
        shard
            .map
            .insert(blob(&args[1]), Entry::new(Value::Str(blob(&args[2]))));
        old
    })
}

pub fn getdel(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        Some(e) => match as_str(e) {
            Ok(s) => {
                let out = Reply::Bulk(s.to_vec());
                shard.map.remove(args[1].as_slice());
                out
            }
            Err(r) => r,
        },
        None => Reply::Nil,
    })
}

pub fn append(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx, &args[1], |shard, now| {
        match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Str(s) => {
                    let mut grown: Vec<u8> = std::mem::take(s).into();
                    grown.extend_from_slice(&args[2]);
                    let len = grown.len() as i64;
                    *s = grown.into();
                    Reply::Int(len)
                }
                _ => Reply::wrong_type(),
            },
            None => {
                let len = args[2].len() as i64;
                shard
                    .map
                    .insert(blob(&args[1]), Entry::new(Value::Str(blob(&args[2]))));
                Reply::Int(len)
            }
        }
    })
}

pub fn strlen(ctx: &mut Ctx, args: &Args) -> Reply {
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Int(0),
        Some(e) => match as_str(e) {
            Ok(s) => Reply::Int(s.len() as i64),
            Err(r) => r,
        },
    })
}

/// Clamp a possibly-negative range index against a length, Redis-style.
pub fn clamp_range(start: i64, end: i64, len: usize) -> Option<(usize, usize)> {
    let len = len as i64;
    let mut start = if start < 0 {
        (len + start).max(0)
    } else {
        start
    };
    let mut end = if end < 0 { len + end } else { end };
    if end >= len {
        end = len - 1;
    }
    if start > end || len == 0 || start >= len {
        return None;
    }
    if start < 0 {
        start = 0;
    }
    Some((start as usize, end as usize))
}

/// GETRANGE / SUBSTR
pub fn getrange(ctx: &mut Ctx, args: &Args) -> Reply {
    let (Some(start), Some(end)) = (parse_i64(&args[2]), parse_i64(&args[3])) else {
        return Reply::not_int();
    };
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Bulk(vec![]),
        Some(e) => match as_str(e) {
            Ok(s) => {
                // Two negative offsets in the wrong order are empty before
                // any clamping ("-17 -19" is never a range)…
                if start < 0 && end < 0 && start > end {
                    return Reply::Bulk(vec![]);
                }
                // …but an underflowing negative end clamps to 0 (so
                // "-100 -100" on a short string yields its first byte) —
                // unlike LRANGE/ZRANGE, where start > end is simply empty.
                let end = if end < 0 {
                    (s.len() as i64 + end).max(0)
                } else {
                    end
                };
                match clamp_range(start, end, s.len()) {
                    Some((a, b)) => Reply::Bulk(s[a..=b].to_vec()),
                    None => Reply::Bulk(vec![]),
                }
            }
            Err(r) => r,
        },
    })
}

/// INCR / DECR / INCRBY / DECRBY
pub fn incr(ctx: &mut Ctx, args: &Args) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let step = match name.as_str() {
        "INCR" => 1,
        "DECR" => -1,
        _ => {
            let Some(n) = parse_i64(&args[2]) else {
                return Reply::not_int();
            };
            if name == "DECRBY" {
                match n.checked_neg() {
                    Some(n) => n,
                    None => return Reply::err("ERR decrement would overflow"),
                }
            } else {
                n
            }
        }
    };
    write_key(ctx, &args[1], |shard, now| {
        match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Str(s) => {
                    let Some(cur) = parse_i64(s) else {
                        return Reply::not_int();
                    };
                    let Some(next) = cur.checked_add(step) else {
                        return Reply::err("ERR increment or decrement would overflow");
                    };
                    *s = next.to_string().into_bytes().into();
                    Reply::Int(next)
                }
                _ => Reply::wrong_type(),
            },
            None => {
                shard.map.insert(
                    blob(&args[1]),
                    Entry::new(Value::Str(step.to_string().into_bytes().into())),
                );
                Reply::Int(step)
            }
        }
    })
}

pub fn incrbyfloat(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(step) = parse_f64(&args[2]) else {
        return Reply::not_float();
    };
    write_key(ctx, &args[1], |shard, now| {
        match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Str(s) => {
                    let Some(cur) = parse_f64(s) else {
                        return Reply::not_float();
                    };
                    let next = cur + step;
                    if next.is_nan() || next.is_infinite() {
                        return Reply::err("ERR increment would produce NaN or Infinity");
                    }
                    let encoded = fmt_f64(next).into_bytes();
                    *s = encoded.clone().into();
                    Reply::Bulk(encoded)
                }
                _ => Reply::wrong_type(),
            },
            None => {
                if step.is_infinite() {
                    return Reply::err("ERR increment would produce NaN or Infinity");
                }
                let encoded = fmt_f64(step).into_bytes();
                shard.map.insert(
                    blob(&args[1]),
                    Entry::new(Value::Str(encoded.clone().into())),
                );
                Reply::Bulk(encoded)
            }
        }
    })
}

pub fn mget(ctx: &mut Ctx, args: &Args) -> Reply {
    let out = args[1..]
        .iter()
        .map(|key| {
            read_key(ctx, key, |shard, now| match shard.get(key, now) {
                Some(e) => match &e.val {
                    Value::Str(s) => Reply::Bulk(s.to_vec()),
                    _ => Reply::Nil,
                },
                None => Reply::Nil,
            })
        })
        .collect();
    Reply::Array(out)
}

pub fn mset(ctx: &mut Ctx, args: &Args) -> Reply {
    if args.len() % 2 != 1 {
        return Reply::wrong_args("MSET");
    }
    for pair in args[1..].chunks(2) {
        write_key(ctx, &pair[0], |shard, _| {
            shard
                .map
                .insert(blob(&pair[0]), Entry::new(Value::Str(blob(&pair[1]))));
        });
    }
    Reply::OK
}

pub fn msetnx(ctx: &mut Ctx, args: &Args) -> Reply {
    if args.len() % 2 != 1 {
        return Reply::wrong_args("MSETNX");
    }
    // Check-then-set is not atomic across shards outside a transaction;
    // MSETNX is best-effort when keys race across different shards.
    let any_exists = args[1..].chunks(2).any(|pair| {
        read_key(ctx, &pair[0], |shard, now| {
            shard.get(&pair[0], now).is_some()
        })
    });
    if any_exists {
        return Reply::Int(0);
    }
    for pair in args[1..].chunks(2) {
        write_key(ctx, &pair[0], |shard, _| {
            shard
                .map
                .insert(blob(&pair[0]), Entry::new(Value::Str(blob(&pair[1]))));
        });
    }
    Reply::Int(1)
}
