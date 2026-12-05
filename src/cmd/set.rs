//! Set commands.

use super::scan::{glob_match, parse_scan_opts, scan_collection};
use super::{read_key, write_key, Ctx};
use crate::resp::{parse_i64, Args, Reply};
use crate::store::value::{blob, Blob, Value};
use crate::store::{now_ms, Entry, Shard};
use rand::seq::SliceRandom;
use rand::Rng;
use std::collections::HashSet;

type Set = HashSet<Blob>;

pub fn sadd(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx, &args[1], |shard, now| {
        let set = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::Set(s) => s,
                _ => return Reply::wrong_type(),
            },
            None => {
                shard
                    .map
                    .insert(blob(&args[1]), Entry::new(Value::Set(Box::default())));
                match &mut shard.map.get_mut(args[1].as_slice()).unwrap().val {
                    Value::Set(s) => s,
                    _ => unreachable!(),
                }
            }
        };
        let mut added = 0;
        for m in &args[2..] {
            if set.insert(blob(m)) {
                added += 1;
            }
        }
        Reply::Int(added)
    })
}

pub fn srem(ctx: &mut Ctx, args: &Args) -> Reply {
    write_key(ctx, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::Int(0);
        };
        let Value::Set(set) = &mut e.val else {
            return Reply::wrong_type();
        };
        let mut removed = 0;
        for m in &args[2..] {
            if set.remove(m.as_slice()) {
                removed += 1;
            }
        }
        if set.is_empty() {
            shard.map.remove(args[1].as_slice());
        }
        Reply::Int(removed)
    })
}

pub fn spop(ctx: &mut Ctx, args: &Args) -> Reply {
    let count = match args.get(2) {
        None => None,
        Some(a) => match parse_i64(a) {
            Some(n) if n >= 0 => Some(n as usize),
            _ => return Reply::err("ERR value is out of range, must be positive"),
        },
    };
    let (reply, popped) = write_key(ctx, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            let r = if count.is_some() {
                Reply::Array(vec![])
            } else {
                Reply::Nil
            };
            return (r, Vec::new());
        };
        let Value::Set(set) = &mut e.val else {
            return (Reply::wrong_type(), Vec::new());
        };
        let take = count.unwrap_or(1).min(set.len());
        let mut rng = rand::thread_rng();
        let chosen: Vec<Blob> = set
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .choose_multiple(&mut rng, take)
            .cloned()
            .collect();
        for m in &chosen {
            set.remove(m);
        }
        if set.is_empty() {
            shard.map.remove(args[1].as_slice());
        }
        let reply = match count {
            None => chosen
                .first()
                .map(|m| Reply::Bulk(m.to_vec()))
                .unwrap_or(Reply::Nil),
            Some(_) => Reply::Array(chosen.iter().map(|m| Reply::Bulk(m.to_vec())).collect()),
        };
        (reply, chosen)
    });
    // SPOP is nondeterministic: propagate the actual removals instead.
    if !popped.is_empty() {
        let mut srem = vec![b"SREM".to_vec(), args[1].clone()];
        srem.extend(popped.into_iter().map(|m| m.into_vec()));
        ctx.prop_override = Some(vec![srem]);
    }
    reply
}

pub fn srandmember(ctx: &mut Ctx, args: &Args) -> Reply {
    let count = match args.get(2) {
        None => None,
        Some(a) => match parse_i64(a) {
            Some(n) => Some(n),
            None => return Reply::not_int(),
        },
    };
    read_key(ctx, &args[1], |shard, now| {
        let members: Vec<&Blob> = match shard.get(&args[1], now) {
            Some(e) => match &e.val {
                Value::Set(s) => s.iter().collect(),
                _ => return Reply::wrong_type(),
            },
            None => {
                return match count {
                    Some(_) => Reply::Array(vec![]),
                    None => Reply::Nil,
                }
            }
        };
        let mut rng = rand::thread_rng();
        match count {
            None => members
                .choose(&mut rng)
                .map(|m| Reply::Bulk(m.to_vec()))
                .unwrap_or(Reply::Nil),
            Some(n) if n >= 0 => {
                let take = (n as usize).min(members.len());
                Reply::Array(
                    members
                        .choose_multiple(&mut rng, take)
                        .map(|m| Reply::Bulk(m.to_vec()))
                        .collect(),
                )
            }
            Some(n) => {
                // Negative count: repetitions allowed, exactly |n| elements.
                let take = n.unsigned_abs() as usize;
                let mut out = Vec::with_capacity(take);
                for _ in 0..take {
                    let i = rng.gen_range(0..members.len());
                    out.push(Reply::Bulk(members[i].to_vec()));
                }
                Reply::Array(out)
            }
        }
    })
}

fn with_set<T>(ctx: &Ctx, key: &[u8], missing: T, f: impl FnOnce(&Set) -> T) -> Result<T, Reply> {
    read_key(ctx, key, |shard, now| match shard.get(key, now) {
        None => Ok(missing),
        Some(e) => match &e.val {
            Value::Set(s) => Ok(f(s)),
            _ => Err(Reply::wrong_type()),
        },
    })
}

pub fn scard(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_set(ctx, &args[1], Reply::Int(0), |s| Reply::Int(s.len() as i64)) {
        Ok(r) | Err(r) => r,
    }
}

pub fn sismember(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_set(ctx, &args[1], Reply::Int(0), |s| {
        Reply::Int(s.contains(args[2].as_slice()) as i64)
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn smismember(ctx: &mut Ctx, args: &Args) -> Reply {
    let zeros = Reply::Array(args[2..].iter().map(|_| Reply::Int(0)).collect());
    match with_set(ctx, &args[1], zeros, |s| {
        Reply::Array(
            args[2..]
                .iter()
                .map(|m| Reply::Int(s.contains(m.as_slice()) as i64))
                .collect(),
        )
    }) {
        Ok(r) | Err(r) => r,
    }
}

pub fn smembers(ctx: &mut Ctx, args: &Args) -> Reply {
    match with_set(ctx, &args[1], Reply::Array(vec![]), |s| {
        Reply::Array(s.iter().map(|m| Reply::Bulk(m.to_vec())).collect())
    }) {
        Ok(r) | Err(r) => r,
    }
}

/// SMOVE locks both shards (in index order, to avoid deadlock) so the move is
/// atomic: the member is never visible in both sets or in neither. Inside a
/// transaction the whole keyspace is already held, so it uses those guards.
pub fn smove(ctx: &mut Ctx, args: &Args) -> Reply {
    let (src, dst) = (&args[1], &args[2]);
    let now = now_ms();
    let (si, di) = (ctx.store.shard_index(src), ctx.store.shard_index(dst));

    if let Some(world) = &mut ctx.world {
        return if si == di {
            smove_core(world.shard_mut(si), None, args, now)
        } else {
            let (src_shard, dst_shard) = world.two_mut(si, di);
            smove_core(src_shard, Some(dst_shard), args, now)
        };
    }

    if si == di {
        let mut guard = ctx.store.shard_at(si).write();
        smove_core(&mut guard, None, args, now)
    } else {
        let (lo, hi) = (si.min(di), si.max(di));
        let mut lo_g = ctx.store.shard_at(lo).write();
        let mut hi_g = ctx.store.shard_at(hi).write();
        if si < di {
            smove_core(&mut lo_g, Some(&mut hi_g), args, now)
        } else {
            smove_core(&mut hi_g, Some(&mut lo_g), args, now)
        }
    }
}

/// `dst` is `None` when both keys live in the same shard (`src`).
fn smove_core(src: &mut Shard, dst: Option<&mut Shard>, args: &Args, now: u64) -> Reply {
    let (src_key, dst_key, member) = (&args[1], &args[2], &args[3]);

    // Redis order: a missing source answers 0 before any look at the
    // destination (even one of the wrong type); only then are both
    // endpoints' types validated.
    let has_member = match src.get(src_key, now) {
        None => return Reply::Int(0),
        Some(e) => match &e.val {
            Value::Set(s) => s.contains(member.as_slice()),
            _ => return Reply::wrong_type(),
        },
    };
    let dst_view: &Shard = dst.as_deref().unwrap_or(src);
    if let Some(e) = dst_view.get(dst_key, now) {
        if !matches!(e.val, Value::Set(_)) {
            return Reply::wrong_type();
        }
    }
    if !has_member {
        return Reply::Int(0);
    }
    if src_key == dst_key {
        return Reply::Int(1); // moving onto itself is a no-op
    }

    if let Some(e) = src.get_mut(src_key, now) {
        if let Value::Set(s) = &mut e.val {
            s.remove(member.as_slice());
            if s.is_empty() {
                src.map.remove(src_key.as_slice());
            }
        }
    }
    let dst_shard: &mut Shard = match dst {
        Some(d) => d,
        None => src,
    };
    match dst_shard.get_mut(dst_key, now) {
        Some(e) => {
            if let Value::Set(s) = &mut e.val {
                s.insert(blob(member));
            }
        }
        None => {
            let mut s = Set::new();
            s.insert(blob(member));
            dst_shard
                .map
                .insert(blob(dst_key), Entry::new(Value::Set(Box::new(s))));
        }
    }
    Reply::Int(1)
}

/// Collect the members of each source key, cloning under a read lock.
/// A missing key is an empty set; a wrong-typed key aborts.
fn gather(ctx: &Ctx, keys: &[Vec<u8>]) -> Result<Vec<Set>, Reply> {
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        out.push(with_set(ctx, k, Set::new(), |s| s.clone())?);
    }
    Ok(out)
}

fn union(sets: &[Set]) -> Set {
    let mut out = Set::new();
    for s in sets {
        out.extend(s.iter().cloned());
    }
    out
}

fn inter(sets: &[Set]) -> Set {
    let Some((first, rest)) = sets.split_first() else {
        return Set::new();
    };
    first
        .iter()
        .filter(|m| rest.iter().all(|s| s.contains(m.as_ref())))
        .cloned()
        .collect()
}

fn diff(sets: &[Set]) -> Set {
    let Some((first, rest)) = sets.split_first() else {
        return Set::new();
    };
    first
        .iter()
        .filter(|m| !rest.iter().any(|s| s.contains(m.as_ref())))
        .cloned()
        .collect()
}

fn apply_setop(name: &str, sets: &[Set]) -> Set {
    match name {
        n if n.starts_with("SUNION") => union(sets),
        n if n.starts_with("SINTER") => inter(sets),
        _ => diff(sets),
    }
}

/// SUNION / SINTER / SDIFF
pub fn setop(ctx: &mut Ctx, args: &Args) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let sets = match gather(ctx, &args[1..]) {
        Ok(s) => s,
        Err(r) => return r,
    };
    Reply::Array(
        apply_setop(&name, &sets)
            .into_iter()
            .map(|m| Reply::Bulk(m.into_vec()))
            .collect(),
    )
}

/// SUNIONSTORE / SINTERSTORE / SDIFFSTORE
pub fn setop_store(ctx: &mut Ctx, args: &Args) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let sets = match gather(ctx, &args[2..]) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let result = apply_setop(&name, &sets);
    let len = result.len();
    write_key(ctx, &args[1], |shard, _| {
        if result.is_empty() {
            shard.map.remove(args[1].as_slice());
        } else {
            shard
                .map
                .insert(blob(&args[1]), Entry::new(Value::Set(Box::new(result))));
        }
    });
    Reply::Int(len as i64)
}

pub fn sintercard(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(numkeys) = parse_i64(&args[1]).filter(|&n| n > 0) else {
        return Reply::err("ERR numkeys should be greater than 0");
    };
    let numkeys = numkeys as usize;
    if args.len() < 2 + numkeys {
        return Reply::err("ERR Number of keys can't be greater than number of args");
    }
    let mut limit = usize::MAX;
    let rest = &args[2 + numkeys..];
    if !rest.is_empty() {
        if rest.len() != 2 || !rest[0].eq_ignore_ascii_case(b"LIMIT") {
            return Reply::syntax();
        }
        match parse_i64(&rest[1]) {
            Some(0) => limit = usize::MAX,
            Some(n) if n > 0 => limit = n as usize,
            _ => return Reply::err("ERR LIMIT can't be negative"),
        }
    }
    let sets = match gather(ctx, &args[2..2 + numkeys]) {
        Ok(s) => s,
        Err(r) => return r,
    };
    Reply::Int(inter(&sets).len().min(limit) as i64)
}

pub fn sscan(ctx: &mut Ctx, args: &Args) -> Reply {
    let opts = match parse_scan_opts(args, 2) {
        Ok(o) => o,
        Err(r) => return r,
    };
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Array(vec![Reply::Bulk(b"0".to_vec()), Reply::Array(vec![])]),
        Some(e) => match &e.val {
            Value::Set(s) => scan_collection(
                s.iter(),
                &opts,
                |m| opts.pattern.as_deref().is_none_or(|p| glob_match(p, m)),
                |m, out| out.push(Reply::Bulk(m.to_vec())),
            ),
            _ => Reply::wrong_type(),
        },
    })
}
