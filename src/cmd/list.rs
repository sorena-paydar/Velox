//! List commands, backed by a `VecDeque`.

use super::string::clamp_range;
use super::{read_key, write_key, Ctx};
use crate::resp::{parse_i64, Args, Reply};
use crate::store::value::{blob, Value};
use crate::store::Entry;

/// LPUSH / RPUSH / LPUSHX / RPUSHX
pub fn push(ctx: &mut Ctx, args: &Args) -> Reply {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let left = name.starts_with('L');
    let xx = name.ends_with('X');
    write_key(ctx, &args[1], |shard, now| {
        let list = match shard.get_mut(&args[1], now) {
            Some(e) => match &mut e.val {
                Value::List(l) => l,
                _ => return Reply::wrong_type(),
            },
            None => {
                if xx {
                    return Reply::Int(0);
                }
                shard
                    .map
                    .insert(blob(&args[1]), Entry::new(Value::List(Box::default())));
                match &mut shard.map.get_mut(args[1].as_slice()).unwrap().val {
                    Value::List(l) => l,
                    _ => unreachable!(),
                }
            }
        };
        for v in &args[2..] {
            if left {
                list.push_front(blob(v));
            } else {
                list.push_back(blob(v));
            }
        }
        Reply::Int(list.len() as i64)
    })
}

/// LPOP / RPOP, with optional count.
pub fn pop(ctx: &mut Ctx, args: &Args) -> Reply {
    let left = args[0].eq_ignore_ascii_case(b"LPOP");
    let count = match args.get(2) {
        None => None,
        Some(a) => match parse_i64(a) {
            Some(n) if n >= 0 => Some(n as usize),
            _ => return Reply::err("ERR value is out of range, must be positive"),
        },
    };
    write_key(ctx, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return if count.is_some() {
                Reply::NilArray
            } else {
                Reply::Nil
            };
        };
        let Value::List(list) = &mut e.val else {
            return Reply::wrong_type();
        };
        let take = count.unwrap_or(1).min(list.len());
        let mut popped = Vec::with_capacity(take);
        for _ in 0..take {
            let v = if left {
                list.pop_front()
            } else {
                list.pop_back()
            };
            match v {
                Some(v) => popped.push(v),
                None => break,
            }
        }
        if list.is_empty() {
            shard.map.remove(args[1].as_slice());
        }
        match count {
            None => popped
                .pop()
                .map(|v| Reply::Bulk(v.into_vec()))
                .unwrap_or(Reply::Nil),
            Some(_) => {
                if popped.is_empty() {
                    Reply::NilArray
                } else {
                    Reply::Array(
                        popped
                            .into_iter()
                            .map(|v| Reply::Bulk(v.into_vec()))
                            .collect(),
                    )
                }
            }
        }
    })
}

pub fn llen(ctx: &mut Ctx, args: &Args) -> Reply {
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Int(0),
        Some(e) => match &e.val {
            Value::List(l) => Reply::Int(l.len() as i64),
            _ => Reply::wrong_type(),
        },
    })
}

pub fn lrange(ctx: &mut Ctx, args: &Args) -> Reply {
    let (Some(start), Some(end)) = (parse_i64(&args[2]), parse_i64(&args[3])) else {
        return Reply::not_int();
    };
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Array(vec![]),
        Some(e) => match &e.val {
            Value::List(l) => match clamp_range(start, end, l.len()) {
                Some((a, b)) => Reply::Array(
                    l.iter()
                        .skip(a)
                        .take(b - a + 1)
                        .map(|v| Reply::Bulk(v.to_vec()))
                        .collect(),
                ),
                None => Reply::Array(vec![]),
            },
            _ => Reply::wrong_type(),
        },
    })
}

pub fn lindex(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(idx) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    read_key(ctx, &args[1], |shard, now| match shard.get(&args[1], now) {
        None => Reply::Nil,
        Some(e) => match &e.val {
            Value::List(l) => {
                let i = if idx < 0 { l.len() as i64 + idx } else { idx };
                if i < 0 || i >= l.len() as i64 {
                    Reply::Nil
                } else {
                    Reply::Bulk(l[i as usize].to_vec())
                }
            }
            _ => Reply::wrong_type(),
        },
    })
}

pub fn lset(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(idx) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    write_key(ctx, &args[1], |shard, now| {
        match shard.get_mut(&args[1], now) {
            None => Reply::err("ERR no such key"),
            Some(e) => match &mut e.val {
                Value::List(l) => {
                    let i = if idx < 0 { l.len() as i64 + idx } else { idx };
                    if i < 0 || i >= l.len() as i64 {
                        Reply::err("ERR index out of range")
                    } else {
                        l[i as usize] = blob(&args[3]);
                        Reply::OK
                    }
                }
                _ => Reply::wrong_type(),
            },
        }
    })
}

pub fn lrem(ctx: &mut Ctx, args: &Args) -> Reply {
    let Some(count) = parse_i64(&args[2]) else {
        return Reply::not_int();
    };
    write_key(ctx, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::Int(0);
        };
        let Value::List(list) = &mut e.val else {
            return Reply::wrong_type();
        };
        let target = args[3].as_slice();
        let limit = if count == 0 {
            usize::MAX
        } else {
            count.unsigned_abs() as usize
        };
        let mut removed = 0usize;
        if count >= 0 {
            let mut i = 0;
            while i < list.len() {
                if removed < limit && list[i].as_ref() == target {
                    list.remove(i);
                    removed += 1;
                } else {
                    i += 1;
                }
            }
        } else {
            let mut i = list.len();
            while i > 0 {
                i -= 1;
                if removed < limit && list[i].as_ref() == target {
                    list.remove(i);
                    removed += 1;
                }
            }
        }
        if list.is_empty() {
            shard.map.remove(args[1].as_slice());
        }
        Reply::Int(removed as i64)
    })
}

pub fn ltrim(ctx: &mut Ctx, args: &Args) -> Reply {
    let (Some(start), Some(end)) = (parse_i64(&args[2]), parse_i64(&args[3])) else {
        return Reply::not_int();
    };
    write_key(ctx, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::OK;
        };
        let Value::List(list) = &mut e.val else {
            return Reply::wrong_type();
        };
        match clamp_range(start, end, list.len()) {
            Some((a, b)) => {
                list.truncate(b + 1);
                for _ in 0..a {
                    list.pop_front();
                }
            }
            None => {
                shard.map.remove(args[1].as_slice());
            }
        }
        Reply::OK
    })
}

pub fn linsert(ctx: &mut Ctx, args: &Args) -> Reply {
    let before = if args[2].eq_ignore_ascii_case(b"BEFORE") {
        true
    } else if args[2].eq_ignore_ascii_case(b"AFTER") {
        false
    } else {
        return Reply::syntax();
    };
    write_key(ctx, &args[1], |shard, now| {
        let Some(e) = shard.get_mut(&args[1], now) else {
            return Reply::Int(0);
        };
        let Value::List(list) = &mut e.val else {
            return Reply::wrong_type();
        };
        match list.iter().position(|v| v.as_ref() == args[3].as_slice()) {
            Some(pos) => {
                let at = if before { pos } else { pos + 1 };
                list.insert(at, blob(&args[4]));
                Reply::Int(list.len() as i64)
            }
            None => Reply::Int(-1),
        }
    })
}
