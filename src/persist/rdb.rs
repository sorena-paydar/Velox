//! Point-in-time snapshots (the "RDB" of Velox).
//!
//! Binary layout:
//! ```text
//! "VELOXRDB" | u8 version | entries… | 0xFF
//! entry  := u8 type | key | i64 expire_at_ms (-1 = none) | payload
//! blob   := u32-le length | bytes
//! string := blob
//! list   := u32 count | blob…
//! hash   := u32 count | (blob field, blob value)…
//! set    := u32 count | blob…
//! zset   := u32 count | (f64-le score, blob member)…
//! ```
//! A save serializes shard by shard under that shard's read lock — the
//! snapshot is per-shard consistent — writes to a temp file, fsyncs, and
//! atomically renames into place.

use crate::store::value::{Value, ZSet};
use crate::store::{now_ms, Entry, Store};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 8] = b"VELOXRDB";
const VERSION: u8 = 1;
const EOF: u8 = 0xFF;

const T_STR: u8 = 0;
const T_LIST: u8 = 1;
const T_HASH: u8 = 2;
const T_SET: u8 = 3;
const T_ZSET: u8 = 4;

pub fn rdb_path(dir: &Path) -> PathBuf {
    dir.join("velox.rdb")
}

fn write_blob(w: &mut impl Write, b: &[u8]) -> io::Result<()> {
    w.write_all(&(b.len() as u32).to_le_bytes())?;
    w.write_all(b)
}

fn write_entry(w: &mut impl Write, key: &[u8], e: &Entry) -> io::Result<()> {
    let (tag, _) = type_tag(&e.val);
    w.write_all(&[tag])?;
    write_blob(w, key)?;
    let at: i64 = e.expire_at.map(|v| v as i64).unwrap_or(-1);
    w.write_all(&at.to_le_bytes())?;
    match &e.val {
        Value::Str(s) => write_blob(w, s)?,
        Value::List(l) => {
            w.write_all(&(l.len() as u32).to_le_bytes())?;
            for v in l {
                write_blob(w, v)?;
            }
        }
        Value::Hash(m) => {
            w.write_all(&(m.len() as u32).to_le_bytes())?;
            for (f, v) in m {
                write_blob(w, f)?;
                write_blob(w, v)?;
            }
        }
        Value::Set(s) => {
            w.write_all(&(s.len() as u32).to_le_bytes())?;
            for m in s {
                write_blob(w, m)?;
            }
        }
        Value::ZSet(z) => {
            w.write_all(&(z.len() as u32).to_le_bytes())?;
            for (score, member) in z.iter() {
                w.write_all(&score.to_le_bytes())?;
                write_blob(w, member)?;
            }
        }
    }
    Ok(())
}

fn type_tag(v: &Value) -> (u8, &'static str) {
    match v {
        Value::Str(_) => (T_STR, "string"),
        Value::List(_) => (T_LIST, "list"),
        Value::Hash(_) => (T_HASH, "hash"),
        Value::Set(_) => (T_SET, "set"),
        Value::ZSet(_) => (T_ZSET, "zset"),
    }
}

pub fn save(store: &Store, path: &Path) -> io::Result<()> {
    let tmp = path.with_extension("rdb.tmp");
    let file = File::create(&tmp)?;
    let mut w = BufWriter::new(file);
    w.write_all(MAGIC)?;
    w.write_all(&[VERSION])?;
    let now = now_ms();
    for i in 0..store.shard_count() {
        let shard = store.shard_at(i).read();
        for (key, e) in shard.map.iter() {
            if !e.is_expired(now) {
                write_entry(&mut w, key, e)?;
            }
        }
    }
    w.write_all(&[EOF])?;
    let file = w.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("corrupt RDB: {msg}"))
}

fn read_exact<const N: usize>(r: &mut impl Read) -> io::Result<[u8; N]> {
    let mut buf = [0u8; N];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_blob(r: &mut impl Read) -> io::Result<Vec<u8>> {
    let len = u32::from_le_bytes(read_exact::<4>(r)?) as usize;
    if len > crate::resp::MAX_BULK {
        return Err(bad("blob too large"));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_count(r: &mut impl Read) -> io::Result<usize> {
    Ok(u32::from_le_bytes(read_exact::<4>(r)?) as usize)
}

/// Load a snapshot into `store`. Entries already expired are skipped.
/// Returns the number of keys loaded.
pub fn load(store: &Store, path: &Path) -> io::Result<usize> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut r = BufReader::new(file);
    if &read_exact::<8>(&mut r)? != MAGIC {
        return Err(bad("bad magic"));
    }
    if read_exact::<1>(&mut r)?[0] != VERSION {
        return Err(bad("unsupported version"));
    }
    let now = now_ms();
    let mut loaded = 0usize;
    loop {
        let tag = read_exact::<1>(&mut r)?[0];
        if tag == EOF {
            break;
        }
        let key = read_blob(&mut r)?;
        let at = i64::from_le_bytes(read_exact::<8>(&mut r)?);
        let val = match tag {
            T_STR => Value::Str(read_blob(&mut r)?),
            T_LIST => {
                let n = read_count(&mut r)?;
                let mut l = VecDeque::with_capacity(n.min(1 << 20));
                for _ in 0..n {
                    l.push_back(read_blob(&mut r)?);
                }
                Value::List(l)
            }
            T_HASH => {
                let n = read_count(&mut r)?;
                let mut m = HashMap::with_capacity(n.min(1 << 20));
                for _ in 0..n {
                    let f = read_blob(&mut r)?;
                    let v = read_blob(&mut r)?;
                    m.insert(f, v);
                }
                Value::Hash(m)
            }
            T_SET => {
                let n = read_count(&mut r)?;
                let mut s = HashSet::with_capacity(n.min(1 << 20));
                for _ in 0..n {
                    s.insert(read_blob(&mut r)?);
                }
                Value::Set(s)
            }
            T_ZSET => {
                let n = read_count(&mut r)?;
                let mut z = ZSet::default();
                for _ in 0..n {
                    let score = f64::from_le_bytes(read_exact::<8>(&mut r)?);
                    let member = read_blob(&mut r)?;
                    z.insert(member, score);
                }
                Value::ZSet(z)
            }
            _ => return Err(bad("unknown type tag")),
        };
        let expire_at = if at < 0 { None } else { Some(at as u64) };
        if matches!(expire_at, Some(t) if t <= now) {
            continue;
        }
        store
            .shard_for(&key)
            .write()
            .map
            .insert(key, Entry { val, expire_at });
        loaded += 1;
    }
    Ok(loaded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let dir = std::env::temp_dir().join(format!("velox-rdb-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = rdb_path(&dir);

        let store = Store::new();
        store.shard_for(b"s").write().map.insert(
            b"s".to_vec(),
            Entry {
                val: Value::Str(b"hello".to_vec()),
                expire_at: Some(now_ms() + 60_000),
            },
        );
        let mut z = ZSet::default();
        z.insert(b"a".to_vec(), 1.5);
        z.insert(b"b".to_vec(), -2.0);
        store
            .shard_for(b"z")
            .write()
            .map
            .insert(b"z".to_vec(), Entry::new(Value::ZSet(z)));

        save(&store, &path).unwrap();
        let restored = Store::new();
        assert_eq!(load(&restored, &path).unwrap(), 2);
        let shard = restored.shard_for(b"z").read();
        match &shard.get(b"z", now_ms()).unwrap().val {
            Value::ZSet(z) => assert_eq!(z.score(b"a"), Some(1.5)),
            other => panic!("wrong type: {}", other.type_name()),
        }
        drop(shard);
        std::fs::remove_dir_all(&dir).ok();
    }
}
