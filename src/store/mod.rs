//! The sharded keyspace.
//!
//! The keyspace is split into `N_SHARDS` shards, each guarded by its own
//! `parking_lot::RwLock`. Any worker thread may touch any shard; single-key
//! commands lock exactly one shard for the duration of the operation, which
//! is what makes command execution safely parallel across cores.
//!
//! Expiry is embedded in the entry (one lookup, like Redis' separate expires
//! dict avoided) and is enforced lazily on access plus actively by a
//! background sweeper.

pub mod value;

use parking_lot::RwLock;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use value::{Blob, Value};

pub const N_SHARDS: usize = 256;

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before epoch")
        .as_millis() as u64
}

/// A stored value plus its expiry. The deadline is a bare u64 (0 = never)
/// instead of an `Option<u64>`, which saves 8 bytes of padding per key.
#[derive(Debug, Clone)]
pub struct Entry {
    pub val: Value,
    expire_at_ms: u64,
}

impl Entry {
    pub fn new(val: Value) -> Self {
        Entry {
            val,
            expire_at_ms: 0,
        }
    }

    pub fn with_expire(val: Value, expire_at: Option<u64>) -> Self {
        Entry {
            val,
            expire_at_ms: expire_at.unwrap_or(0),
        }
    }

    pub fn expire_at(&self) -> Option<u64> {
        if self.expire_at_ms == 0 {
            None
        } else {
            Some(self.expire_at_ms)
        }
    }

    pub fn set_expire_at(&mut self, at: Option<u64>) {
        self.expire_at_ms = at.unwrap_or(0);
    }

    pub fn is_expired(&self, now: u64) -> bool {
        self.expire_at_ms != 0 && self.expire_at_ms <= now
    }
}

#[derive(Default)]
pub struct Shard {
    pub map: HashMap<Blob, Entry>,
}

impl Shard {
    /// Read access that treats expired entries as absent (removal is left to
    /// the sweeper, since we may only hold a read lock).
    pub fn get(&self, key: &[u8], now: u64) -> Option<&Entry> {
        self.map.get(key).filter(|e| !e.is_expired(now))
    }

    /// Write access that reaps an expired entry on the spot.
    pub fn get_mut(&mut self, key: &[u8], now: u64) -> Option<&mut Entry> {
        if let Some(e) = self.map.get(key) {
            if e.is_expired(now) {
                self.map.remove(key);
                return None;
            }
        }
        self.map.get_mut(key)
    }

    /// Remove a live key. Returns false if absent or already expired.
    pub fn remove(&mut self, key: &[u8], now: u64) -> bool {
        match self.map.get(key) {
            Some(e) if e.is_expired(now) => {
                self.map.remove(key);
                false
            }
            Some(_) => {
                self.map.remove(key);
                true
            }
            None => false,
        }
    }
}

pub struct Store {
    shards: Vec<RwLock<Shard>>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

/// FNV-1a — a fast, stable hash for shard selection.
fn shard_hash(key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

impl Store {
    pub fn new() -> Self {
        Store {
            shards: (0..N_SHARDS)
                .map(|_| RwLock::new(Shard::default()))
                .collect(),
        }
    }

    pub fn shard_for(&self, key: &[u8]) -> &RwLock<Shard> {
        &self.shards[(shard_hash(key) as usize) & (N_SHARDS - 1)]
    }

    pub fn shard_index(&self, key: &[u8]) -> usize {
        (shard_hash(key) as usize) & (N_SHARDS - 1)
    }

    pub fn shard_at(&self, idx: usize) -> &RwLock<Shard> {
        &self.shards[idx]
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Count of live (non-expired) keys.
    pub fn len(&self) -> usize {
        let now = now_ms();
        self.shards
            .iter()
            .map(|s| s.read().map.values().filter(|e| !e.is_expired(now)).count())
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// (live keys, live keys with a TTL) in one pass — for INFO's Keyspace line.
    pub fn counts(&self) -> (usize, usize) {
        let now = now_ms();
        let mut keys = 0;
        let mut expires = 0;
        for s in &self.shards {
            let shard = s.read();
            for e in shard.map.values() {
                if !e.is_expired(now) {
                    keys += 1;
                    if e.expire_at().is_some() {
                        expires += 1;
                    }
                }
            }
        }
        (keys, expires)
    }

    pub fn flush(&self) {
        for s in &self.shards {
            let mut shard = s.write();
            shard.map.clear();
            shard.map.shrink_to_fit();
        }
    }

    /// One pass of active expiration over a slice of shards.
    /// Returns how many keys were reaped.
    pub fn sweep_expired(&self, first_shard: usize, n_shards: usize) -> usize {
        let now = now_ms();
        let mut reaped = 0;
        for i in 0..n_shards {
            let idx = (first_shard + i) % N_SHARDS;
            let mut shard = self.shards[idx].write();
            let before = shard.map.len();
            shard.map.retain(|_, e| !e.is_expired(now));
            reaped += before - shard.map.len();
        }
        reaped
    }
}

#[cfg(test)]
mod tests {
    use super::value::blob;
    use super::*;

    #[test]
    fn set_get_expire() {
        let store = Store::new();
        let now = now_ms();
        {
            let mut shard = store.shard_for(b"k").write();
            shard.map.insert(
                blob(b"k"),
                Entry::with_expire(Value::Str(blob(b"v")), Some(now + 10_000)),
            );
        }
        assert!(store.shard_for(b"k").read().get(b"k", now).is_some());
        assert!(store
            .shard_for(b"k")
            .read()
            .get(b"k", now + 10_000)
            .is_none());
        assert_eq!(store.sweep_expired(0, N_SHARDS), 0);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn sweeper_reaps() {
        let store = Store::new();
        let now = now_ms();
        {
            let mut shard = store.shard_for(b"dead").write();
            shard.map.insert(
                blob(b"dead"),
                Entry::with_expire(Value::Str(blob(b"")), Some(now.saturating_sub(1))),
            );
        }
        assert_eq!(store.sweep_expired(0, N_SHARDS), 1);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn entry_stays_small() {
        assert!(std::mem::size_of::<Entry>() <= 32);
    }
}
