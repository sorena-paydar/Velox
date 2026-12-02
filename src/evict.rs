//! maxmemory enforcement: approximate-LRU / TTL / random eviction.
//!
//! When used memory exceeds the limit before a write, keys are evicted one at
//! a time until the process is back under it. A victim is found by sampling a
//! handful of entries from one shard (shard hash maps are randomly seeded, so
//! plain iteration order already is a random sample — the same idea as Redis'
//! `maxmemory-samples`) and picking the best candidate for the policy. Shards
//! are visited round-robin so no shard is favored.

use crate::config::EvictionPolicy;
use crate::store::value::Blob;
use crate::store::{now_ms, Store, N_SHARDS};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Entries examined per shard visit.
const SAMPLES: usize = 8;
/// Hard cap on evictions per enforcement pass, so a misconfigured limit can
/// never spin forever.
const MAX_EVICTIONS: usize = 4096;

static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

/// Evict until `used_memory() <= limit` or nothing more can be evicted.
/// Returns the evicted keys (for AOF propagation as DELs); `Err` carries them
/// too when the pass ended while still over the limit.
pub fn enforce(
    store: &Store,
    policy: EvictionPolicy,
    limit: usize,
) -> Result<Vec<Blob>, Vec<Blob>> {
    let mut evicted = Vec::new();
    if crate::alloc::used_memory() <= limit {
        return Ok(evicted);
    }
    if policy == EvictionPolicy::NoEviction {
        return Err(evicted);
    }
    let now = now_ms();
    while crate::alloc::used_memory() > limit && evicted.len() < MAX_EVICTIONS {
        match evict_one(store, policy, now) {
            Some(key) => evicted.push(key),
            None => return Err(evicted), // nothing evictable left
        }
    }
    if crate::alloc::used_memory() <= limit {
        Ok(evicted)
    } else {
        Err(evicted)
    }
}

/// Sample shards round-robin and remove one victim. None if no shard holds an
/// evictable entry (e.g. a volatile-* policy with no TTL'd keys).
fn evict_one(store: &Store, policy: EvictionPolicy, now: u64) -> Option<Blob> {
    let volatile_only = matches!(
        policy,
        EvictionPolicy::VolatileLru | EvictionPolicy::VolatileRandom | EvictionPolicy::VolatileTtl
    );
    let start = NEXT_SHARD.fetch_add(1, Ordering::Relaxed);
    for i in 0..N_SHARDS {
        let idx = (start + i) % N_SHARDS;
        let mut shard = store.shard_at(idx).write();
        let mut victim: Option<(Blob, u64)> = None; // (key, badness: higher = evict first)
        for (key, e) in shard.map.iter().take(SAMPLES) {
            let expire = e.expire_at();
            if volatile_only && expire.is_none() {
                continue;
            }
            let badness = match policy {
                EvictionPolicy::AllkeysRandom | EvictionPolicy::VolatileRandom => 1,
                EvictionPolicy::AllkeysLru | EvictionPolicy::VolatileLru => {
                    // Older last-access (bigger clock distance) = better victim.
                    crate::store::lru_age(e, now) as u64
                }
                EvictionPolicy::VolatileTtl => {
                    // Sooner expiry = better victim.
                    u64::MAX - expire.unwrap_or(u64::MAX)
                }
                EvictionPolicy::NoEviction => unreachable!(),
            };
            match &victim {
                Some((_, best)) if *best >= badness => {}
                _ => victim = Some((key.clone(), badness)),
            }
        }
        if let Some((key, _)) = victim {
            shard.map.remove(&key);
            return Some(key);
        }
    }
    None
}
