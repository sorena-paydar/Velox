//! The value types a key can hold, plus the sorted-set implementation.
//!
//! Memory layout matters here: every key in the store carries one `Value`, so
//! the enum must stay small. Collections are boxed (a pointer each) and bytes
//! are stored as `Box<[u8]>` (ptr + len) rather than `Vec<u8>` (ptr + len +
//! capacity), which keeps `Value` at 24 bytes where the naive layout costs 80.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

/// Wire-side byte strings (command arguments, replies).
pub type Bytes = Vec<u8>;
/// Stored byte strings: no spare capacity, 8 bytes smaller than a Vec.
pub type Blob = Box<[u8]>;

pub fn blob(v: &[u8]) -> Blob {
    Box::from(v)
}

#[derive(Debug, Clone)]
pub enum Value {
    Str(Blob),
    List(Box<VecDeque<Blob>>),
    Hash(Box<HashMap<Blob, Blob>>),
    Set(Box<HashSet<Blob>>),
    ZSet(Box<ZSet>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
        }
    }
}

/// An f64 with a total order (via `total_cmp`), usable as a BTreeSet key.
/// NaN scores are rejected at the command layer and never reach the store.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Score(pub f64);

impl Eq for Score {}

impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Score {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// Sorted set: a hash from member to score for O(1) score lookups, plus a
/// BTreeSet ordered by (score, member) for range queries. The ordered side
/// gives the same iteration semantics a skiplist would, in safe code.
#[derive(Debug, Clone, Default)]
pub struct ZSet {
    by_member: HashMap<Blob, f64>,
    sorted: BTreeSet<(Score, Blob)>,
}

impl ZSet {
    pub fn len(&self) -> usize {
        self.by_member.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_member.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.by_member.get(member).copied()
    }

    /// Insert or update a member. Returns true if the member was newly added.
    pub fn insert(&mut self, member: Blob, score: f64) -> bool {
        match self.by_member.insert(member.clone(), score) {
            Some(old) => {
                self.sorted.remove(&(Score(old), member.clone()));
                self.sorted.insert((Score(score), member));
                false
            }
            None => {
                self.sorted.insert((Score(score), member));
                true
            }
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.by_member.remove(member) {
            Some(score) => {
                self.sorted.remove(&(Score(score), blob(member)));
                true
            }
            None => false,
        }
    }

    /// Ascending iteration over (score, member).
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (f64, &Blob)> {
        self.sorted.iter().map(|(s, m)| (s.0, m))
    }

    /// 0-based rank of a member in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.score(member)?;
        let pos = self.sorted.range(..(Score(score), blob(member))).count();
        Some(pos)
    }

    pub fn pop_min(&mut self) -> Option<(f64, Blob)> {
        let (score, member) = self.sorted.iter().next().cloned()?;
        self.sorted.remove(&(score, member.clone()));
        self.by_member.remove(&member);
        Some((score.0, member))
    }

    pub fn pop_max(&mut self) -> Option<(f64, Blob)> {
        let (score, member) = self.sorted.iter().next_back().cloned()?;
        self.sorted.remove(&(score, member.clone()));
        self.by_member.remove(&member);
        Some((score.0, member))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zset_insert_update_rank() {
        let mut z = ZSet::default();
        assert!(z.insert(blob(b"a"), 1.0));
        assert!(z.insert(blob(b"b"), 2.0));
        assert!(!z.insert(blob(b"a"), 3.0)); // update
        assert_eq!(z.score(b"a"), Some(3.0));
        assert_eq!(z.rank(b"b"), Some(0));
        assert_eq!(z.rank(b"a"), Some(1));
        assert_eq!(z.pop_max().unwrap().1, blob(b"a"));
        assert_eq!(z.len(), 1);
    }

    #[test]
    fn value_stays_small() {
        // The whole point of the Blob/Box layout: a Value must not balloon
        // past two words + tag, or every key in the store pays for it.
        assert!(std::mem::size_of::<Value>() <= 24);
    }
}
