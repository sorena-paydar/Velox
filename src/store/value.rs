//! The value types a key can hold, plus the sorted-set implementation.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

pub type Bytes = Vec<u8>;

#[derive(Debug, Clone)]
pub enum Value {
    Str(Bytes),
    List(VecDeque<Bytes>),
    Hash(HashMap<Bytes, Bytes>),
    Set(HashSet<Bytes>),
    ZSet(ZSet),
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
/// BTreeSet ordered by (score, member) for range queries. The C version used
/// a skiplist; a B-tree gives the same ordered-iteration semantics with less
/// unsafe code.
#[derive(Debug, Clone, Default)]
pub struct ZSet {
    by_member: HashMap<Bytes, f64>,
    sorted: BTreeSet<(Score, Bytes)>,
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
    pub fn insert(&mut self, member: Bytes, score: f64) -> bool {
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
                self.sorted.remove(&(Score(score), member.to_vec()));
                true
            }
            None => false,
        }
    }

    /// Ascending iteration over (score, member).
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (f64, &Bytes)> {
        self.sorted.iter().map(|(s, m)| (s.0, m))
    }

    /// 0-based rank of a member in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.score(member)?;
        let pos = self.sorted.range(..(Score(score), member.to_vec())).count();
        Some(pos)
    }

    pub fn pop_min(&mut self) -> Option<(f64, Bytes)> {
        let (score, member) = self.sorted.iter().next().cloned()?;
        self.sorted.remove(&(score, member.clone()));
        self.by_member.remove(&member);
        Some((score.0, member))
    }

    pub fn pop_max(&mut self) -> Option<(f64, Bytes)> {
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
        assert!(z.insert(b"a".to_vec(), 1.0));
        assert!(z.insert(b"b".to_vec(), 2.0));
        assert!(!z.insert(b"a".to_vec(), 3.0)); // update
        assert_eq!(z.score(b"a"), Some(3.0));
        assert_eq!(z.rank(b"b"), Some(0));
        assert_eq!(z.rank(b"a"), Some(1));
        assert_eq!(z.pop_max().unwrap().1, b"a".to_vec());
        assert_eq!(z.len(), 1);
    }
}
