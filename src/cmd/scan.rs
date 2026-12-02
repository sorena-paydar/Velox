//! Shared SCAN machinery: glob matching, cursor packing, option parsing.
//!
//! Cursors are `(position << 8) | shard` for the keyspace SCAN, and a plain
//! element offset for the per-collection scans. Like Redis, a scan is a
//! best-effort snapshot: elements added or removed mid-scan may or may not be
//! seen, but elements present for the whole scan are always returned.

use crate::resp::{parse_i64, Args, Reply};

/// Redis-style glob: `*`, `?`, `[a-z]`, `[^a]`, `\x` escapes.
pub fn glob_match(pattern: &[u8], s: &[u8]) -> bool {
    let (mut p, mut si) = (0usize, 0usize);
    let (mut star_p, mut star_s) = (usize::MAX, 0usize);
    while si < s.len() {
        if p < pattern.len() {
            match pattern[p] {
                b'*' => {
                    star_p = p;
                    star_s = si;
                    p += 1;
                    continue;
                }
                b'?' => {
                    p += 1;
                    si += 1;
                    continue;
                }
                b'[' => {
                    if let Some((matched, next_p)) = match_class(&pattern[p..], s[si]) {
                        if matched {
                            p += next_p;
                            si += 1;
                            continue;
                        }
                    }
                }
                b'\\' if p + 1 < pattern.len() => {
                    if pattern[p + 1] == s[si] {
                        p += 2;
                        si += 1;
                        continue;
                    }
                }
                c => {
                    if c == s[si] {
                        p += 1;
                        si += 1;
                        continue;
                    }
                }
            }
        }
        // Mismatch: backtrack to the last `*` if there was one.
        if star_p != usize::MAX {
            p = star_p + 1;
            star_s += 1;
            si = star_s;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

/// Match a `[...]` class starting at `pat[0] == b'['`. Returns
/// `(matched, bytes_consumed_in_pattern)`, or None if the class is unterminated.
fn match_class(pat: &[u8], c: u8) -> Option<(bool, usize)> {
    let mut i = 1;
    let negate = pat.get(i) == Some(&b'^');
    if negate {
        i += 1;
    }
    let mut matched = false;
    let mut first = true;
    while i < pat.len() {
        match pat[i] {
            b']' if !first => return Some((matched != negate, i + 1)),
            b'\\' if i + 1 < pat.len() => {
                if pat[i + 1] == c {
                    matched = true;
                }
                i += 2;
            }
            lo if i + 2 < pat.len() && pat[i + 1] == b'-' && pat[i + 2] != b']' => {
                let hi = pat[i + 2];
                let (lo, hi) = if lo <= hi { (lo, hi) } else { (hi, lo) };
                if (lo..=hi).contains(&c) {
                    matched = true;
                }
                i += 3;
            }
            ch => {
                if ch == c {
                    matched = true;
                }
                i += 1;
            }
        }
        first = false;
    }
    None
}

pub struct ScanOpts {
    pub cursor: u64,
    pub pattern: Option<Vec<u8>>,
    pub count: usize,
}

/// Parse `<cursor> [MATCH pattern] [COUNT n]` starting at `args[from]`.
pub fn parse_scan_opts(args: &Args, from: usize) -> Result<ScanOpts, Reply> {
    let cursor = parse_i64(&args[from])
        .filter(|&c| c >= 0)
        .ok_or_else(|| Reply::err("ERR invalid cursor"))? as u64;
    let mut opts = ScanOpts {
        cursor,
        pattern: None,
        count: 10,
    };
    let mut i = from + 1;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
        match opt.as_str() {
            "MATCH" if i + 1 < args.len() => {
                opts.pattern = Some(args[i + 1].clone());
                i += 2;
            }
            "COUNT" if i + 1 < args.len() => {
                let n = parse_i64(&args[i + 1])
                    .filter(|&n| n > 0)
                    .ok_or_else(Reply::syntax)?;
                opts.count = n as usize;
                i += 2;
            }
            _ => return Err(Reply::syntax()),
        }
    }
    Ok(opts)
}

/// Scan a flat collection of items with an offset cursor. `emit` pushes the
/// reply elements for one item (1 for sets/keys, 2 for hashes/zsets).
pub fn scan_collection<I, T>(
    items: I,
    opts: &ScanOpts,
    matches: impl Fn(&T) -> bool,
    mut emit: impl FnMut(&T, &mut Vec<Reply>),
) -> Reply
where
    I: Iterator<Item = T>,
{
    let mut out = Vec::new();
    let mut seen = 0u64;
    let mut next_cursor = 0u64;
    let mut taken = 0usize;
    for item in items {
        seen += 1;
        if seen <= opts.cursor {
            continue;
        }
        if taken >= opts.count {
            next_cursor = seen - 1;
            break;
        }
        taken += 1;
        if matches(&item) {
            emit(&item, &mut out);
        }
    }
    Reply::Array(vec![
        Reply::Bulk(next_cursor.to_string().into_bytes()),
        Reply::Array(out),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs() {
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"h?llo", b"hello"));
        assert!(glob_match(b"h[ae]llo", b"hallo"));
        assert!(!glob_match(b"h[^ae]llo", b"hello"));
        assert!(glob_match(b"h[a-c]llo", b"hbllo"));
        assert!(glob_match(b"foo*bar", b"foobar"));
        assert!(glob_match(b"foo*bar", b"foo-xyz-bar"));
        assert!(!glob_match(b"foo*bar", b"foo-xyz-baz"));
        assert!(glob_match(b"a\\*b", b"a*b"));
        assert!(!glob_match(b"a\\*b", b"axb"));
        assert!(glob_match(b"*", b""));
        assert!(!glob_match(b"?", b""));
    }
}
