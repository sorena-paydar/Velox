//! RESP2 protocol: incremental request parser and reply encoder.
//!
//! Requests arrive either as multibulk arrays (`*N\r\n$len\r\n...`) — the only
//! form real clients send — or as inline commands (`SET k v\r\n`) for telnet
//! convenience. The parser is incremental: it returns `Ok(None)` until a full
//! command is buffered, and never copies more than the argument payloads.

/// Hard limits, mirroring Redis' protocol bounds.
pub const MAX_ARGC: usize = 64 * 1024;
pub const MAX_BULK: usize = 512 * 1024 * 1024;
pub const MAX_INLINE: usize = 64 * 1024;
/// Cap on a connection's accumulated input buffer (Redis: 1 GB query buffer).
/// Without it, one connection claiming huge bulks could out-allocate
/// `maxmemory` before any command ever executes.
pub const MAX_QUERY_BUF: usize = 1 << 30;

#[derive(Debug)]
pub struct ProtoError(pub String);

pub type Args = Vec<Vec<u8>>;

/// Try to parse one complete command from `buf`.
///
/// Returns `Ok(Some((args, consumed)))` on success, `Ok(None)` if more bytes
/// are needed, and `Err` on a malformed request (the connection should close).
pub fn parse_command(buf: &[u8]) -> Result<Option<(Args, usize)>, ProtoError> {
    if buf.is_empty() {
        return Ok(None);
    }
    if buf[0] == b'*' {
        parse_multibulk(buf)
    } else {
        parse_inline(buf)
    }
}

fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    buf[from..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| p + from)
}

fn parse_int(line: &[u8]) -> Result<i64, ProtoError> {
    // string2ll strictness for protocol integers too: Redis refuses `*+2`
    // and `$0005` headers as protocol errors.
    parse_i64(line).ok_or_else(|| ProtoError("Protocol error: invalid integer".into()))
}

fn parse_multibulk(buf: &[u8]) -> Result<Option<(Args, usize)>, ProtoError> {
    let Some(eol) = find_crlf(buf, 0) else {
        if buf.len() > 32 {
            return Err(ProtoError(
                "Protocol error: too big mbulk count string".into(),
            ));
        }
        return Ok(None);
    };
    let argc = parse_int(&buf[1..eol])?;
    if argc < 0 || argc as usize > MAX_ARGC {
        return Err(ProtoError(
            "Protocol error: invalid multibulk length".into(),
        ));
    }
    let mut pos = eol + 2;
    let mut args = Vec::with_capacity(argc.min(64) as usize);
    for _ in 0..argc {
        if pos >= buf.len() {
            return Ok(None);
        }
        if buf[pos] != b'$' {
            return Err(ProtoError(format!(
                "Protocol error: expected '$', got '{}'",
                buf[pos] as char
            )));
        }
        let Some(eol) = find_crlf(buf, pos) else {
            return Ok(None);
        };
        let len = parse_int(&buf[pos + 1..eol])?;
        if len < 0 || len as usize > MAX_BULK {
            return Err(ProtoError("Protocol error: invalid bulk length".into()));
        }
        let len = len as usize;
        let start = eol + 2;
        if buf.len() < start + len + 2 {
            return Ok(None);
        }
        if &buf[start + len..start + len + 2] != b"\r\n" {
            return Err(ProtoError(
                "Protocol error: bulk string missing CRLF".into(),
            ));
        }
        args.push(buf[start..start + len].to_vec());
        pos = start + len + 2;
    }
    Ok(Some((args, pos)))
}

fn parse_inline(buf: &[u8]) -> Result<Option<(Args, usize)>, ProtoError> {
    let Some(eol) = find_crlf(buf, 0) else {
        if buf.len() > MAX_INLINE {
            return Err(ProtoError("Protocol error: too big inline request".into()));
        }
        return Ok(None);
    };
    if eol > MAX_INLINE {
        return Err(ProtoError("Protocol error: too big inline request".into()));
    }
    let args: Args = buf[..eol]
        .split(|&b| b == b' ' || b == b'\t')
        .filter(|s| !s.is_empty())
        .map(|s| s.to_vec())
        .collect();
    Ok(Some((args, eol + 2)))
}

/// A reply to be encoded onto the wire.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Simple(&'static str),
    SimpleOwned(String),
    Err(String),
    Int(i64),
    Bulk(Vec<u8>),
    Nil,
    Array(Vec<Reply>),
    NilArray,
}

impl Reply {
    pub const OK: Reply = Reply::Simple("OK");

    pub fn ok() -> Reply {
        Reply::OK
    }

    pub fn err(msg: impl Into<String>) -> Reply {
        Reply::Err(msg.into())
    }

    pub fn wrong_type() -> Reply {
        Reply::Err("WRONGTYPE Operation against a key holding the wrong kind of value".into())
    }

    pub fn not_int() -> Reply {
        Reply::Err("ERR value is not an integer or out of range".into())
    }

    pub fn not_float() -> Reply {
        Reply::Err("ERR value is not a valid float".into())
    }

    pub fn syntax() -> Reply {
        Reply::Err("ERR syntax error".into())
    }

    pub fn wrong_args(cmd: &str) -> Reply {
        Reply::Err(format!(
            "ERR wrong number of arguments for '{}' command",
            cmd.to_lowercase()
        ))
    }

    pub fn bulk_from_f64(v: f64) -> Reply {
        Reply::Bulk(fmt_f64(v).into_bytes())
    }

    pub fn is_err(&self) -> bool {
        matches!(self, Reply::Err(_))
    }

    /// Append the RESP2 encoding of this reply to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Reply::Simple(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Reply::SimpleOwned(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Reply::Err(s) => {
                out.push(b'-');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Reply::Int(n) => {
                out.push(b':');
                out.extend_from_slice(n.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Reply::Bulk(b) => {
                out.push(b'$');
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Reply::Nil => out.extend_from_slice(b"$-1\r\n"),
            Reply::NilArray => out.extend_from_slice(b"*-1\r\n"),
            Reply::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

/// Format a float the way Redis does: integers without a trailing `.0`,
/// everything else with up to 17 significant digits.
pub fn fmt_f64(v: f64) -> String {
    if v.is_infinite() {
        return if v > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if v == v.trunc() && v.abs() < 1e17 {
        format!("{}", v as i64)
    } else {
        let s = format!("{v:.17}");
        let s = s.trim_end_matches('0').trim_end_matches('.');
        s.to_string()
    }
}

/// Parse a float the way Redis does (accepts `inf`, `+inf`, `-inf`).
pub fn parse_f64(bytes: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(bytes).ok()?.trim();
    match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f64::INFINITY),
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        _ => {
            let v: f64 = s.parse().ok()?;
            if v.is_nan() {
                None
            } else {
                Some(v)
            }
        }
    }
}

/// Redis-strict integer parsing (string2ll): no whitespace, no leading '+',
/// no leading zeros ("0" itself is the only string that may start with one).
/// Both command arguments and stored values go through the same rules, as in
/// Redis — "0100000" is NOT an integer to INCR, even though it looks like one.
pub fn parse_i64(bytes: &[u8]) -> Option<i64> {
    let digits = match bytes {
        [b'0'] => return Some(0),
        [b'-', rest @ ..] => rest,
        rest => rest,
    };
    match digits {
        [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit) => {
            std::str::from_utf8(bytes).ok()?.parse().ok()
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multibulk_roundtrip() {
        let wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
        let (args, used) = parse_command(wire).unwrap().unwrap();
        assert_eq!(used, wire.len());
        assert_eq!(args, vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]);
    }

    #[test]
    fn multibulk_incremental() {
        let wire = b"*2\r\n$4\r\nPING\r\n$2\r\nhi\r\n";
        for cut in 0..wire.len() {
            let res = parse_command(&wire[..cut]).unwrap();
            assert!(res.is_none(), "cut at {cut} should be incomplete");
        }
        assert!(parse_command(wire).unwrap().is_some());
    }

    #[test]
    fn inline_command() {
        let (args, used) = parse_command(b"PING hello\r\nrest").unwrap().unwrap();
        assert_eq!(used, 12);
        assert_eq!(args, vec![b"PING".to_vec(), b"hello".to_vec()]);
    }

    #[test]
    fn float_formatting() {
        assert_eq!(fmt_f64(3.0), "3");
        assert_eq!(fmt_f64(3.5), "3.5");
        assert_eq!(fmt_f64(f64::INFINITY), "inf");
    }
}
