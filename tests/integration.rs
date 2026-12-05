//! End-to-end tests: a real server on a real TCP socket, speaking RESP2.

use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use velox::config::{Config, EvictionPolicy};
use velox::server::Server;

/// Minimal RESP2 value for assertions.
#[derive(Debug, Clone, PartialEq)]
enum Resp {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Vec<u8>),
    Nil,
    Array(Vec<Resp>),
    NilArray,
}

impl Resp {
    fn bulk(s: &str) -> Resp {
        Resp::Bulk(s.as_bytes().to_vec())
    }
}

struct Client {
    socket: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    async fn connect(addr: std::net::SocketAddr) -> Client {
        Client {
            socket: TcpStream::connect(addr).await.unwrap(),
            buf: Vec::new(),
        }
    }

    async fn cmd(&mut self, parts: &[&str]) -> Resp {
        let mut wire = format!("*{}\r\n", parts.len()).into_bytes();
        for p in parts {
            wire.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
            wire.extend_from_slice(p.as_bytes());
            wire.extend_from_slice(b"\r\n");
        }
        self.socket.write_all(&wire).await.unwrap();
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Resp {
        loop {
            if let Some((resp, used)) = try_parse(&self.buf) {
                self.buf.drain(..used);
                return resp;
            }
            let mut chunk = [0u8; 4096];
            let n = self.socket.read(&mut chunk).await.unwrap();
            assert!(n > 0, "server closed connection while a reply was pending");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }
}

fn try_parse(buf: &[u8]) -> Option<(Resp, usize)> {
    let eol = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = &buf[1..eol];
    let after = eol + 2;
    match buf[0] {
        b'+' => Some((Resp::Simple(String::from_utf8_lossy(line).into()), after)),
        b'-' => Some((Resp::Err(String::from_utf8_lossy(line).into()), after)),
        b':' => Some((
            Resp::Int(std::str::from_utf8(line).ok()?.parse().ok()?),
            after,
        )),
        b'$' => {
            let len: i64 = std::str::from_utf8(line).ok()?.parse().ok()?;
            if len < 0 {
                return Some((Resp::Nil, after));
            }
            let len = len as usize;
            if buf.len() < after + len + 2 {
                return None;
            }
            Some((
                Resp::Bulk(buf[after..after + len].to_vec()),
                after + len + 2,
            ))
        }
        b'*' => {
            let n: i64 = std::str::from_utf8(line).ok()?.parse().ok()?;
            if n < 0 {
                return Some((Resp::NilArray, after));
            }
            let mut items = Vec::with_capacity(n as usize);
            let mut pos = after;
            for _ in 0..n {
                let (item, used) = try_parse(&buf[pos..])?;
                items.push(item);
                pos += used;
            }
            Some((Resp::Array(items), pos))
        }
        _ => panic!("unexpected reply byte: {}", buf[0] as char),
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("velox-test-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Boot a server on an ephemeral port; returns its address.
async fn boot(cfg: Config) -> std::net::SocketAddr {
    let server = Arc::new(Server::bootstrap(cfg).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server.serve(listener));
    addr
}

async fn boot_default(tag: &str) -> std::net::SocketAddr {
    boot(Config {
        dir: temp_dir(tag),
        ..Config::default()
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn strings_and_expiry() {
    let addr = boot_default("strings").await;
    let mut c = Client::connect(addr).await;

    assert_eq!(c.cmd(&["PING"]).await, Resp::Simple("PONG".into()));
    assert_eq!(
        c.cmd(&["SET", "name", "velox"]).await,
        Resp::Simple("OK".into())
    );
    assert_eq!(c.cmd(&["GET", "name"]).await, Resp::bulk("velox"));
    assert_eq!(c.cmd(&["APPEND", "name", "!"]).await, Resp::Int(6));
    assert_eq!(c.cmd(&["STRLEN", "name"]).await, Resp::Int(6));
    assert_eq!(
        c.cmd(&["GETRANGE", "name", "0", "-2"]).await,
        Resp::bulk("velox")
    );

    assert_eq!(c.cmd(&["INCR", "n"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["INCRBY", "n", "41"]).await, Resp::Int(42));
    assert_eq!(c.cmd(&["DECR", "n"]).await, Resp::Int(41));
    assert!(matches!(c.cmd(&["INCR", "name"]).await, Resp::Err(_)));

    // SET options
    assert_eq!(c.cmd(&["SET", "name", "x", "NX"]).await, Resp::Nil);
    assert_eq!(c.cmd(&["SET", "nope", "x", "XX"]).await, Resp::Nil);
    assert_eq!(
        c.cmd(&["SET", "name", "new", "XX", "GET"]).await,
        Resp::bulk("velox!")
    );

    // TTL
    assert_eq!(
        c.cmd(&["SET", "tmp", "1", "PX", "80"]).await,
        Resp::Simple("OK".into())
    );
    assert_eq!(c.cmd(&["EXISTS", "tmp"]).await, Resp::Int(1));
    let ttl = c.cmd(&["PTTL", "tmp"]).await;
    match ttl {
        Resp::Int(ms) => assert!((1..=80).contains(&ms), "PTTL was {ms}"),
        other => panic!("unexpected PTTL reply: {other:?}"),
    }
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    assert_eq!(c.cmd(&["GET", "tmp"]).await, Resp::Nil);
    assert_eq!(c.cmd(&["TTL", "tmp"]).await, Resp::Int(-2));

    assert_eq!(c.cmd(&["EXPIRE", "name", "100"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["PERSIST", "name"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["TTL", "name"]).await, Resp::Int(-1));

    // Wrong type
    assert_eq!(c.cmd(&["LPUSH", "mylist", "a"]).await, Resp::Int(1));
    match c.cmd(&["GET", "mylist"]).await {
        Resp::Err(e) => assert!(e.starts_with("WRONGTYPE")),
        other => panic!("expected WRONGTYPE, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lists() {
    let addr = boot_default("lists").await;
    let mut c = Client::connect(addr).await;

    assert_eq!(c.cmd(&["RPUSH", "l", "a", "b", "c"]).await, Resp::Int(3));
    assert_eq!(c.cmd(&["LPUSH", "l", "z"]).await, Resp::Int(4));
    assert_eq!(
        c.cmd(&["LRANGE", "l", "0", "-1"]).await,
        Resp::Array(vec![
            Resp::bulk("z"),
            Resp::bulk("a"),
            Resp::bulk("b"),
            Resp::bulk("c")
        ])
    );
    assert_eq!(c.cmd(&["LINDEX", "l", "-1"]).await, Resp::bulk("c"));
    assert_eq!(c.cmd(&["LPOP", "l"]).await, Resp::bulk("z"));
    assert_eq!(
        c.cmd(&["RPOP", "l", "2"]).await,
        Resp::Array(vec![Resp::bulk("c"), Resp::bulk("b")])
    );
    assert_eq!(c.cmd(&["LLEN", "l"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["LPUSHX", "nosuch", "v"]).await, Resp::Int(0));

    assert_eq!(
        c.cmd(&["RPUSH", "l2", "1", "2", "1", "3", "1"]).await,
        Resp::Int(5)
    );
    assert_eq!(c.cmd(&["LREM", "l2", "2", "1"]).await, Resp::Int(2));
    assert_eq!(
        c.cmd(&["LRANGE", "l2", "0", "-1"]).await,
        Resp::Array(vec![Resp::bulk("2"), Resp::bulk("3"), Resp::bulk("1")])
    );
    assert_eq!(
        c.cmd(&["LSET", "l2", "0", "9"]).await,
        Resp::Simple("OK".into())
    );
    assert_eq!(
        c.cmd(&["LINSERT", "l2", "BEFORE", "3", "x"]).await,
        Resp::Int(4)
    );
    assert_eq!(
        c.cmd(&["LTRIM", "l2", "1", "2"]).await,
        Resp::Simple("OK".into())
    );
    assert_eq!(
        c.cmd(&["LRANGE", "l2", "0", "-1"]).await,
        Resp::Array(vec![Resp::bulk("x"), Resp::bulk("3")])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hashes() {
    let addr = boot_default("hashes").await;
    let mut c = Client::connect(addr).await;

    assert_eq!(
        c.cmd(&["HSET", "h", "a", "1", "b", "2"]).await,
        Resp::Int(2)
    );
    assert_eq!(c.cmd(&["HSET", "h", "a", "10"]).await, Resp::Int(0));
    assert_eq!(c.cmd(&["HGET", "h", "a"]).await, Resp::bulk("10"));
    assert_eq!(c.cmd(&["HLEN", "h"]).await, Resp::Int(2));
    assert_eq!(c.cmd(&["HEXISTS", "h", "b"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["HSETNX", "h", "b", "x"]).await, Resp::Int(0));
    assert_eq!(c.cmd(&["HINCRBY", "h", "a", "5"]).await, Resp::Int(15));
    assert_eq!(
        c.cmd(&["HMGET", "h", "a", "nope"]).await,
        Resp::Array(vec![Resp::bulk("15"), Resp::Nil])
    );
    assert_eq!(c.cmd(&["HDEL", "h", "a", "b"]).await, Resp::Int(2));
    assert_eq!(c.cmd(&["EXISTS", "h"]).await, Resp::Int(0)); // empty hash reaped
}

#[tokio::test(flavor = "multi_thread")]
async fn sets_and_zsets() {
    let addr = boot_default("sets").await;
    let mut c = Client::connect(addr).await;

    assert_eq!(c.cmd(&["SADD", "s1", "a", "b", "c"]).await, Resp::Int(3));
    assert_eq!(c.cmd(&["SADD", "s2", "b", "c", "d"]).await, Resp::Int(3));
    assert_eq!(c.cmd(&["SCARD", "s1"]).await, Resp::Int(3));
    assert_eq!(c.cmd(&["SISMEMBER", "s1", "a"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["SINTERCARD", "2", "s1", "s2"]).await, Resp::Int(2));
    assert_eq!(
        c.cmd(&["SINTERSTORE", "dst", "s1", "s2"]).await,
        Resp::Int(2)
    );
    assert_eq!(c.cmd(&["SMOVE", "s1", "s2", "a"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["SISMEMBER", "s2", "a"]).await, Resp::Int(1));
    assert_eq!(c.cmd(&["SISMEMBER", "s1", "a"]).await, Resp::Int(0));
    match c.cmd(&["SPOP", "s2"]).await {
        Resp::Bulk(_) => {}
        other => panic!("SPOP should return a member, got {other:?}"),
    }

    assert_eq!(
        c.cmd(&["ZADD", "z", "1", "one", "2", "two", "3", "three"])
            .await,
        Resp::Int(3)
    );
    assert_eq!(c.cmd(&["ZCARD", "z"]).await, Resp::Int(3));
    assert_eq!(c.cmd(&["ZSCORE", "z", "two"]).await, Resp::bulk("2"));
    assert_eq!(c.cmd(&["ZRANK", "z", "three"]).await, Resp::Int(2));
    assert_eq!(c.cmd(&["ZREVRANK", "z", "three"]).await, Resp::Int(0));
    assert_eq!(
        c.cmd(&["ZRANGE", "z", "0", "-1"]).await,
        Resp::Array(vec![
            Resp::bulk("one"),
            Resp::bulk("two"),
            Resp::bulk("three")
        ])
    );
    assert_eq!(
        c.cmd(&["ZRANGEBYSCORE", "z", "(1", "+inf"]).await,
        Resp::Array(vec![Resp::bulk("two"), Resp::bulk("three")])
    );
    assert_eq!(c.cmd(&["ZCOUNT", "z", "1", "2"]).await, Resp::Int(2));
    assert_eq!(
        c.cmd(&["ZINCRBY", "z", "10", "one"]).await,
        Resp::bulk("11")
    );
    assert_eq!(
        c.cmd(&["ZPOPMAX", "z"]).await,
        Resp::Array(vec![Resp::bulk("one"), Resp::bulk("11")])
    );
    assert_eq!(c.cmd(&["ZREM", "z", "two", "three"]).await, Resp::Int(2));
    assert_eq!(c.cmd(&["EXISTS", "z"]).await, Resp::Int(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn scan_walks_whole_keyspace() {
    let addr = boot_default("scan").await;
    let mut c = Client::connect(addr).await;

    for i in 0..500 {
        c.cmd(&["SET", &format!("key:{i}"), "v"]).await;
    }
    let mut cursor = "0".to_string();
    let mut seen = std::collections::HashSet::new();
    loop {
        let reply = c
            .cmd(&["SCAN", &cursor, "MATCH", "key:*", "COUNT", "37"])
            .await;
        let Resp::Array(items) = reply else {
            panic!("bad SCAN reply")
        };
        let Resp::Bulk(next) = &items[0] else {
            panic!("bad cursor")
        };
        let Resp::Array(keys) = &items[1] else {
            panic!("bad key list")
        };
        for k in keys {
            let Resp::Bulk(k) = k else { panic!() };
            seen.insert(k.clone());
        }
        cursor = String::from_utf8(next.clone()).unwrap();
        if cursor == "0" {
            break;
        }
    }
    assert_eq!(seen.len(), 500, "SCAN must visit every stable key exactly");
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelining_and_concurrency() {
    let addr = boot_default("pipe").await;

    // Pipelining: many commands in one write.
    let mut c = Client::connect(addr).await;
    let mut wire = Vec::new();
    for i in 0..100 {
        wire.extend_from_slice(
            format!("*3\r\n$3\r\nSET\r\n$4\r\np{i:03}\r\n$1\r\nx\r\n").as_bytes(),
        );
    }
    c.socket.write_all(&wire).await.unwrap();
    for _ in 0..100 {
        assert_eq!(c.read_reply().await, Resp::Simple("OK".into()));
    }

    // Concurrency: parallel clients hammering disjoint counters, then a
    // shared one.
    let mut handles = Vec::new();
    for t in 0..8 {
        handles.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for _ in 0..200 {
                c.cmd(&["INCR", &format!("ctr:{t}")]).await;
                c.cmd(&["INCR", "ctr:shared"]).await;
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["GET", "ctr:shared"]).await, Resp::bulk("1600"));
    for t in 0..8 {
        assert_eq!(
            c.cmd(&["GET", &format!("ctr:{t}")]).await,
            Resp::bulk("200")
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rdb_snapshot_survives_restart() {
    let dir = temp_dir("rdb");
    let addr = boot(Config {
        dir: dir.clone(),
        ..Config::default()
    })
    .await;
    let mut c = Client::connect(addr).await;

    c.cmd(&["SET", "k", "v"]).await;
    c.cmd(&["RPUSH", "l", "a", "b"]).await;
    c.cmd(&["ZADD", "z", "1.5", "m"]).await;
    c.cmd(&["SET", "ephemeral", "x", "PX", "50"]).await;
    assert_eq!(c.cmd(&["SAVE"]).await, Resp::Simple("OK".into()));

    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    // "Restart": a second server over the same directory.
    let addr2 = boot(Config {
        dir,
        ..Config::default()
    })
    .await;
    let mut c2 = Client::connect(addr2).await;
    assert_eq!(c2.cmd(&["GET", "k"]).await, Resp::bulk("v"));
    assert_eq!(
        c2.cmd(&["LRANGE", "l", "0", "-1"]).await,
        Resp::Array(vec![Resp::bulk("a"), Resp::bulk("b")])
    );
    assert_eq!(c2.cmd(&["ZSCORE", "z", "m"]).await, Resp::bulk("1.5"));
    assert_eq!(c2.cmd(&["EXISTS", "ephemeral"]).await, Resp::Int(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn aof_replay_restores_state() {
    let dir = temp_dir("aof");
    let cfg = Config {
        dir: dir.clone(),
        appendonly: true,
        ..Config::default()
    };
    let addr = boot(cfg).await;
    let mut c = Client::connect(addr).await;

    c.cmd(&["SET", "a", "1"]).await;
    c.cmd(&["INCR", "a"]).await;
    c.cmd(&["SADD", "s", "x", "y"]).await;
    c.cmd(&["SPOP", "s"]).await; // nondeterministic: propagated as SREM
    c.cmd(&["EXPIRE", "a", "10000"]).await; // propagated as PEXPIREAT

    // The AOF fsync policy is everysec; give the writer time to flush.
    tokio::time::sleep(std::time::Duration::from_millis(1300)).await;

    let cfg2 = Config {
        dir,
        appendonly: true,
        ..Config::default()
    };
    let addr2 = boot(cfg2).await;
    let mut c2 = Client::connect(addr2).await;
    assert_eq!(c2.cmd(&["GET", "a"]).await, Resp::bulk("2"));
    assert_eq!(c2.cmd(&["SCARD", "s"]).await, Resp::Int(1));
    match c2.cmd(&["TTL", "a"]).await {
        Resp::Int(ttl) => assert!(ttl > 9000, "TTL should survive replay, got {ttl}"),
        other => panic!("unexpected TTL reply: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn introspection_commands() {
    let addr = boot_default("intro").await;
    let mut c = Client::connect(addr).await;

    match c.cmd(&["INFO"]).await {
        Resp::Bulk(b) => {
            let s = String::from_utf8(b).unwrap();
            assert!(
                s.contains("velox_version:"),
                "INFO missing velox_version: {s}"
            );
            assert!(
                s.contains("connected_clients:"),
                "INFO missing clients: {s}"
            );
            assert!(s.contains("db0:keys="), "INFO missing keyspace: {s}");
        }
        other => panic!("INFO should return a bulk string, got {other:?}"),
    }
    assert_eq!(
        c.cmd(&["CONFIG", "GET", "maxmemory"]).await,
        Resp::Array(vec![Resp::bulk("maxmemory"), Resp::bulk("0")])
    );
    assert_eq!(
        c.cmd(&["CONFIG", "RESETSTAT"]).await,
        Resp::Simple("OK".into())
    );
    match c.cmd(&["CONFIG", "SET", "maxmemory", "0"]).await {
        Resp::Err(e) => assert!(e.contains("not supported")),
        other => panic!("CONFIG SET should be refused, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions() {
    let addr = boot_default("txn").await;
    let mut c = Client::connect(addr).await;

    // Happy path: queue, exec, observe results in order.
    assert_eq!(c.cmd(&["MULTI"]).await, Resp::Simple("OK".into()));
    assert_eq!(
        c.cmd(&["SET", "t", "1"]).await,
        Resp::Simple("QUEUED".into())
    );
    assert_eq!(c.cmd(&["INCR", "t"]).await, Resp::Simple("QUEUED".into()));
    assert_eq!(
        c.cmd(&["SMOVE", "nosuch", "other", "m"]).await,
        Resp::Simple("QUEUED".into())
    );
    assert_eq!(
        c.cmd(&["EXEC"]).await,
        Resp::Array(vec![Resp::Simple("OK".into()), Resp::Int(2), Resp::Int(0)])
    );
    assert_eq!(c.cmd(&["GET", "t"]).await, Resp::bulk("2"));

    // Control-flow errors.
    match c.cmd(&["EXEC"]).await {
        Resp::Err(e) => assert!(e.contains("EXEC without MULTI")),
        other => panic!("expected error, got {other:?}"),
    }
    match c.cmd(&["DISCARD"]).await {
        Resp::Err(e) => assert!(e.contains("DISCARD without MULTI")),
        other => panic!("expected error, got {other:?}"),
    }
    c.cmd(&["MULTI"]).await;
    match c.cmd(&["MULTI"]).await {
        Resp::Err(e) => assert!(e.contains("nested")),
        other => panic!("expected nested error, got {other:?}"),
    }
    assert_eq!(c.cmd(&["DISCARD"]).await, Resp::Simple("OK".into()));

    // DISCARD drops the queue.
    c.cmd(&["MULTI"]).await;
    c.cmd(&["SET", "dropped", "x"]).await;
    c.cmd(&["DISCARD"]).await;
    assert_eq!(c.cmd(&["EXISTS", "dropped"]).await, Resp::Int(0));

    // Queue-time validation poisons the transaction (EXECABORT).
    c.cmd(&["MULTI"]).await;
    match c.cmd(&["NOSUCHCMD", "a"]).await {
        Resp::Err(e) => assert!(e.contains("unknown command")),
        other => panic!("expected unknown command, got {other:?}"),
    }
    assert_eq!(
        c.cmd(&["SET", "poisoned", "x"]).await,
        Resp::Simple("QUEUED".into())
    );
    match c.cmd(&["EXEC"]).await {
        Resp::Err(e) => assert!(e.starts_with("EXECABORT")),
        other => panic!("expected EXECABORT, got {other:?}"),
    }
    assert_eq!(c.cmd(&["EXISTS", "poisoned"]).await, Resp::Int(0));

    // Runtime errors don't abort the rest of the queue.
    c.cmd(&["SET", "s", "notanumber"]).await;
    c.cmd(&["MULTI"]).await;
    c.cmd(&["INCR", "s"]).await;
    c.cmd(&["SET", "after", "ok"]).await;
    match c.cmd(&["EXEC"]).await {
        Resp::Array(items) => {
            assert!(
                matches!(items[0], Resp::Err(_)),
                "INCR on a string must error"
            );
            assert_eq!(items[1], Resp::Simple("OK".into()));
        }
        other => panic!("expected array, got {other:?}"),
    }
    assert_eq!(c.cmd(&["GET", "after"]).await, Resp::bulk("ok"));

    // Empty transaction.
    c.cmd(&["MULTI"]).await;
    assert_eq!(c.cmd(&["EXEC"]).await, Resp::Array(vec![]));
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_are_atomic_under_concurrency() {
    let addr = boot_default("txn-atomic").await;
    let mut setup = Client::connect(addr).await;
    setup.cmd(&["SET", "pair", "0"]).await;

    // Writer: 200 transactions, each incrementing twice. Readers must never
    // observe an odd value — that would mean another command interleaved.
    let writer = tokio::spawn(async move {
        let mut c = Client::connect(addr).await;
        for _ in 0..200 {
            c.cmd(&["MULTI"]).await;
            c.cmd(&["INCR", "pair"]).await;
            c.cmd(&["INCR", "pair"]).await;
            c.cmd(&["EXEC"]).await;
        }
    });
    let reader = tokio::spawn(async move {
        let mut c = Client::connect(addr).await;
        for _ in 0..500 {
            if let Resp::Bulk(b) = c.cmd(&["GET", "pair"]).await {
                let v: i64 = String::from_utf8(b).unwrap().parse().unwrap();
                assert_eq!(v % 2, 0, "observed odd value {v}: EXEC was not atomic");
            }
        }
    });
    writer.await.unwrap();
    reader.await.unwrap();

    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["GET", "pair"]).await, Resp::bulk("400"));
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_gates_every_command() {
    let cfg = Config {
        dir: temp_dir("auth"),
        requirepass: Some("s3cret".into()),
        ..Config::default()
    };
    let addr = boot(cfg).await;
    let mut c = Client::connect(addr).await;

    // Everything but AUTH/QUIT is refused before authentication — including
    // reads, PING, and transaction control.
    for probe in [vec!["GET", "k"], vec!["PING"], vec!["MULTI"], vec!["INFO"]] {
        match c.cmd(&probe).await {
            Resp::Err(e) => assert!(e.starts_with("NOAUTH"), "{probe:?}: {e}"),
            other => panic!("{probe:?} pre-auth must fail, got {other:?}"),
        }
    }

    // A wrong password is refused and does not authenticate.
    match c.cmd(&["AUTH", "wrong"]).await {
        Resp::Err(e) => assert!(e.starts_with("WRONGPASS"), "{e}"),
        other => panic!("expected WRONGPASS, got {other:?}"),
    }
    assert!(matches!(c.cmd(&["GET", "k"]).await, Resp::Err(_)));

    // The right password unlocks the connection.
    assert_eq!(c.cmd(&["AUTH", "s3cret"]).await, Resp::Simple("OK".into()));
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, Resp::Simple("OK".into()));
    assert_eq!(c.cmd(&["GET", "k"]).await, Resp::bulk("v"));

    // The two-argument ACL-style form works for the default user only.
    let mut c2 = Client::connect(addr).await;
    assert_eq!(
        c2.cmd(&["AUTH", "default", "s3cret"]).await,
        Resp::Simple("OK".into())
    );
    let mut c3 = Client::connect(addr).await;
    match c3.cmd(&["AUTH", "alice", "s3cret"]).await {
        Resp::Err(e) => assert!(e.starts_with("WRONGPASS"), "{e}"),
        other => panic!("unknown user must fail, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_without_password_configured_is_an_error() {
    let cfg = Config {
        dir: temp_dir("noauth"),
        ..Config::default()
    };
    let addr = boot(cfg).await;
    let mut c = Client::connect(addr).await;
    match c.cmd(&["AUTH", "anything"]).await {
        Resp::Err(e) => assert!(e.contains("no password is set"), "{e}"),
        other => panic!("expected error, got {other:?}"),
    }
    // And the connection keeps working normally.
    assert_eq!(c.cmd(&["PING"]).await, Resp::Simple("PONG".into()));
}

#[tokio::test(flavor = "multi_thread")]
async fn maxmemory_noeviction_refuses_writes() {
    // The server runs in-process, so this buffer counts against the global
    // allocator and guarantees usage is over the 1 MB limit regardless of
    // what the other tests have allocated so far: every write must answer
    // OOM, while reads keep working.
    let _ballast = vec![0u8; 2 * 1024 * 1024];
    let cfg = Config {
        dir: temp_dir("oom"),
        maxmemory: 1024 * 1024,
        policy: EvictionPolicy::NoEviction,
        ..Config::default()
    };
    let addr = boot(cfg).await;
    let mut c = Client::connect(addr).await;
    match c.cmd(&["SET", "k", "v"]).await {
        Resp::Err(e) => assert!(e.starts_with("OOM"), "expected OOM, got {e}"),
        other => panic!("expected OOM error, got {other:?}"),
    }
    assert_eq!(c.cmd(&["GET", "k"]).await, Resp::Nil);
    assert_eq!(c.cmd(&["PING"]).await, Resp::Simple("PONG".into()));
}

#[tokio::test(flavor = "multi_thread")]
async fn maxmemory_lru_evicts_instead_of_failing() {
    // Write ~128 MB of values under a 64 MB cap: eviction must keep every
    // write succeeding and the final keyspace strictly smaller than what was
    // written.
    let cfg = Config {
        dir: temp_dir("evict"),
        maxmemory: 64 * 1024 * 1024,
        policy: EvictionPolicy::AllkeysLru,
        ..Config::default()
    };
    let addr = boot(cfg).await;
    let mut c = Client::connect(addr).await;
    let payload = "x".repeat(16 * 1024);
    let total = 8000;
    for i in 0..total {
        match c.cmd(&["SET", &format!("blob:{i}"), &payload]).await {
            Resp::Simple(ok) => assert_eq!(ok, "OK"),
            other => panic!("write {i} failed under eviction: {other:?}"),
        }
    }
    let Resp::Int(keys) = c.cmd(&["DBSIZE"]).await else {
        panic!("DBSIZE failed")
    };
    assert!(
        (keys as usize) < total,
        "nothing was evicted: {keys} keys survived out of {total}"
    );
    assert!(keys > 100, "evicted far too much: only {keys} keys left");
    // INFO reports the memory machinery.
    match c.cmd(&["INFO"]).await {
        Resp::Bulk(b) => {
            let s = String::from_utf8(b).unwrap();
            assert!(s.contains("used_memory:"));
            assert!(s.contains("maxmemory_policy:allkeys-lru"));
        }
        other => panic!("INFO failed: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_connections_speak_resp() {
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};

    velox::tls::install_provider();

    // A fresh self-signed certificate for "localhost".
    let dir = temp_dir("tls");
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();

    let cfg = Config {
        dir,
        tls_cert: Some(cert_path),
        tls_key: Some(key_path),
        ..Config::default()
    };
    let addr = boot(cfg).await;

    // A client that trusts exactly that certificate.
    let mut roots = RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let client_cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();

    // SET + GET over the encrypted stream, verified byte-for-byte.
    tls.write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
        .await
        .unwrap();
    let expected = b"+OK\r\n$5\r\nhello\r\n";
    let mut got = Vec::new();
    while got.len() < expected.len() {
        let mut chunk = [0u8; 256];
        let n = tls.read(&mut chunk).await.unwrap();
        assert!(n > 0, "server closed TLS connection early");
        got.extend_from_slice(&chunk[..n]);
    }
    assert_eq!(got, expected);

    // And a plaintext client on the same port must NOT get a RESP reply:
    // the handshake fails and the connection dies.
    let mut plain = TcpStream::connect(addr).await.unwrap();
    plain.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut chunk = [0u8; 256];
    match plain.read(&mut chunk).await {
        Ok(0) | Err(_) => {} // closed or reset — both fine
        Ok(n) => {
            let reply = &chunk[..n];
            assert!(
                !reply.starts_with(b"+PONG"),
                "plaintext must not work on a TLS port, got {:?}",
                String::from_utf8_lossy(reply)
            );
        }
    }
}
