//! Shared test harness: a minimal RESP2 client and server bootstrapping,
//! used by both the integration tests and the differential tester.
#![allow(dead_code)] // each test binary uses a different subset

use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use velox::config::Config;
use velox::server::Server;

/// Minimal RESP2 value for assertions. Ordered so unordered multi-bulk
/// replies (SMEMBERS, HGETALL, …) can be sorted before comparison.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Resp {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Vec<u8>),
    Nil,
    Array(Vec<Resp>),
    NilArray,
}

impl Resp {
    pub fn bulk(s: &str) -> Resp {
        Resp::Bulk(s.as_bytes().to_vec())
    }
}

pub struct Client {
    pub socket: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    pub async fn connect(addr: impl ToSocketAddrs) -> Client {
        Client {
            socket: TcpStream::connect(addr).await.unwrap(),
            buf: Vec::new(),
        }
    }

    pub async fn cmd(&mut self, parts: &[&str]) -> Resp {
        let mut wire = format!("*{}\r\n", parts.len()).into_bytes();
        for p in parts {
            wire.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
            wire.extend_from_slice(p.as_bytes());
            wire.extend_from_slice(b"\r\n");
        }
        self.socket.write_all(&wire).await.unwrap();
        self.read_reply().await
    }

    pub async fn read_reply(&mut self) -> Resp {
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

pub fn try_parse(buf: &[u8]) -> Option<(Resp, usize)> {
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

pub fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("velox-test-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Boot a server on an ephemeral port; returns its address.
pub async fn boot(cfg: Config) -> std::net::SocketAddr {
    let server = Arc::new(Server::bootstrap(cfg).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server.serve(listener));
    addr
}

pub async fn boot_default(tag: &str) -> std::net::SocketAddr {
    boot(Config {
        dir: temp_dir(tag),
        ..Config::default()
    })
    .await
}
