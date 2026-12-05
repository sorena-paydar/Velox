//! The network server: accept loop, per-connection tasks, and the TTL sweeper.
//!
//! Velox runs on tokio's multi-threaded runtime: every connection is a task,
//! tasks are scheduled across one worker thread per core, and commands from
//! different connections execute truly in parallel against the sharded store.
//! Handlers are synchronous and never hold a shard lock across an await.

use crate::cmd::{self, Ctx};
use crate::config::Config;
use crate::persist::{aof, rdb};
use crate::resp::{parse_command, Reply};
use crate::store::{Store, N_SHARDS};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

/// Live connection count, reported by INFO.
pub static CONNECTED_CLIENTS: AtomicUsize = AtomicUsize::new(0);
/// Set once at bootstrap; INFO derives uptime from it.
pub static STARTED_AT: OnceLock<Instant> = OnceLock::new();

struct ConnGuard;

impl ConnGuard {
    fn new() -> ConnGuard {
        CONNECTED_CLIENTS.fetch_add(1, Ordering::Relaxed);
        ConnGuard
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        CONNECTED_CLIENTS.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct Server {
    pub store: Arc<Store>,
    pub cfg: Config,
    pub aof_tx: Option<aof::AofSender>,
}

impl Server {
    /// Load persisted state, start background tasks, and return the server.
    pub fn bootstrap(cfg: Config) -> std::io::Result<Server> {
        STARTED_AT.get_or_init(Instant::now);
        let store = Arc::new(Store::new());

        // Prefer the AOF when append-only mode is on (it is the more complete
        // log); otherwise fall back to the snapshot.
        if cfg.appendonly && aof::aof_path(&cfg.dir).exists() {
            let n = aof::replay(&store, &cfg.dir)?;
            println!("[velox] AOF replayed: {n} commands");
        } else {
            let n = rdb::load(&store, &rdb::rdb_path(&cfg.dir))?;
            if n > 0 {
                println!("[velox] snapshot loaded: {n} keys");
            }
        }

        let aof_tx = if cfg.appendonly {
            Some(aof::start_writer(aof::aof_path(&cfg.dir))?)
        } else {
            None
        };

        // Active TTL sweeper: a few shards every tick, full cycle ~1.6 s.
        let sweeper_store = Arc::clone(&store);
        tokio::spawn(async move {
            const SHARDS_PER_TICK: usize = 4;
            let mut cursor = 0usize;
            let mut tick = tokio::time::interval(Duration::from_millis(25));
            loop {
                tick.tick().await;
                sweeper_store.sweep_expired(cursor, SHARDS_PER_TICK);
                cursor = (cursor + SHARDS_PER_TICK) % N_SHARDS;
            }
        });

        Ok(Server { store, cfg, aof_tx })
    }

    pub async fn run(self: Arc<Self>) -> std::io::Result<()> {
        let listener = TcpListener::bind((self.cfg.bind.as_str(), self.cfg.port)).await?;
        println!(
            "[velox] listening on {}:{} ({} worker threads, auth {}, tls {})",
            self.cfg.bind,
            self.cfg.port,
            tokio::runtime::Handle::current().metrics().num_workers(),
            if self.cfg.requirepass.is_some() {
                "required"
            } else {
                "off"
            },
            if self.cfg.tls_cert.is_some() {
                "on"
            } else {
                "off"
            }
        );
        self.serve(listener).await
    }

    /// Accept loop over an already-bound listener (lets tests use port 0).
    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> std::io::Result<()> {
        let tls = match (&self.cfg.tls_cert, &self.cfg.tls_key) {
            (Some(cert), Some(key)) => Some(crate::tls::acceptor(cert, key)?),
            _ => None,
        };
        loop {
            let (socket, _) = listener.accept().await?;
            socket.set_nodelay(true).ok();
            let server = Arc::clone(&self);
            let tls = tls.clone();
            tokio::spawn(async move {
                let result = match tls {
                    Some(acceptor) => match acceptor.accept(socket).await {
                        Ok(stream) => handle_connection(server, stream).await,
                        Err(e) => Err(e), // failed handshake
                    },
                    None => handle_connection(server, socket).await,
                };
                if let Err(e) = result {
                    // Normal disconnects surface as UnexpectedEof/BrokenPipe;
                    // only log the unusual ones.
                    if e.kind() != std::io::ErrorKind::UnexpectedEof
                        && e.kind() != std::io::ErrorKind::BrokenPipe
                        && e.kind() != std::io::ErrorKind::ConnectionReset
                    {
                        eprintln!("[velox] connection error: {e}");
                    }
                }
            });
        }
    }

    /// Before a write: evict per policy if over maxmemory; refuse the write
    /// if the pass could not get back under the limit. Evictions propagate to
    /// the AOF as DELs (replay must drop the same keys).
    fn enforce_maxmemory(&self) -> Result<(), Reply> {
        if self.cfg.maxmemory == 0 || crate::alloc::used_memory() <= self.cfg.maxmemory {
            return Ok(());
        }
        let (evicted, over) =
            match crate::evict::enforce(&self.store, self.cfg.policy, self.cfg.maxmemory) {
                Ok(keys) => (keys, false),
                Err(keys) => (keys, true),
            };
        if let Some(tx) = &self.aof_tx {
            for key in &evicted {
                let _ = tx.send(vec![b"DEL".to_vec(), key.to_vec()]);
            }
        }
        if over {
            Err(Reply::err(
                "OOM command not allowed when used memory > 'maxmemory'.",
            ))
        } else {
            Ok(())
        }
    }

    /// Run one command and handle AOF propagation.
    pub fn execute(&self, args: &Vec<Vec<u8>>) -> Reply {
        let spec = cmd::check(args);
        if let Ok(spec) = &spec {
            if spec.write {
                if let Err(oom) = self.enforce_maxmemory() {
                    return oom;
                }
            }
        }
        let mut ctx = Ctx {
            store: &self.store,
            dir: &self.cfg.dir,
            prop_override: None,
            world: None,
            maxmemory: self.cfg.maxmemory,
            policy: self.cfg.policy,
            aof_on: self.cfg.appendonly,
        };
        let (reply, spec) = cmd::dispatch(&mut ctx, args);
        if let (Some(tx), Some(spec)) = (&self.aof_tx, spec) {
            if spec.write && !reply.is_err() {
                let commands = match ctx.prop_override.take() {
                    Some(over) => over,
                    None => cmd::rewrite_for_aof(spec.name, args),
                };
                for c in commands {
                    let _ = tx.send(c);
                }
            }
        }
        reply
    }

    /// Run a MULTI/EXEC queue atomically: every shard's write lock is held in
    /// index order for the duration, so no other connection's command can
    /// interleave. Runtime errors do not abort the rest of the queue (Redis
    /// semantics); AOF propagation is collected and sent after the locks drop.
    pub fn exec_transaction(&self, queue: &[Vec<Vec<u8>>]) -> Reply {
        // Enforce maxmemory before taking the world lock (eviction takes its
        // own shard locks). If still over, write commands inside the
        // transaction answer OOM while reads proceed.
        let oom = queue
            .iter()
            .any(|a| matches!(cmd::check(a), Ok(s) if s.write))
            && self.enforce_maxmemory().is_err();
        let mut world = cmd::World::lock(&self.store);
        let mut replies = Vec::with_capacity(queue.len());
        let mut pending_aof: Vec<Vec<Vec<u8>>> = Vec::new();
        for args in queue {
            if oom && matches!(cmd::check(args), Ok(s) if s.write) {
                replies.push(Reply::err(
                    "OOM command not allowed when used memory > 'maxmemory'.",
                ));
                continue;
            }
            let mut ctx = Ctx {
                store: &self.store,
                dir: &self.cfg.dir,
                prop_override: None,
                world: Some(&mut world),
                maxmemory: self.cfg.maxmemory,
                policy: self.cfg.policy,
                aof_on: self.cfg.appendonly,
            };
            let (reply, spec) = cmd::dispatch(&mut ctx, args);
            if let (Some(_), Some(spec)) = (&self.aof_tx, spec) {
                if spec.write && !reply.is_err() {
                    match ctx.prop_override.take() {
                        Some(over) => pending_aof.extend(over),
                        None => pending_aof.extend(cmd::rewrite_for_aof(spec.name, args)),
                    }
                }
            }
            replies.push(reply);
        }
        drop(world);
        if let Some(tx) = &self.aof_tx {
            for c in pending_aof {
                let _ = tx.send(c);
            }
        }
        Reply::Array(replies)
    }
}

async fn handle_connection<S>(server: Arc<Server>, mut socket: S) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let _conn_guard = ConnGuard::new();
    let mut in_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut out_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    // MULTI/EXEC state: the queued commands plus a dirty flag set when a
    // command failed validation at queue time (EXEC must then abort).
    let mut txn: Option<(Vec<Vec<Vec<u8>>>, bool)> = None;
    // With no password configured every connection starts authenticated.
    let mut authed = server.cfg.requirepass.is_none();
    let mut read_chunk = [0u8; 16 * 1024];

    loop {
        let n = socket.read(&mut read_chunk).await?;
        if n == 0 {
            return Ok(()); // client closed
        }
        in_buf.extend_from_slice(&read_chunk[..n]);
        if in_buf.len() > crate::resp::MAX_QUERY_BUF {
            let mut err = Vec::new();
            Reply::err("ERR Protocol error: query buffer too large").encode(&mut err);
            socket.write_all(&err).await?;
            return Ok(()); // close: the stream cannot be resynchronized
        }

        // Drain every complete pipelined command before writing replies.
        let mut consumed = 0usize;
        loop {
            match parse_command(&in_buf[consumed..]) {
                Ok(Some((args, used))) => {
                    consumed += used;
                    if args.is_empty() {
                        continue; // empty inline line
                    }
                    if args[0].eq_ignore_ascii_case(b"QUIT") {
                        Reply::OK.encode(&mut out_buf);
                        socket.write_all(&out_buf).await?;
                        return Ok(());
                    }
                    let reply = if args[0].eq_ignore_ascii_case(b"AUTH") {
                        auth(&server.cfg.requirepass, &args, &mut authed)
                    } else if !authed {
                        Reply::err("NOAUTH Authentication required.")
                    } else if args[0].eq_ignore_ascii_case(b"MULTI") {
                        if txn.is_some() {
                            Reply::err("ERR MULTI calls can not be nested")
                        } else {
                            txn = Some((Vec::new(), false));
                            Reply::OK
                        }
                    } else if args[0].eq_ignore_ascii_case(b"DISCARD") {
                        if txn.take().is_some() {
                            Reply::OK
                        } else {
                            Reply::err("ERR DISCARD without MULTI")
                        }
                    } else if args[0].eq_ignore_ascii_case(b"EXEC") {
                        match txn.take() {
                            None => Reply::err("ERR EXEC without MULTI"),
                            Some((_, true)) => Reply::err(
                                "EXECABORT Transaction discarded because of previous errors.",
                            ),
                            Some((queue, false)) => server.exec_transaction(&queue),
                        }
                    } else if let Some((queue, dirty)) = &mut txn {
                        // Queue-time validation: unknown commands and arity
                        // errors reply immediately and poison the transaction.
                        match cmd::check(&args) {
                            Ok(_) => {
                                queue.push(args);
                                Reply::Simple("QUEUED")
                            }
                            Err(e) => {
                                *dirty = true;
                                e
                            }
                        }
                    } else {
                        server.execute(&args)
                    };
                    reply.encode(&mut out_buf);
                }
                Ok(None) => break,
                Err(e) => {
                    let mut err = Vec::new();
                    Reply::err(format!("ERR {}", e.0)).encode(&mut err);
                    socket.write_all(&err).await?;
                    return Ok(()); // protocol errors are fatal to the connection
                }
            }
        }
        in_buf.drain(..consumed);

        if !out_buf.is_empty() {
            socket.write_all(&out_buf).await?;
            out_buf.clear();
        }
    }
}

/// AUTH <password> or AUTH <username> <password> (the only user is
/// "default", as in Redis without ACLs). The reply strings match Redis so
/// client libraries recognize them.
fn auth(requirepass: &Option<String>, args: &[Vec<u8>], authed: &mut bool) -> Reply {
    const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";
    let pass = match args.len() {
        2 => &args[1],
        3 => {
            if !args[1].eq_ignore_ascii_case(b"default") {
                return Reply::err(WRONGPASS);
            }
            &args[2]
        }
        _ => return Reply::wrong_args("AUTH"),
    };
    match requirepass {
        None => Reply::err(
            "ERR Client sent AUTH, but no password is set. \
             Did you mean AUTH <username> <password>?",
        ),
        Some(expected) if ct_eq(pass, expected.as_bytes()) => {
            *authed = true;
            Reply::OK
        }
        Some(_) => {
            *authed = false;
            Reply::err(WRONGPASS)
        }
    }
}

/// Constant-time byte comparison: the time taken must not reveal how many
/// leading characters of a guessed password were right. (Length is treated
/// as public, as everywhere.)
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::ct_eq;

    #[test]
    fn constant_time_eq() {
        assert!(ct_eq(b"", b""));
        assert!(ct_eq(b"sesame", b"sesame"));
        assert!(!ct_eq(b"sesame", b"sesamE"));
        assert!(!ct_eq(b"sesame", b"sesame "));
        assert!(!ct_eq(b"sesame", b""));
    }
}
