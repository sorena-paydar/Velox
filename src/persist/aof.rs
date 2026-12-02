//! Append-only file persistence.
//!
//! Every effective write command is sent (already rewritten to its
//! deterministic, absolute-TTL form) over a channel to a single writer task,
//! which appends RESP-encoded commands and fsyncs at most once a second —
//! the `everysec` policy. On startup the log is replayed through the normal
//! dispatcher before the server starts accepting connections.

use crate::cmd::{self, Ctx};
use crate::resp::{parse_command, Args};
use crate::store::Store;
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;

pub fn aof_path(dir: &Path) -> PathBuf {
    dir.join("velox.aof")
}

pub fn encode(args: &Args, out: &mut Vec<u8>) {
    out.push(b'*');
    out.extend_from_slice(args.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    for a in args {
        out.push(b'$');
        out.extend_from_slice(a.len().to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
}

pub type AofSender = mpsc::UnboundedSender<Args>;

/// Spawn the AOF writer task. Returns the channel handle commands are fed to.
pub fn start_writer(path: PathBuf) -> io::Result<AofSender> {
    let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
    let (tx, mut rx) = mpsc::unbounded_channel::<Args>();
    tokio::spawn(async move {
        let mut buf: Vec<u8> = Vec::with_capacity(16 * 1024);
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    Some(args) => encode(&args, &mut buf),
                    None => break, // server shutting down
                },
                _ = tick.tick() => {
                    if !buf.is_empty() {
                        if let Err(e) = file.write_all(&buf).and_then(|_| file.sync_data()) {
                            eprintln!("[velox] AOF write failed: {e}");
                        }
                        buf.clear();
                    }
                }
            }
        }
        // Final flush on shutdown.
        if !buf.is_empty() {
            let _ = file.write_all(&buf).and_then(|_| file.sync_data());
        }
    });
    Ok(tx)
}

/// Replay an existing AOF into the store. Returns how many commands ran.
pub fn replay(store: &Arc<Store>, dir: &Path) -> io::Result<usize> {
    let path = aof_path(dir);
    let mut raw = Vec::new();
    match std::fs::File::open(&path) {
        Ok(mut f) => {
            f.read_to_end(&mut raw)?;
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    }
    let mut pos = 0usize;
    let mut replayed = 0usize;
    while pos < raw.len() {
        match parse_command(&raw[pos..]) {
            Ok(Some((args, used))) => {
                pos += used;
                if args.is_empty() {
                    continue;
                }
                let mut ctx = Ctx {
                    store,
                    dir,
                    prop_override: None,
                    world: None,
                    maxmemory: 0,
                    policy: crate::config::EvictionPolicy::NoEviction,
                    aof_on: false,
                };
                let (reply, _) = cmd::dispatch(&mut ctx, &args);
                if reply.is_err() {
                    eprintln!(
                        "[velox] AOF replay: command '{}' failed, continuing",
                        String::from_utf8_lossy(&args[0])
                    );
                }
                replayed += 1;
            }
            Ok(None) => {
                // Trailing partial command (e.g. crash mid-write): stop here.
                eprintln!("[velox] AOF ends with a truncated command; ignoring the tail");
                break;
            }
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt AOF: {}", e.0),
                ));
            }
        }
    }
    Ok(replayed)
}
