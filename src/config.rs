//! Startup configuration, parsed from the command line.
//!
//! ```text
//! velox [port] [--dir <path>] [--appendonly] [--threads <n>]
//! ```

use std::path::PathBuf;

pub const DEFAULT_PORT: u16 = 6399;

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    /// Directory for persistence files (velox.rdb / velox.aof).
    pub dir: PathBuf,
    pub appendonly: bool,
    /// Worker threads; 0 means one per logical core.
    pub threads: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            port: DEFAULT_PORT,
            dir: PathBuf::from("."),
            appendonly: false,
            threads: 0,
        }
    }
}

impl Config {
    pub fn from_args(args: impl Iterator<Item = String>) -> Result<Config, String> {
        let mut cfg = Config::default();
        let mut positional_seen = false;
        let mut iter = args;
        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--dir" => {
                    let v = iter.next().ok_or("--dir requires a path")?;
                    cfg.dir = PathBuf::from(v);
                }
                "--appendonly" => cfg.appendonly = true,
                "--threads" => {
                    let v = iter.next().ok_or("--threads requires a number")?;
                    cfg.threads = v.parse().map_err(|_| "--threads: invalid number")?;
                }
                "--help" | "-h" => {
                    return Err(format!(
                        "Usage: velox [port] [--dir <path>] [--appendonly] [--threads <n>]\n\
                         Defaults: port {DEFAULT_PORT}, dir ., appendonly off, threads = cores"
                    ));
                }
                p if !p.starts_with('-') && !positional_seen => {
                    cfg.port = p
                        .parse::<u16>()
                        .ok()
                        .filter(|&p| p > 0)
                        .ok_or_else(|| format!("invalid port: {p}"))?;
                    positional_seen = true;
                }
                other => return Err(format!("unknown argument: {other}")),
            }
        }
        Ok(cfg)
    }
}
