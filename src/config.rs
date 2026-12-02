//! Startup configuration, parsed from the command line.
//!
//! ```text
//! velox [port] [--dir <path>] [--appendonly] [--threads <n>]
//!       [--maxmemory <size>] [--maxmemory-policy <policy>]
//! ```

use std::path::PathBuf;

pub const DEFAULT_PORT: u16 = 6399;

/// What to do when used memory exceeds `maxmemory` before a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionPolicy {
    NoEviction,
    AllkeysLru,
    AllkeysRandom,
    VolatileLru,
    VolatileRandom,
    VolatileTtl,
}

impl EvictionPolicy {
    pub fn parse(s: &str) -> Option<EvictionPolicy> {
        Some(match s.to_ascii_lowercase().as_str() {
            "noeviction" => EvictionPolicy::NoEviction,
            "allkeys-lru" => EvictionPolicy::AllkeysLru,
            "allkeys-random" => EvictionPolicy::AllkeysRandom,
            "volatile-lru" => EvictionPolicy::VolatileLru,
            "volatile-random" => EvictionPolicy::VolatileRandom,
            "volatile-ttl" => EvictionPolicy::VolatileTtl,
            _ => return None,
        })
    }

    pub fn name(&self) -> &'static str {
        match self {
            EvictionPolicy::NoEviction => "noeviction",
            EvictionPolicy::AllkeysLru => "allkeys-lru",
            EvictionPolicy::AllkeysRandom => "allkeys-random",
            EvictionPolicy::VolatileLru => "volatile-lru",
            EvictionPolicy::VolatileRandom => "volatile-random",
            EvictionPolicy::VolatileTtl => "volatile-ttl",
        }
    }
}

/// "100mb", "2gb", "512kb" or plain bytes (1024-based, like Redis).
pub fn parse_size(s: &str) -> Option<usize> {
    let s = s.trim().to_ascii_lowercase();
    let (num, mult) = if let Some(n) = s.strip_suffix("gb") {
        (n, 1usize << 30)
    } else if let Some(n) = s.strip_suffix("mb") {
        (n, 1 << 20)
    } else if let Some(n) = s.strip_suffix("kb") {
        (n, 1 << 10)
    } else if let Some(n) = s.strip_suffix('b') {
        (n, 1)
    } else {
        (s.as_str(), 1)
    };
    num.trim().parse::<usize>().ok()?.checked_mul(mult)
}

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    /// Directory for persistence files (velox.rdb / velox.aof).
    pub dir: PathBuf,
    pub appendonly: bool,
    /// Worker threads; 0 means one per logical core.
    pub threads: usize,
    /// Memory limit in bytes; 0 = unlimited.
    pub maxmemory: usize,
    pub policy: EvictionPolicy,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            port: DEFAULT_PORT,
            dir: PathBuf::from("."),
            appendonly: false,
            threads: 0,
            maxmemory: 0,
            policy: EvictionPolicy::NoEviction,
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
                "--maxmemory" => {
                    let v = iter.next().ok_or("--maxmemory requires a size")?;
                    cfg.maxmemory =
                        parse_size(&v).ok_or_else(|| format!("--maxmemory: invalid size '{v}'"))?;
                }
                "--maxmemory-policy" => {
                    let v = iter.next().ok_or("--maxmemory-policy requires a policy")?;
                    cfg.policy = EvictionPolicy::parse(&v).ok_or_else(|| {
                        format!(
                            "--maxmemory-policy: unknown policy '{v}' (noeviction, \
                             allkeys-lru, allkeys-random, volatile-lru, volatile-random, \
                             volatile-ttl)"
                        )
                    })?;
                }
                "--help" | "-h" => {
                    return Err(format!(
                        "Usage: velox [port] [--dir <path>] [--appendonly] [--threads <n>]\n\
                         \x20            [--maxmemory <size>] [--maxmemory-policy <policy>]\n\
                         Defaults: port {DEFAULT_PORT}, dir ., appendonly off, threads = cores,\n\
                         \x20         maxmemory 0 (unlimited), policy noeviction"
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
