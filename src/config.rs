//! Startup configuration, parsed from the command line.
//!
//! ```text
//! velox [port] [--bind <addr>] [--dir <path>] [--appendonly] [--threads <n>]
//!       [--maxmemory <size>] [--maxmemory-policy <policy>]
//!       [--requirepass <password>] [--protected-mode yes|no]
//!       [--tls-cert <pem>] [--tls-key <pem>]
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
    /// Address to listen on. Loopback by default: exposing the server is an
    /// explicit decision, not an accident.
    pub bind: String,
    /// Directory for persistence files (velox.rdb / velox.aof).
    pub dir: PathBuf,
    pub appendonly: bool,
    /// Worker threads; 0 means one per logical core.
    pub threads: usize,
    /// Memory limit in bytes; 0 = unlimited.
    pub maxmemory: usize,
    pub policy: EvictionPolicy,
    /// When set, every connection must AUTH before any other command.
    pub requirepass: Option<String>,
    /// Refuse to start when reachable from other hosts without a password.
    pub protected_mode: bool,
    /// Serve TLS instead of plaintext when both are set (PEM files).
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            port: DEFAULT_PORT,
            bind: "127.0.0.1".into(),
            dir: PathBuf::from("."),
            appendonly: false,
            threads: 0,
            maxmemory: 0,
            policy: EvictionPolicy::NoEviction,
            requirepass: None,
            protected_mode: true,
            tls_cert: None,
            tls_key: None,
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
                "--bind" => {
                    cfg.bind = iter.next().ok_or("--bind requires an address")?;
                }
                "--dir" => {
                    let v = iter.next().ok_or("--dir requires a path")?;
                    cfg.dir = PathBuf::from(v);
                }
                "--requirepass" => {
                    let v = iter.next().ok_or("--requirepass requires a password")?;
                    if v.is_empty() {
                        return Err("--requirepass: password must not be empty".into());
                    }
                    cfg.requirepass = Some(v);
                }
                "--protected-mode" => {
                    let v = iter.next().ok_or("--protected-mode requires yes|no")?;
                    cfg.protected_mode = match v.to_ascii_lowercase().as_str() {
                        "yes" => true,
                        "no" => false,
                        _ => {
                            return Err(format!("--protected-mode: expected yes or no, got '{v}'"))
                        }
                    };
                }
                "--tls-cert" => {
                    let v = iter.next().ok_or("--tls-cert requires a PEM file path")?;
                    cfg.tls_cert = Some(PathBuf::from(v));
                }
                "--tls-key" => {
                    let v = iter.next().ok_or("--tls-key requires a PEM file path")?;
                    cfg.tls_key = Some(PathBuf::from(v));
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
                        "Usage: velox [port] [--bind <addr>] [--dir <path>] [--appendonly]\n\
                         \x20            [--threads <n>] [--maxmemory <size>] [--maxmemory-policy <policy>]\n\
                         \x20            [--requirepass <password>] [--protected-mode yes|no]\n\
                         \x20            [--tls-cert <pem>] [--tls-key <pem>]\n\
                         Defaults: port {DEFAULT_PORT}, bind 127.0.0.1, dir ., appendonly off,\n\
                         \x20         threads = cores, maxmemory 0 (unlimited), policy noeviction,\n\
                         \x20         no password, protected-mode yes, no TLS"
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
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reject configurations that are unsafe or inconsistent before binding
    /// a socket. The protected-mode rule is the one Redis learned the hard
    /// way: a passwordless server reachable from other hosts is an incident,
    /// not a configuration.
    pub fn validate(&self) -> Result<(), String> {
        let loopback = matches!(self.bind.as_str(), "127.0.0.1" | "::1" | "localhost");
        if self.protected_mode && !loopback && self.requirepass.is_none() {
            return Err(format!(
                "refusing to listen on {}: binding a non-loopback address without a \
                 password exposes the full keyspace to anyone who can reach the port.\n\
                 Set --requirepass <password>, keep the default --bind 127.0.0.1, or \
                 explicitly opt out with --protected-mode no.",
                self.bind
            ));
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err("TLS needs both --tls-cert and --tls-key".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Config, String> {
        Config::from_args(args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn protected_mode_blocks_public_passwordless_bind() {
        assert!(parse(&["--bind", "0.0.0.0"]).is_err());
        // Loopback, a password, or an explicit opt-out each make it legal.
        assert!(parse(&[]).is_ok());
        assert!(parse(&["--bind", "0.0.0.0", "--requirepass", "pw"]).is_ok());
        assert!(parse(&["--bind", "0.0.0.0", "--protected-mode", "no"]).is_ok());
    }

    #[test]
    fn tls_flags_must_come_in_pairs() {
        assert!(parse(&["--tls-cert", "c.pem"]).is_err());
        assert!(parse(&["--tls-key", "k.pem"]).is_err());
        assert!(parse(&["--tls-cert", "c.pem", "--tls-key", "k.pem"]).is_ok());
    }

    #[test]
    fn empty_password_is_rejected() {
        assert!(parse(&["--requirepass", ""]).is_err());
    }
}
