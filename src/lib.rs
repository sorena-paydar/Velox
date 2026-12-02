//! Velox: a multi-threaded, Redis-compatible key-value store.
//!
//! The crate is a library plus a thin binary so integration tests can embed
//! a full server in-process.

pub mod cmd;
pub mod config;
pub mod persist;
pub mod resp;
pub mod server;
pub mod store;
