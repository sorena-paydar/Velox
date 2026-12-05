//! Velox: a multi-threaded, Redis-compatible key-value store.
//!
//! The crate is a library plus a thin binary so integration tests can embed
//! a full server in-process.

pub mod alloc;
pub mod cmd;
pub mod config;
pub mod evict;
pub mod persist;
pub mod resp;
pub mod server;
pub mod store;
pub mod tls;

/// Every heap byte in the process is counted (Redis-zmalloc style), which is
/// what `maxmemory` and INFO's used_memory are measured against.
#[global_allocator]
static GLOBAL: alloc::CountingAlloc = alloc::CountingAlloc;
