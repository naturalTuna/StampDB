//! Cluster coordination in ha mode (DESIGN r25): the writer lease and the
//! check before every write to storage (fencing), failpoints for tests,
//! and the witness that grants leases and decides automatic failover.

pub mod failpoint;
pub mod fence;

pub use fence::{FenceError, FencedBackend, Lease};
