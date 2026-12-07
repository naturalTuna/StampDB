//! Cluster coordination in ha mode (DESIGN r25): the writer lease and the
//! check before every write to storage (fencing), failpoints for tests,
//! and the witness that grants leases and decides automatic failover.

pub mod client;
pub mod failpoint;
pub mod fence;
pub mod node;
pub mod witness;

pub use client::{ClientError, Heartbeat, Renewal, WitnessClient};
pub use fence::{FenceError, FencedBackend, Lease, LeaseFlush};
pub use node::{LeaseKeeper, NodeError};
pub use witness::{Witness, WitnessConfig};
