//! WAL streaming replication (DESIGN r19): a primary's WAL senders stream
//! the log to standbys, which store it byte for byte and replay it.

pub mod attach;
pub mod auth;
pub mod protocol;
pub mod receiver;
pub mod sender;
