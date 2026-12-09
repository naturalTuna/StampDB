//! Reader node of the shared-storage (ha) installation: a process that
//! serves reads from the writer's data directory without ever writing to
//! it (DESIGN: writer/reader coordination, PolarDB for PostgreSQL's way).
//!
//! A reader does not replay WAL eagerly. It records, per page, where in
//! the WAL the page was changed ([`WalIndex`]). A page it does not hold
//! is built when it is used: the disk copy plus the records the index
//! names for it. A page it holds in its buffer pool is replayed as the
//! records arrive ([`LazyReplay`]). Pages are never written back.

pub mod index;
pub mod node;
pub mod replay;
pub mod xids;

pub use index::{Pending, WalIndex};
pub use node::{NotServing, Reader};
pub use replay::{LazyReplay, NeverFlush, ReaderError};
pub use xids::{Known, KnownXids, ReaderTxnManager};

use crate::access::{RedoError, redo_page};
use crate::buffer::BufferTag;
use crate::storage::page::Lsn;
use crate::wal::record::Record;

/// Applies to `page`, the contents of `tag`, what `rec` (a record ending
/// at `end`) did to that page; the record's other pages are left to
/// their own replay. Returns whether the page changed.
pub fn redo_for_page(
    tag: BufferTag,
    rec: &Record,
    end: Lsn,
    page: &mut [u8],
) -> Result<bool, RedoError> {
    let mut changed = false;
    for (idx, b) in rec.blocks.iter().enumerate() {
        if b.rel == tag.rel && b.blk == tag.blk {
            changed |= redo_page(rec, idx, end, page)?;
        }
    }
    Ok(changed)
}
