//! Reader node of the shared-storage (ha) installation: a process that
//! serves reads from the writer's data directory without ever writing to
//! it (DESIGN: writer/reader coordination, PolarDB for PostgreSQL's way).
//!
//! A reader does not replay WAL eagerly. It records, per page, where in
//! the WAL the page was changed ([`WalIndex`]), and brings a page up to
//! date only when the page is used: the copy it has (from disk, or
//! already in its buffer pool) plus the records the index names for it
//! ([`redo_for_page`]). Pages it has caught up are never written back.

pub mod index;

pub use index::{Pending, WalIndex};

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
