//! Access methods: heap tuples and files, B+Tree indexes.

pub mod btree;
pub mod heap;
pub mod tuple;
pub mod visibility;

use crate::storage::page::{Lsn, page_lsn, set_page_lsn};
use crate::wal::record::{Record, RmgrId};

/// Errors from applying a WAL record during recovery.
#[derive(Debug, thiserror::Error)]
pub enum RedoError {
    #[error(transparent)]
    Heap(#[from] heap::HeapError),

    #[error(transparent)]
    BTree(#[from] btree::BTreeError),

    #[error(transparent)]
    Clog(#[from] crate::txn::clog::ClogError),

    #[error("record of rmgr {0:?} has no page redo")]
    NoPageRedo(RmgrId),
}

/// Applies block `idx` of `rec` (which carries no image for it) to `page`,
/// dispatching on the resource manager.
pub fn redo_block(rec: &Record, idx: usize, page: &mut [u8]) -> Result<(), RedoError> {
    let block = rec.blocks.get(idx).ok_or(RedoError::NoPageRedo(rec.rmgr))?;
    match rec.rmgr {
        RmgrId::Heap => Ok(heap::redo(rec.info, idx, block, page)?),
        RmgrId::Btree => Ok(btree::redo(rec, idx, page)?),
        RmgrId::Xact => Ok(crate::txn::clog::redo(rec, page)?),
        RmgrId::Xlog | RmgrId::Smgr => Err(RedoError::NoPageRedo(rec.rmgr)),
    }
}

/// Replays block `idx` of `rec`, a record that ends at `end`, on `page`:
/// restores the full page image if the record has one, otherwise applies
/// the change unless the page already has it (its LSN is at or past
/// `end`). Sets the page LSN to `end`. Returns whether the page changed.
///
/// Startup recovery, a standby and a reader node's lazy replay all go
/// through here (DESIGN: readers and standbys share the replay code).
pub fn redo_page(rec: &Record, idx: usize, end: Lsn, page: &mut [u8]) -> Result<bool, RedoError> {
    let block = rec.blocks.get(idx).ok_or(RedoError::NoPageRedo(rec.rmgr))?;
    if let Some(img) = &block.image {
        page.copy_from_slice(img);
    } else if block.will_init || page_lsn(page) < end {
        redo_block(rec, idx, page)?;
    } else {
        return Ok(false);
    }
    set_page_lsn(page, end);
    Ok(true)
}
