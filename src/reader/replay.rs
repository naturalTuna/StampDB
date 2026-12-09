//! Lazy replay of a reader node (DESIGN: writer/reader coordination).
//!
//! [`LazyReplay`] is the page source of the reader's read-only buffer
//! pool. A page that is not in the pool is built when it is fetched: from
//! the record that rebuilds it if the index has one, otherwise from the
//! disk, plus the records the index names after that. A page that is in
//! the pool is kept current by [`LazyReplay::record`], which the thread
//! following the WAL calls for every record: the record is indexed and
//! applied right away to those of its pages the pool holds. So a page
//! seen through the pool is never older than the replay position, and
//! replay itself takes page locks only from that one thread (like
//! PostgreSQL's startup process), never from inside a fetch.
//!
//! The two meet on a page that is being loaded while a record for it
//! arrives. The pool maps the frame before it calls the source, and the
//! record is indexed before it is applied to resident pages: either the
//! load sees the index entry, or the follower sees the frame and waits
//! for the load. Applying a record twice is harmless (the page LSN, or
//! the same full page image).
//!
//! The reader reads the disk while the writer writes it. A page caught
//! in the middle of a write fails its checksum and is read again.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::index::WalIndex;
use super::redo_for_page;
use crate::access::RedoError;
use crate::buffer::{BufferError, BufferPool, BufferTag, PageSource};
use crate::storage::StorageError;
use crate::storage::backend::StorageBackend;
use crate::storage::disk::DiskManager;
use crate::storage::page::{Lsn, page_lsn};
use crate::wal::record::Record;
use crate::wal::{RecordFetcher, TimelineHistory, WalConfig, WalError};

/// How often a page that fails verification is read again, and the pause
/// between the reads: the writer's write of one page is short.
const READ_RETRIES: usize = 50;
const READ_RETRY_PAUSE: Duration = Duration::from_millis(2);

/// Errors of a reader node.
#[derive(Debug, thiserror::Error)]
pub enum ReaderError {
    #[error(transparent)]
    Wal(#[from] WalError),

    #[error(transparent)]
    Buffer(#[from] BufferError),

    #[error(transparent)]
    Redo(#[from] RedoError),

    #[error(transparent)]
    Txn(#[from] crate::txn::TxnError),
}

/// The index of a reader and the means to build pages from it.
#[derive(Debug)]
pub struct LazyReplay {
    disk: DiskManager,
    index: WalIndex,
    records: RecordFetcher,
    /// Pages found on disk newer than the replay position.
    future_reads: AtomicU64,
}

impl LazyReplay {
    /// A reader's replay over the shared storage `backend`, whose WAL
    /// scan starts at `start` (a checkpoint's redo point).
    pub fn new(
        backend: Arc<dyn StorageBackend>,
        cfg: WalConfig,
        history: TimelineHistory,
        start: Lsn,
    ) -> Result<Self, ReaderError> {
        Ok(Self {
            disk: DiskManager::new(backend.clone()),
            index: WalIndex::new(start),
            records: RecordFetcher::new(backend, cfg, history)?,
            future_reads: AtomicU64::new(0),
        })
    }

    pub fn index(&self) -> &WalIndex {
        &self.index
    }

    /// How many pages were read from disk with an LSN past the replay
    /// position at that time. The writer's flush constraint keeps this
    /// at zero for an attached reader; such a page is still usable (it
    /// only shows the reader a later state early).
    pub fn future_reads(&self) -> u64 {
        self.future_reads.load(Ordering::Relaxed)
    }

    /// Takes in the next record of the WAL, stored at `start..end`:
    /// indexes it, applies it to those of its pages that `pool` (the pool
    /// this is the source of) holds, and discards the buffers of the
    /// relations it deletes. Records must come in WAL order, from one
    /// thread.
    ///
    /// A deleted relation's page that a statement has pinned stays (the
    /// replay does not wait for it, unlike PostgreSQL's, which takes the
    /// relation's lock): the statement keeps what it holds, and fails
    /// with [`BufferError::Dropped`] at the next page it asks for. The
    /// file may still be readable then (this process has it open), but
    /// without the records the index has let go of its pages are stale.
    pub fn record(
        &self,
        pool: &BufferPool,
        start: Lsn,
        end: Lsn,
        rec: &Record,
    ) -> Result<(), ReaderError> {
        let dropped = self.index.add(start, end, rec);
        for b in &rec.blocks {
            let tag = BufferTag {
                rel: b.rel,
                blk: b.blk,
            };
            if let Some(r) = pool.apply_if_resident(tag, |page| redo_for_page(tag, rec, end, page))
            {
                r?;
            }
        }
        for rel in dropped {
            pool.discard_relation_buffers(rel);
            self.disk.forget_relation(rel);
        }
        Ok(())
    }

    /// Reads the page from disk, again if it does not verify. A missing
    /// file is a relation the writer has dropped: the reader only reads
    /// relations that exist as of its replay position, so the file went
    /// after that (whether or not the reader has replayed the drop yet).
    fn read_disk(&self, tag: BufferTag, page: &mut [u8]) -> crate::buffer::Result<()> {
        let mut tries = 0;
        loop {
            match self.disk.read_page(tag.rel, tag.blk, page) {
                Err(StorageError::ChecksumMismatch { .. } | StorageError::CorruptPage(_))
                    if tries < READ_RETRIES =>
                {
                    tries += 1;
                    std::thread::sleep(READ_RETRY_PAUSE);
                }
                Err(e) if crate::wal::is_not_found(&e) => {
                    return Err(BufferError::Dropped { rel: tag.rel.0 });
                }
                r => return Ok(r?),
            }
        }
    }
}

fn failed(tag: BufferTag, reason: String) -> BufferError {
    BufferError::Replay {
        rel: tag.rel.0,
        blk: tag.blk.0,
        reason,
    }
}

impl PageSource for LazyReplay {
    fn dropped(&self, rel: crate::storage::backend::RelFileId) -> bool {
        self.index.is_dropped(rel)
    }

    fn load(&self, tag: BufferTag, page: &mut [u8]) -> crate::buffer::Result<()> {
        self.build(tag, page)?;
        // Checked last: a drop indexed while the page was built took the
        // page's records away from under it.
        if self.index.is_dropped(tag.rel) {
            return Err(BufferError::Dropped { rel: tag.rel.0 });
        }
        Ok(())
    }
}

impl LazyReplay {
    /// The page from disk and the records the index names for it.
    fn build(&self, tag: BufferTag, page: &mut [u8]) -> crate::buffer::Result<()> {
        'again: loop {
            let floor = self.index.floor();
            let mut pending = self.index.pending(tag, None);
            if pending.rebuilds {
                page.fill(0);
            } else {
                self.read_disk(tag, page)?;
                // The position is read after the page: replay only moves
                // forward, so a page past it was written ahead of it.
                if page_lsn(page) > self.index.indexed() {
                    self.future_reads.fetch_add(1, Ordering::Relaxed);
                }
                pending = self.index.pending(tag, Some(page_lsn(page)));
                if pending.floor != floor {
                    // A trim ran while the disk was read: the copy may
                    // predate it and lack the trimmed records.
                    continue;
                }
            }
            for lsn in pending.lsns {
                let fetched = self
                    .records
                    .fetch(lsn)
                    .map_err(|e| failed(tag, e.to_string()))?;
                let Some((end, rec)) = fetched else {
                    if self.index.floor() != pending.floor {
                        // Trimmed meanwhile, and the writer removed the
                        // segment: the disk has the record's effect now.
                        continue 'again;
                    }
                    return Err(failed(
                        tag,
                        format!("the WAL record at {lsn} is no longer available"),
                    ));
                };
                redo_for_page(tag, &rec, end, page).map_err(|e| failed(tag, e.to_string()))?;
            }
            return Ok(());
        }
    }
}

/// The flush control of a reader's pool. Nothing is ever dirty there, so
/// it is not consulted; it refuses in case something is.
#[derive(Debug, Default)]
pub struct NeverFlush;

impl crate::buffer::FlushControl for NeverFlush {
    fn may_flush(&self, _tag: BufferTag, _page_lsn: Lsn) -> bool {
        false
    }
}

impl crate::storage::backend::FenceSource for NeverFlush {
    fn fence_token(&self) -> crate::storage::backend::FenceToken {
        // Epoch 0 is no writer's epoch (they start at 1).
        crate::storage::backend::FenceToken::new(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::btree::BTree;
    use crate::access::btree::key::encode_key;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, deform_tuple, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::{FenceToken, FileKey, FixedFence, RelFileId};
    use crate::storage::mem::MemBackend;
    use crate::storage::page::{BlockNumber, PAGE_SIZE};
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::{Engine, WalReader, initdb};
    use std::ops::Bound;

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const IDX: RelFileId = RelFileId(101);

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: 256 * 1024,
        }
    }

    fn desc() -> TupleDesc {
        TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap()
    }

    fn writer() -> (Arc<MemBackend>, Engine) {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let e = Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            512,
        )
        .unwrap();
        e.create_relation(HEAP).unwrap();
        e.create_relation(IDX).unwrap();
        BTree::create(IDX, e.pool().clone()).unwrap();
        (mem, e)
    }

    fn load(e: &Engine, ids: std::ops::Range<i64>) {
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let tree = BTree::open(IDX, e.pool().clone()).unwrap();
        for i in ids {
            let t = form_tuple(
                &desc(),
                &[Value::Int8(i), Value::Text("r".repeat(120))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            let tid = heap.insert(&t).unwrap();
            let mut k = Vec::new();
            encode_key(&[DataType::Int8], &[Value::Int8(i)], &mut k).unwrap();
            tree.insert(&k, tid).unwrap();
        }
        e.wal().flush_all();
    }

    /// A reader on the writer's storage: its pool and the WAL it follows.
    struct TestReader {
        replay: Arc<LazyReplay>,
        pool: Arc<BufferPool>,
        rd: WalReader,
    }

    impl TestReader {
        fn new(mem: &Arc<MemBackend>, redo: Lsn, frames: usize) -> Self {
            let replay = Arc::new(
                LazyReplay::new(mem.clone(), cfg(), TimelineHistory::root(1), redo).unwrap(),
            );
            let pool = BufferPool::new(
                frames,
                Arc::new(DiskManager::new(mem.clone())),
                Arc::new(NeverFlush),
            )
            .unwrap()
            .with_source(replay.clone());
            Self {
                replay,
                pool: Arc::new(pool),
                rd: WalReader::new(mem.clone(), cfg(), redo, None).unwrap(),
            }
        }

        /// Follows the WAL written since the last call.
        fn follow(&mut self) -> usize {
            self.rd.refresh(Lsn(u64::MAX)).unwrap();
            let mut n = 0;
            while let Some((start, end, d)) = self.rd.next_record().unwrap() {
                self.replay
                    .record(&self.pool, start, end, &d.record)
                    .unwrap();
                n += 1;
            }
            n
        }

        /// The ids found by an index scan with a heap fetch each, and by
        /// a heap scan: the access methods run on the reader's pool.
        fn ids(&self) -> (Vec<i64>, usize) {
            let heap = HeapFile::open(HEAP, self.pool.clone()).unwrap();
            let tree = BTree::open(IDX, self.pool.clone()).unwrap();
            let by_index = tree
                .scan(Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .map(|e| {
                    let (_, tid) = e.unwrap();
                    let row = heap.fetch(tid).unwrap().expect("index points at a row");
                    match deform_tuple(&desc(), &row).unwrap()[0] {
                        Value::Int8(i) => i,
                        _ => panic!("bad row"),
                    }
                })
                .collect();
            (by_index, heap.scan().unwrap().count())
        }
    }

    /// The page without its checksum field (stamped only on the way to
    /// disk).
    fn masked(page: &[u8]) -> Vec<u8> {
        let mut p = page.to_vec();
        p[8..12].fill(0);
        p
    }

    fn assert_same_pages(e: &Engine, r: &TestReader) {
        for t in r.replay.index().tags() {
            let ours = masked(&r.pool.fetch(t).unwrap().read());
            let theirs = masked(&e.pool().fetch(t).unwrap().read());
            assert!(ours == theirs, "page {t:?} differs from the writer's");
        }
    }

    #[test]
    fn a_reader_pool_serves_the_writers_state_without_writing() {
        let (mem, e) = writer();
        load(&e, 0..300);
        let redo = e.checkpoint().unwrap();
        // A small pool: pages are evicted and built again.
        let mut r = TestReader::new(&mem, redo, 16);
        assert_eq!(r.ids(), ((0..300).collect(), 300));

        let writes = mem.writes();
        for upto in [500, 800, 1200] {
            load(&e, r.ids().1 as i64..upto);
            assert!(r.follow() > 0);
            // Not on disk yet (no checkpoint since): from the WAL alone.
            assert_eq!(r.ids(), ((0..upto).collect(), upto as usize));
            assert_same_pages(&e, &r);
        }
        // Only the writer's WAL flushes went to the storage.
        let wal_only = mem.writes();
        assert_eq!(r.ids().1, 1200);
        assert_same_pages(&e, &r);
        assert_eq!(mem.writes(), wal_only);
        assert!(wal_only > writes);
        assert!(r.pool.read_only());
    }

    #[test]
    fn resident_pages_follow_the_wal() {
        let (mem, e) = writer();
        load(&e, 0..50);
        let redo = e.checkpoint().unwrap();
        // Large enough to keep every page.
        let mut r = TestReader::new(&mem, redo, 256);
        assert_eq!(r.ids().1, 50);
        let last = BufferTag {
            rel: HEAP,
            blk: BlockNumber(e.pool().nblocks(HEAP).unwrap() - 1),
        };
        let before = page_lsn(&r.pool.fetch(last).unwrap().read());

        load(&e, 50..60);
        let reads = mem.reads();
        r.follow();
        // The page the reader held was replayed in place, without a
        // fetch.
        let lsn = r.pool.apply_if_resident(last, |p| page_lsn(p)).unwrap();
        assert!(lsn > before);
        assert_eq!(lsn, page_lsn(&e.pool().fetch(last).unwrap().read()));
        assert_same_pages(&e, &r);
        assert_eq!(r.ids().1, 60);
        // Nothing but WAL was read for it: every data page was resident.
        let wal_reads = mem.reads() - reads;
        r.follow();
        assert_eq!(r.ids().1, 60);
        assert!(mem.reads() - reads <= wal_reads + 1);
    }

    #[test]
    fn marking_dirty_or_extending_does_nothing_on_a_reader() {
        let (mem, e) = writer();
        load(&e, 0..10);
        let redo = e.checkpoint().unwrap();
        let r = TestReader::new(&mem, redo, 8);
        let tag = BufferTag {
            rel: HEAP,
            blk: BlockNumber(0),
        };
        let pin = r.pool.fetch(tag).unwrap();
        let mut page = pin.write();
        page.mark_dirty();
        page.mark_dirty_hint();
        drop(page);
        assert_eq!(r.pool.is_dirty(tag), Some(false));
        assert!(matches!(r.pool.extend(HEAP), Err(BufferError::ReadOnly)));
        assert_eq!(r.pool.flush_all().unwrap().written, 0);
    }

    #[test]
    fn a_page_caught_mid_write_is_read_again() {
        let (mem, e) = writer();
        load(&e, 0..10);
        let redo = e.checkpoint().unwrap();
        let r = TestReader::new(&mem, redo, 8);
        let tag = BufferTag {
            rel: HEAP,
            blk: BlockNumber(0),
        };
        // Half of a write: the bytes on disk do not match the checksum
        // until the writer is done.
        let key = FileKey::Relation(HEAP);
        let good = mem.raw(key, 0, PAGE_SIZE);
        mem.overwrite(key, PAGE_SIZE / 2, &[0xAB; 64]);
        let finish = {
            let (mem, good) = (mem.clone(), good.clone());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(10));
                mem.overwrite(key, 0, &good);
            })
        };
        assert_eq!(&r.pool.fetch(tag).unwrap().read()[..], &good[..]);
        finish.join().unwrap();

        // A page that stays bad is an error, not a wrong answer.
        let tag = BufferTag {
            rel: IDX,
            blk: BlockNumber(0),
        };
        mem.overwrite(FileKey::Relation(IDX), PAGE_SIZE / 2, &[0xAB; 64]);
        assert!(matches!(
            r.pool.fetch(tag),
            Err(BufferError::Storage(StorageError::ChecksumMismatch { .. }))
        ));
    }

    #[test]
    fn a_record_removed_from_the_wal_fails_the_load() {
        let (mem, e) = writer();
        load(&e, 0..10);
        let redo = e.checkpoint().unwrap();
        let mut r = TestReader::new(&mem, redo, 8);
        load(&e, 10..20);
        r.follow();
        // The writer checkpoints and removes the segment while the
        // reader still needs it (it held nothing).
        let tag = r.replay.index().tags()[0];
        let seg = FileKey::Wal {
            timeline: 1,
            segno: redo.0 / cfg().segment_size,
        };
        mem.remove(seg, FENCE).unwrap();
        assert!(matches!(r.pool.fetch(tag), Err(BufferError::Replay { .. })));
    }
}
