//! Buffer pool core: frames, mapping table, pin/unpin, page loading,
//! clock-sweep replacement, and the flush path.
//!
//! Frames that have never held a page (or lost it after a failed read) are
//! kept on a free list. When it is empty, clock-sweep picks a victim: an
//! unpinned frame whose usage count has decayed to zero.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::{Condvar, Mutex, RwLock};

use super::control::FlushControl;
use super::guard::PinGuard;
use super::{BufferError, Result};
use crate::storage::AlignedBuf;
use crate::storage::backend::RelFileId;
use crate::storage::disk::DiskManager;
use crate::storage::page::{BlockNumber, PAGE_SIZE, page_lsn};
use crate::wal::Wal;

/// Number of mapping table partitions (PostgreSQL uses 128).
pub const NUM_PARTITIONS: usize = 16;

/// Upper bound of a frame's usage count (PostgreSQL's BM_MAX_USAGE_COUNT).
pub const MAX_USAGE_COUNT: u8 = 5;

/// Identity of a page: relation file and block number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BufferTag {
    pub rel: RelFileId,
    pub blk: BlockNumber,
}

/// Result of a flush request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushOutcome {
    /// The page was written.
    Written,
    /// Nothing to write (clean or not resident).
    Clean,
    /// [`FlushControl::may_flush`] refused; the page stays dirty.
    Deferred,
}

/// Counts from a bulk flush.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlushStats {
    /// Pages written.
    pub written: usize,
    /// Dirty pages that [`FlushControl::may_flush`] refused.
    pub deferred: usize,
}

/// How a newly mapped frame gets its contents.
#[derive(Debug, Clone, Copy)]
enum Fill {
    /// Read the page from disk (and verify it).
    Read,
    /// Zero-fill; the block was just appended as an all-zero page.
    Zero,
}

/// Index of a frame in the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FrameId(usize);

/// Per-frame bookkeeping, protected by the frame header lock.
#[derive(Debug, Default)]
pub(super) struct FrameHeader {
    /// Page held by the frame; `None` while free.
    tag: Option<BufferTag>,
    pin_count: u32,
    usage_count: u8,
    /// Modified since last written.
    pub(super) dirty: bool,
    /// Page bytes are loaded and usable.
    valid: bool,
    /// A thread is reading the page in; others wait on `io_done`.
    io_in_progress: bool,
}

/// One buffer slot.
#[derive(Debug)]
pub(super) struct Frame {
    pub(super) content: RwLock<AlignedBuf>,
    pub(super) hdr: Mutex<FrameHeader>,
    io_done: Condvar,
}

/// Outcome of trying to map a new tag onto a pinned frame.
enum Replace {
    Installed,
    /// The new tag was mapped by another thread meanwhile.
    AlreadyPresent,
    /// The victim was pinned or dirtied again meanwhile.
    VictimBusy,
}

type Partition = HashMap<BufferTag, FrameId>;

/// Fixed-size cache of pages over a [`DiskManager`].
#[derive(Debug)]
pub struct BufferPool {
    frames: Box<[Frame]>,
    table: [RwLock<Partition>; NUM_PARTITIONS],
    free_list: Mutex<Vec<FrameId>>,
    clock_hand: AtomicUsize,
    disk: Arc<DiskManager>,
    control: Arc<dyn FlushControl>,
    /// WAL to flush before writing a page (WAL-before-data); `None` for
    /// unlogged use (tests of the pool itself).
    wal: Option<Arc<Wal>>,
    /// Free space of heap blocks (advisory, in memory).
    fsm: super::fsm::FreeSpaceMap,
    /// A read-only pool's pages come from here instead of the disk.
    source: Option<Arc<dyn super::PageSource>>,
}

impl BufferPool {
    /// Allocates a pool of `nframes` pages.
    pub fn new(
        nframes: usize,
        disk: Arc<DiskManager>,
        control: Arc<dyn FlushControl>,
    ) -> Result<Self> {
        if nframes == 0 {
            return Err(BufferError::InvalidPoolSize);
        }
        let frames = (0..nframes)
            .map(|_| {
                Ok(Frame {
                    content: RwLock::new(AlignedBuf::new(PAGE_SIZE)?),
                    hdr: Mutex::new(FrameHeader::default()),
                    io_done: Condvar::new(),
                })
            })
            .collect::<Result<Box<[Frame]>>>()?;
        // Pop order: frame 0 first.
        let free_list = (0..nframes).rev().map(FrameId).collect();
        Ok(Self {
            frames,
            table: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            free_list: Mutex::new(free_list),
            clock_hand: AtomicUsize::new(0),
            disk,
            control,
            wal: None,
            fsm: super::fsm::FreeSpaceMap::default(),
            source: None,
        })
    }

    /// Makes the pool read-only (a reader node's): pages are loaded from
    /// `source`, marking a page dirty does nothing, and nothing is ever
    /// written. Changes made to a page in memory (replay by
    /// [`BufferPool::apply_if_resident`], hint bits) last until the page
    /// is evicted.
    pub fn with_source(mut self, source: Arc<dyn super::PageSource>) -> Self {
        self.source = Some(source);
        self
    }

    /// Whether the pool never writes (see [`BufferPool::with_source`]).
    pub fn read_only(&self) -> bool {
        self.source.is_some()
    }

    /// Runs `f` on the page `tag` under its exclusive content lock if the
    /// page is resident (waiting for a load in progress); `None` if it is
    /// not. The page is not marked dirty.
    ///
    /// A reader node replays a record on the pages it holds this way; the
    /// pages it does not hold are replayed when they are loaded. The
    /// caller must hold no content lock.
    pub fn apply_if_resident<T>(
        &self,
        tag: BufferTag,
        f: impl FnOnce(&mut [u8]) -> T,
    ) -> Option<T> {
        let fid = self.pin_resident(tag, false)?;
        let out = self.wait_until_loaded(fid, tag).then(|| {
            let mut page = self.frame(fid).content.write();
            f(&mut page)
        });
        self.unpin(fid);
        out
    }

    /// Attaches the WAL: pages are written only after the WAL is flushed up
    /// to their LSN, and modifications are expected to be logged.
    pub fn with_wal(mut self, wal: Arc<Wal>) -> Self {
        self.wal = Some(wal);
        self
    }

    /// Current fencing token (from the flush control).
    pub fn fence_token(&self) -> crate::storage::backend::FenceToken {
        self.control.fence_token()
    }

    /// Free space map shared by everyone using this pool.
    pub fn fsm(&self) -> &super::fsm::FreeSpaceMap {
        &self.fsm
    }

    /// The attached WAL, if any.
    pub fn wal(&self) -> Option<&Arc<Wal>> {
        self.wal.as_ref()
    }

    /// Number of frames.
    pub fn capacity(&self) -> usize {
        self.frames.len()
    }

    /// Pins the page `tag`, reading it from disk if it is not resident.
    pub fn fetch(&self, tag: BufferTag) -> Result<PinGuard<'_>> {
        self.pin_or_load(tag, Fill::Read)
    }

    /// Pins `tag` without reading it from disk if it is not resident (the
    /// frame is zero-filled). For recovery of blocks whose WAL record
    /// rebuilds the whole page (full image or will-init), so a torn page on
    /// disk is never read (PostgreSQL's `RBM_ZERO_AND_LOCK`).
    pub fn fetch_for_overwrite(&self, tag: BufferTag) -> Result<PinGuard<'_>> {
        self.pin_or_load(tag, Fill::Zero)
    }

    /// Appends a new block to `rel` and returns it pinned.
    ///
    /// The block is written to disk as an all-zero page and the frame is
    /// zero-filled without reading it back (PostgreSQL's
    /// `ExtendBufferedRel`). The caller initializes the page and marks it
    /// dirty.
    pub fn extend(&self, rel: RelFileId) -> Result<(BlockNumber, PinGuard<'_>)> {
        if self.read_only() {
            return Err(BufferError::ReadOnly);
        }
        let blk = self.disk.extend(rel, self.control.fence_token())?;
        let pin = self.pin_or_load(BufferTag { rel, blk }, Fill::Zero)?;
        Ok((blk, pin))
    }

    /// Writes every dirty page of `rel` and syncs the file.
    ///
    /// Deferred pages are counted and stay dirty; the sync covers only what
    /// was written.
    pub fn flush_relation(&self, rel: RelFileId) -> Result<FlushStats> {
        let (stats, _) = self.flush_matching(|t| t.rel == rel)?;
        self.disk.sync_relation(rel)?;
        Ok(stats)
    }

    /// Writes every dirty page in the pool and syncs the files written to.
    pub fn flush_all(&self) -> Result<FlushStats> {
        let stats = self.write_all()?;
        self.disk.sync_pending()?;
        Ok(stats)
    }

    /// Writes every dirty page without syncing (a checkpoint syncs
    /// separately, so it can treat a sync failure as fatal).
    pub fn write_all(&self) -> Result<FlushStats> {
        Ok(self.flush_matching(|_| true)?.0)
    }

    /// One background writer round: starting at the clock hand, writes up
    /// to `max` dirty pages that are unpinned and have a usage count of
    /// zero, i.e. the next replacement victims (PostgreSQL's bgwriter LRU
    /// scan). Returns how many pages were written.
    pub fn bgwriter_pass(&self, max: usize) -> Result<usize> {
        let n = self.frames.len();
        let start = self.clock_hand.load(Ordering::Relaxed);
        let mut written = 0;
        for k in 0..n {
            if written >= max {
                break;
            }
            let fid = FrameId((start + k) % n);
            {
                let mut h = self.frame(fid).hdr.lock();
                if h.pin_count > 0 || !h.valid || !h.dirty || h.usage_count > 0 || h.tag.is_none() {
                    continue;
                }
                h.pin_count += 1;
            }
            let res = self.flush_frame(fid);
            self.unpin(fid);
            if res? == FlushOutcome::Written {
                written += 1;
            }
        }
        Ok(written)
    }

    /// Syncs every relation written since its last sync.
    pub fn sync_pending(&self) -> Result<()> {
        Ok(self.disk.sync_pending()?)
    }

    /// Drops a relation for good: discards its buffers, deletes its file
    /// (a missing file is fine), and forgets its free space.
    pub fn remove_relation(&self, rel: RelFileId) -> Result<()> {
        self.drop_relation_buffers(rel)?;
        match self.disk.remove_relation(rel, self.fence_token()) {
            Ok(()) => {}
            Err(crate::storage::StorageError::FileIo { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.fsm.forget(rel);
        Ok(())
    }

    /// Discards all buffers of `rel` without writing them (for DROP TABLE;
    /// PostgreSQL's `DropRelationBuffers`).
    ///
    /// The caller must ensure nobody else uses the relation. A pinned buffer
    /// is an error; buffers dropped before it stay dropped.
    pub fn drop_relation_buffers(&self, rel: RelFileId) -> Result<()> {
        self.drop_buffers(rel, false).map(|_| ())
    }

    /// Discards the buffers of `rel` that nobody has pinned and returns
    /// how many pinned ones were left. For a reader node replaying a
    /// relation's deletion while its statements still look at the pages:
    /// those keep what they hold, a page left behind is as the relation
    /// was when it was dropped, and it goes like any unused page later
    /// (relation file ids are not reused).
    pub fn discard_relation_buffers(&self, rel: RelFileId) -> usize {
        // Only a pinned buffer is an error, and those are skipped.
        self.drop_buffers(rel, true).unwrap_or(0)
    }

    fn drop_buffers(&self, rel: RelFileId, skip_pinned: bool) -> Result<usize> {
        let mut left = 0;
        for i in 0..self.frames.len() {
            let fid = FrameId(i);
            let tag = match self.frame(fid).hdr.lock().tag {
                Some(t) if t.rel == rel => t,
                _ => continue,
            };
            let mut part = self.partition(tag).write();
            let mut h = self.frame(fid).hdr.lock();
            if h.tag != Some(tag) {
                continue; // evicted meanwhile
            }
            if h.pin_count > 0 {
                if skip_pinned {
                    left += 1;
                    continue;
                }
                return Err(BufferError::Pinned {
                    rel: tag.rel.0,
                    blk: tag.blk.0,
                });
            }
            part.remove(&tag);
            *h = FrameHeader::default();
            drop(h);
            drop(part);
            self.free_list.lock().push(fid);
        }
        Ok(left)
    }

    fn pin_or_load(&self, tag: BufferTag, fill: Fill) -> Result<PinGuard<'_>> {
        loop {
            if let Some(fid) = self.pin_resident(tag, true) {
                if self.wait_until_loaded(fid, tag) {
                    return Ok(PinGuard::new(self, fid, tag));
                }
                // The loader failed; retry from scratch.
                self.unpin(fid);
                continue;
            }

            let (fid, old) = self.get_victim()?;
            match self.replace(fid, old, tag) {
                Replace::Installed => {}
                Replace::AlreadyPresent | Replace::VictimBusy => {
                    self.unpin(fid);
                    continue;
                }
            }
            self.load(tag, fid, fill)?;
            return Ok(PinGuard::new(self, fid, tag));
        }
    }

    /// Writes the page if it is resident and dirty. Not durable until the
    /// relation is synced.
    ///
    /// Must not be called while this thread holds the page's content lock.
    pub fn flush_page(&self, tag: BufferTag) -> Result<FlushOutcome> {
        let Some(fid) = self.pin_resident(tag, false) else {
            return Ok(FlushOutcome::Clean);
        };
        let res = self.flush_frame(fid);
        self.unpin(fid);
        res
    }

    /// Number of blocks in `rel` on disk (extended blocks included).
    ///
    /// In a read-only pool a relation that the source has seen dropped,
    /// or whose file is missing, is [`BufferError::Dropped`]: the reader
    /// knows the relation from WAL it has replayed, so the writer
    /// deleted the file after that.
    pub fn nblocks(&self, rel: RelFileId) -> Result<u32> {
        let n = self.disk.nblocks(rel);
        let Some(source) = &self.source else {
            return Ok(n?);
        };
        match n {
            Ok(n) if !source.dropped(rel) => Ok(n),
            Err(e) if !crate::wal::is_not_found(&e) => Err(e.into()),
            _ => Err(BufferError::Dropped { rel: rel.0 }),
        }
    }

    /// Pin count of a resident page (diagnostics and tests).
    pub fn pin_count(&self, tag: BufferTag) -> Option<u32> {
        self.with_resident_header(tag, |h| h.pin_count)
    }

    /// Dirty flag of a resident page (diagnostics and tests).
    pub fn is_dirty(&self, tag: BufferTag) -> Option<bool> {
        self.with_resident_header(tag, |h| h.dirty)
    }

    pub(super) fn frame(&self, fid: FrameId) -> &Frame {
        &self.frames[fid.0]
    }

    /// Releases one pin. A frame that holds no page goes back to the free
    /// list when its last pin is released.
    pub(super) fn unpin(&self, fid: FrameId) {
        let mut h = self.frame(fid).hdr.lock();
        debug_assert!(h.pin_count > 0, "unpin of an unpinned frame");
        h.pin_count = h.pin_count.saturating_sub(1);
        let reusable = h.pin_count == 0 && h.tag.is_none();
        drop(h);
        if reusable {
            self.free_list.lock().push(fid);
        }
    }

    fn partition_index(&self, tag: BufferTag) -> usize {
        let mut hasher = DefaultHasher::new();
        tag.hash(&mut hasher);
        (hasher.finish() as usize) % NUM_PARTITIONS
    }

    fn partition(&self, tag: BufferTag) -> &RwLock<Partition> {
        &self.table[self.partition_index(tag)]
    }

    /// If `tag` is mapped, pins its frame (bumping the usage count if
    /// `touch`). The partition lock is held while pinning so the frame
    /// cannot be remapped in between.
    fn pin_resident(&self, tag: BufferTag, touch: bool) -> Option<FrameId> {
        let part = self.partition(tag).read();
        let fid = *part.get(&tag)?;
        let mut h = self.frame(fid).hdr.lock();
        h.pin_count += 1;
        if touch {
            h.usage_count = (h.usage_count + 1).min(MAX_USAGE_COUNT);
        }
        Some(fid)
    }

    /// Waits for an in-progress read of a pinned frame. Returns whether the
    /// frame now validly holds `tag`.
    fn wait_until_loaded(&self, fid: FrameId, tag: BufferTag) -> bool {
        let frame = self.frame(fid);
        let mut h = frame.hdr.lock();
        while h.io_in_progress {
            frame.io_done.wait(&mut h);
        }
        h.valid && h.tag == Some(tag)
    }

    /// Returns a pinned frame that can take a new page, along with the tag
    /// it currently holds (`None` for a free frame). A dirty victim has been
    /// written back already.
    fn get_victim(&self) -> Result<(FrameId, Option<BufferTag>)> {
        if let Some(fid) = self.pop_free() {
            return Ok((fid, None));
        }

        // Clock-sweep with PostgreSQL's StrategyGetBuffer give-up rule:
        // Exhausted after `n` consecutive frames that cannot be used
        // (pinned, being read, on the free list, or flush deferred).
        // Decrementing a usage count is progress and resets the counter.
        //
        // The hand is shared by all sweepers, so a pool only slightly larger
        // than the number of concurrent pins can report Exhausted while an
        // unpinned frame exists. The pool must be sized well above the
        // maximum number of concurrent pins, as in PostgreSQL.
        let n = self.frames.len();
        let mut tries = n;
        loop {
            let fid = FrameId(self.clock_hand.fetch_add(1, Ordering::Relaxed) % n);
            let mut h = self.frame(fid).hdr.lock();
            // Untagged unpinned frames are on the free list; leave them there.
            if h.pin_count > 0 || h.io_in_progress || h.tag.is_none() {
                drop(h);
                tries -= 1;
                if tries == 0 {
                    return Err(BufferError::Exhausted);
                }
                continue;
            }
            if h.usage_count > 0 {
                h.usage_count -= 1;
                tries = n;
                continue;
            }
            h.pin_count = 1;
            let (tag, dirty) = (h.tag, h.dirty);
            drop(h);

            if dirty {
                match self.flush_frame(fid) {
                    Ok(FlushOutcome::Written | FlushOutcome::Clean) => {}
                    Ok(FlushOutcome::Deferred) if self.wait_for_readers(fid)? => {}
                    Ok(FlushOutcome::Deferred) => {
                        // Deferred by the flush control itself.
                        self.unpin(fid);
                        tries -= 1;
                        if tries == 0 {
                            return Err(BufferError::Exhausted);
                        }
                        continue;
                    }
                    Err(e) => {
                        self.unpin(fid);
                        return Err(e);
                    }
                }
            }
            return Ok((fid, tag));
        }
    }

    /// A victim's write was deferred: if readers on the shared storage
    /// hold it back, waits for them (those that stay behind are
    /// excluded, so the wait is bounded) and writes the page. Returns
    /// whether the frame is clean now.
    fn wait_for_readers(&self, fid: FrameId) -> Result<bool> {
        let Some(wal) = &self.wal else {
            return Ok(false);
        };
        let lsn = page_lsn(&self.frame(fid).content.read());
        if wal.readers().may_flush(lsn) {
            return Ok(false);
        }
        // The readers can only replay WAL that is flushed.
        wal.flush_to(lsn);
        wal.readers().wait_for(lsn);
        Ok(matches!(
            self.flush_frame(fid)?,
            FlushOutcome::Written | FlushOutcome::Clean
        ))
    }

    /// Takes a frame from the free list, pinned.
    fn pop_free(&self) -> Option<FrameId> {
        let fid = self.free_list.lock().pop()?;
        self.frame(fid).hdr.lock().pin_count = 1;
        Some(fid)
    }

    /// Maps `new` onto the pinned frame `fid`, unmapping `old` if given.
    ///
    /// Both partitions are locked (ascending order) so the switch is atomic:
    /// if `new` turns out to be present already, the victim keeps its page.
    fn replace(&self, fid: FrameId, old: Option<BufferTag>, new: BufferTag) -> Replace {
        let pn = self.partition_index(new);
        let po = old.map_or(pn, |t| self.partition_index(t));
        let (lo, hi) = (pn.min(po), pn.max(po));
        let mut g_lo = self.table[lo].write();
        let mut g_hi = (hi != lo).then(|| self.table[hi].write());

        if pick(&mut g_lo, g_hi.as_deref_mut(), hi, pn).contains_key(&new) {
            return Replace::AlreadyPresent;
        }
        let mut h = self.frame(fid).hdr.lock();
        if let Some(old) = old {
            if h.pin_count != 1 || h.dirty || h.tag != Some(old) {
                return Replace::VictimBusy;
            }
            pick(&mut g_lo, g_hi.as_deref_mut(), hi, po).remove(&old);
        }
        pick(&mut g_lo, g_hi.as_deref_mut(), hi, pn).insert(new, fid);
        h.tag = Some(new);
        h.valid = false;
        h.dirty = false;
        h.io_in_progress = true;
        h.usage_count = 1;
        Replace::Installed
    }

    /// Fills the installed frame `fid` with `tag`'s contents. On failure,
    /// unmaps the frame, wakes waiters, and drops the caller's pin.
    fn load(&self, tag: BufferTag, fid: FrameId, fill: Fill) -> Result<()> {
        let frame = self.frame(fid);
        let res = {
            let mut page = frame.content.write();
            match (fill, &self.source) {
                (Fill::Read, Some(source)) => source.load(tag, &mut page),
                (Fill::Read, None) => self
                    .disk
                    .read_page(tag.rel, tag.blk, &mut page)
                    .map_err(BufferError::from),
                (Fill::Zero, _) => {
                    page.fill(0);
                    Ok(())
                }
            }
        };
        match res {
            Ok(()) => {
                let mut h = frame.hdr.lock();
                h.valid = true;
                h.io_in_progress = false;
                drop(h);
                frame.io_done.notify_all();
                Ok(())
            }
            Err(e) => {
                {
                    let mut part = self.partition(tag).write();
                    if part.get(&tag) == Some(&fid) {
                        part.remove(&tag);
                    }
                    let mut h = frame.hdr.lock();
                    h.tag = None;
                    h.valid = false;
                    h.io_in_progress = false;
                    h.usage_count = 0;
                }
                frame.io_done.notify_all();
                self.unpin(fid);
                Err(e)
            }
        }
    }

    /// Writes a pinned frame back if it is dirty.
    ///
    /// The page is copied under the shared content lock and the checksum is
    /// stamped on the copy: hint bits may change under a shared lock, so
    /// checksumming the live page could write a torn checksum (PostgreSQL's
    /// `PageSetChecksumCopy`). `dirty` is cleared before the copy, so any
    /// change made after it marks the page dirty again.
    fn flush_frame(&self, fid: FrameId) -> Result<FlushOutcome> {
        let frame = self.frame(fid);
        let page = frame.content.read();
        let tag = {
            let h = frame.hdr.lock();
            match h.tag {
                Some(t) if h.valid && h.dirty => t,
                _ => return Ok(FlushOutcome::Clean),
            }
        };
        if !self.control.may_flush(tag, page_lsn(&page)) {
            return Ok(FlushOutcome::Deferred);
        }
        // The flush constraint of shared storage: no page newer than
        // what every attached reader has replayed.
        if let Some(wal) = &self.wal
            && !wal.readers().may_flush(page_lsn(&page))
        {
            return Ok(FlushOutcome::Deferred);
        }
        let mut copy = AlignedBuf::new(PAGE_SIZE)?;
        frame.hdr.lock().dirty = false;
        copy.copy_from_slice(&page);
        drop(page);

        // WAL before data: the changes in this page must be durable in the
        // log before the page itself reaches disk.
        if let Some(wal) = &self.wal {
            wal.flush_to(page_lsn(&copy));
        }

        let fence = self.control.fence_token();
        if let Err(e) = self.disk.write_page(tag.rel, tag.blk, &mut copy, fence) {
            frame.hdr.lock().dirty = true;
            return Err(e.into());
        }
        Ok(FlushOutcome::Written)
    }

    /// Flushes dirty pages matching `pred`. Returns the counts and the
    /// relations written to (which still need a sync).
    fn flush_matching(
        &self,
        pred: impl Fn(&BufferTag) -> bool,
    ) -> Result<(FlushStats, HashSet<RelFileId>)> {
        let mut stats = FlushStats::default();
        let mut rels = HashSet::new();
        for i in 0..self.frames.len() {
            let fid = FrameId(i);
            let Some(tag) = self.pin_if(fid, &pred) else {
                continue;
            };
            let res = self.flush_frame(fid);
            self.unpin(fid);
            match res? {
                FlushOutcome::Written => {
                    stats.written += 1;
                    rels.insert(tag.rel);
                }
                FlushOutcome::Deferred => stats.deferred += 1,
                FlushOutcome::Clean => {}
            }
        }
        Ok((stats, rels))
    }

    /// Pins frame `fid` if it holds a dirty, valid page matching `pred`.
    ///
    /// Pinning under the header lock alone is safe: remapping requires the
    /// remapper's own pin to be the only one (checked under the same lock).
    fn pin_if(&self, fid: FrameId, pred: impl Fn(&BufferTag) -> bool) -> Option<BufferTag> {
        let mut h = self.frame(fid).hdr.lock();
        let tag = h.tag?;
        if !(h.valid && h.dirty && pred(&tag)) {
            return None;
        }
        h.pin_count += 1;
        Some(tag)
    }

    fn with_resident_header<T>(
        &self,
        tag: BufferTag,
        f: impl FnOnce(&FrameHeader) -> T,
    ) -> Option<T> {
        let part = self.partition(tag).read();
        let fid = *part.get(&tag)?;
        let h = self.frame(fid).hdr.lock();
        Some(f(&h))
    }
}

/// Selects the partition `idx` among the (one or two) locked partitions.
fn pick<'g>(
    lo: &'g mut Partition,
    hi: Option<&'g mut Partition>,
    hi_idx: usize,
    idx: usize,
) -> &'g mut Partition {
    match hi {
        Some(g) if idx == hi_idx => g,
        _ => lo,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::control::SingleModeFlush;
    use crate::storage::backend::{FenceSource, FenceToken, FileKey};
    use crate::storage::checksum::verify_checksum;
    use crate::storage::mem::MemBackend;
    use crate::storage::page::{Lsn, PageKind};
    use crate::storage::slotted::{SlotId, SlottedPage};
    use crate::storage::{StorageError, page};
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    const REL: RelFileId = RelFileId(1);
    const FENCE: FenceToken = FenceToken::new(1);

    fn tag(blk: u32) -> BufferTag {
        BufferTag {
            rel: REL,
            blk: BlockNumber(blk),
        }
    }

    /// Flush control whose permission can be toggled.
    #[derive(Debug)]
    struct Gate {
        allow: AtomicBool,
        fence: FenceToken,
    }

    impl FlushControl for Gate {
        fn may_flush(&self, _tag: BufferTag, _lsn: Lsn) -> bool {
            self.allow.load(Ordering::SeqCst)
        }
    }

    impl FenceSource for Gate {
        fn fence_token(&self) -> FenceToken {
            self.fence
        }
    }

    /// Relation with `nblocks` heap pages; block `b` holds one item `[b; 16]`.
    fn setup_with(
        nframes: usize,
        nblocks: u32,
        control: Arc<dyn FlushControl>,
    ) -> (Arc<MemBackend>, Arc<DiskManager>, BufferPool) {
        let mem = Arc::new(MemBackend::default());
        let disk = Arc::new(DiskManager::new(mem.clone()));
        disk.create_relation(REL, FENCE).unwrap();
        for b in 0..nblocks {
            let blk = disk.extend(REL, FENCE).unwrap();
            let mut p =
                SlottedPage::init(AlignedBuf::new(PAGE_SIZE).unwrap(), PageKind::Heap, 0).unwrap();
            p.add_item(&[b as u8; 16]).unwrap().unwrap();
            let mut buf = p.into_inner();
            disk.write_page(REL, blk, &mut buf, FENCE).unwrap();
        }
        let pool = BufferPool::new(nframes, disk.clone(), control).unwrap();
        (mem, disk, pool)
    }

    fn setup(nframes: usize, nblocks: u32) -> (Arc<MemBackend>, BufferPool) {
        let (mem, _disk, pool) =
            setup_with(nframes, nblocks, Arc::new(SingleModeFlush::new(FENCE)));
        (mem, pool)
    }

    fn gate(allow: bool, fence: u64) -> Arc<Gate> {
        Arc::new(Gate {
            allow: AtomicBool::new(allow),
            fence: FenceToken::new(fence),
        })
    }

    fn item(page: &[u8]) -> Vec<u8> {
        SlottedPage::open(page)
            .unwrap()
            .get_item(SlotId(0))
            .unwrap()
            .to_vec()
    }

    /// Overwrites the first byte of the page's item and marks it dirty.
    fn modify(pool: &BufferPool, blk: u32, byte: u8) {
        let pin = pool.fetch(tag(blk)).unwrap();
        let mut w = pin.write();
        SlottedPage::open(&mut w[..])
            .unwrap()
            .get_item_mut(SlotId(0))
            .unwrap()[0] = byte;
        w.mark_dirty();
    }

    /// Every fetch in these tests holds at most one pin at a time.
    const MAX_PINS_PER_THREAD: usize = 1;
    /// Frames beyond the maximum number of concurrent pins.
    const SLACK: usize = 4;

    /// Pool size for `threads` concurrent workers. With at least this many
    /// frames, Exhausted means a bug, not a pool that is too small.
    fn pool_size(threads: usize) -> usize {
        threads * MAX_PINS_PER_THREAD + SLACK
    }

    /// `fetch` that fails the test with a clear message on Exhausted.
    fn fetch_or_fail(pool: &BufferPool, blk: u32) -> PinGuard<'_> {
        match pool.fetch(tag(blk)) {
            Ok(pin) => pin,
            Err(BufferError::Exhausted) => panic!(
                "Exhausted with {} frames, sized for the test's concurrency",
                pool.capacity()
            ),
            Err(e) => panic!("fetch {blk}: {e}"),
        }
    }

    fn on_disk(mem: &MemBackend, blk: u32) -> Vec<u8> {
        mem.raw(
            FileKey::Relation(REL),
            BlockNumber(blk).byte_offset() as usize,
            PAGE_SIZE,
        )
    }

    #[test]
    fn rejects_empty_pool() {
        let mem = Arc::new(MemBackend::default());
        let disk = Arc::new(DiskManager::new(mem));
        assert!(matches!(
            BufferPool::new(0, disk, Arc::new(SingleModeFlush::new(FENCE))),
            Err(BufferError::InvalidPoolSize)
        ));
    }

    #[test]
    fn miss_then_hit() {
        let (mem, pool) = setup(4, 3);
        let reads = mem.reads();
        {
            let pin = pool.fetch(tag(2)).unwrap();
            assert_eq!(item(&pin.read()), vec![2u8; 16]);
        }
        assert_eq!(mem.reads(), reads + 1);
        {
            let pin = pool.fetch(tag(2)).unwrap();
            assert_eq!(item(&pin.read()), vec![2u8; 16]);
            assert_eq!(pin.tag(), tag(2));
        }
        assert_eq!(mem.reads(), reads + 1, "second fetch must hit");
    }

    #[test]
    fn pin_counts_follow_guards() {
        let (_mem, pool) = setup(4, 1);
        assert_eq!(pool.pin_count(tag(0)), None);
        let a = pool.fetch(tag(0)).unwrap();
        let b = pool.fetch(tag(0)).unwrap();
        assert_eq!(pool.pin_count(tag(0)), Some(2));
        drop(a);
        assert_eq!(pool.pin_count(tag(0)), Some(1));
        drop(b);
        assert_eq!(pool.pin_count(tag(0)), Some(0));
    }

    #[test]
    fn write_and_mark_dirty() {
        let (_mem, pool) = setup(4, 1);
        let pin = pool.fetch(tag(0)).unwrap();
        {
            let mut w = pin.write();
            let mut p = SlottedPage::open(&mut w[..]).unwrap();
            p.get_item_mut(SlotId(0)).unwrap()[0] = 0xAA;
            assert_eq!(pool.is_dirty(tag(0)), Some(false));
            w.mark_dirty();
        }
        assert_eq!(pool.is_dirty(tag(0)), Some(true));
        assert_eq!(item(&pin.read())[0], 0xAA);
        // Shared locks can be held together.
        let (r1, r2) = (pin.read(), pin.read());
        assert_eq!(r1[..], r2[..]);
    }

    #[test]
    fn exhausted_when_all_frames_pinned() {
        let (_mem, pool) = setup(2, 3);
        let _a = pool.fetch(tag(0)).unwrap();
        let _b = pool.fetch(tag(1)).unwrap();
        assert!(matches!(pool.fetch(tag(2)), Err(BufferError::Exhausted)));
        // Resident pages are still reachable.
        assert!(pool.fetch(tag(0)).is_ok());
    }

    #[test]
    fn failed_read_releases_frame() {
        let (mem, pool) = setup(1, 2);
        let file = FileKey::Relation(REL);
        let off = BlockNumber(0).byte_offset() as usize + page::PAGE_SIZE - 1;
        mem.corrupt(file, off);
        assert!(matches!(
            pool.fetch(tag(0)),
            Err(BufferError::Storage(StorageError::ChecksumMismatch { .. }))
        ));
        assert_eq!(pool.pin_count(tag(0)), None);
        // The only frame is free again.
        assert_eq!(item(&pool.fetch(tag(1)).unwrap().read()), vec![1u8; 16]);
    }

    #[test]
    fn missing_block_is_an_error() {
        let (_mem, pool) = setup(2, 1);
        assert!(matches!(
            pool.fetch(tag(5)),
            Err(BufferError::Storage(StorageError::ShortRead { .. }))
        ));
        assert!(pool.fetch(tag(0)).is_ok());
    }

    #[test]
    fn evicts_unpinned_pages() {
        let (mem, pool) = setup(2, 5);
        let reads = mem.reads();
        for b in 0..5 {
            assert_eq!(item(&pool.fetch(tag(b)).unwrap().read()), vec![b as u8; 16]);
        }
        assert_eq!(mem.reads(), reads + 5);
        assert_eq!(pool.pin_count(tag(0)), None, "block 0 was evicted");
        assert_eq!(item(&pool.fetch(tag(0)).unwrap().read()), vec![0u8; 16]);
        assert_eq!(mem.reads(), reads + 6);
    }

    #[test]
    fn hot_page_survives_sweep() {
        let (_mem, pool) = setup(3, 6);
        for _ in 0..MAX_USAGE_COUNT {
            drop(pool.fetch(tag(0)).unwrap());
        }
        // Fewer misses than it takes to decay a usage count of 5.
        for b in 1..5 {
            drop(pool.fetch(tag(b)).unwrap());
        }
        assert!(pool.pin_count(tag(0)).is_some(), "hot page stays resident");
    }

    #[test]
    fn pinned_page_is_never_evicted() {
        let (_mem, pool) = setup(2, 6);
        let pinned = pool.fetch(tag(0)).unwrap();
        for b in 1..6 {
            drop(pool.fetch(tag(b)).unwrap());
        }
        assert_eq!(pool.pin_count(tag(0)), Some(1));
        assert_eq!(item(&pinned.read()), vec![0u8; 16]);
    }

    #[test]
    fn dirty_victim_is_written_back() {
        let (mem, pool) = setup(1, 2);
        modify(&pool, 0, 0xAB);
        drop(pool.fetch(tag(1)).unwrap()); // evicts block 0
        assert_eq!(pool.pin_count(tag(0)), None);
        let disk_page = on_disk(&mem, 0);
        verify_checksum(&disk_page, BlockNumber(0)).unwrap();
        assert_eq!(item(&disk_page)[0], 0xAB);
        assert_eq!(item(&pool.fetch(tag(0)).unwrap().read())[0], 0xAB);
    }

    #[test]
    fn flush_page_writes_copy_with_checksum() {
        let (mem, pool) = setup(2, 1);
        modify(&pool, 0, 0x5A);
        let pin = pool.fetch(tag(0)).unwrap();
        let live_checksum = pin.read()[8..12].to_vec();

        assert_eq!(pool.flush_page(tag(0)).unwrap(), FlushOutcome::Written);
        assert_eq!(pool.is_dirty(tag(0)), Some(false));
        assert_eq!(pool.flush_page(tag(0)).unwrap(), FlushOutcome::Clean);
        assert_eq!(pool.flush_page(tag(9)).unwrap(), FlushOutcome::Clean);

        let disk_page = on_disk(&mem, 0);
        verify_checksum(&disk_page, BlockNumber(0)).unwrap();
        assert_eq!(item(&disk_page)[0], 0x5A);
        // The checksum was stamped on a copy, not on the cached page.
        assert_eq!(pin.read()[8..12], live_checksum[..]);
        assert_ne!(disk_page[8..12], live_checksum[..]);
    }

    #[test]
    fn flush_passes_fence_token() {
        let (mem, _disk, pool) = setup_with(1, 2, gate(true, 42));
        modify(&pool, 0, 1);
        pool.flush_page(tag(0)).unwrap();
        modify(&pool, 0, 2);
        drop(pool.fetch(tag(1)).unwrap()); // eviction write
        let page_writes: Vec<_> = mem.fences().into_iter().skip(1 + 2 * 2).collect();
        assert_eq!(page_writes, vec![FenceToken::new(42); 2]);
    }

    #[test]
    fn deferred_flush_blocks_eviction() {
        let g = gate(false, 1);
        let (mem, _disk, pool) = setup_with(1, 2, g.clone());
        modify(&pool, 0, 0xEE);
        let writes = mem.writes();

        assert_eq!(pool.flush_page(tag(0)).unwrap(), FlushOutcome::Deferred);
        assert_eq!(pool.is_dirty(tag(0)), Some(true));
        assert!(matches!(pool.fetch(tag(1)), Err(BufferError::Exhausted)));
        assert_eq!(mem.writes(), writes);

        g.allow.store(true, Ordering::SeqCst);
        drop(pool.fetch(tag(1)).unwrap());
        assert_eq!(item(&on_disk(&mem, 0))[0], 0xEE);
    }

    #[test]
    fn failed_write_keeps_page_dirty() {
        let (_mem, disk, pool) = setup_with(2, 1, Arc::new(SingleModeFlush::new(FENCE)));
        modify(&pool, 0, 3);
        disk.remove_relation(REL, FENCE).unwrap();
        assert!(pool.flush_page(tag(0)).is_err());
        assert_eq!(pool.is_dirty(tag(0)), Some(true));
    }

    const REL2: RelFileId = RelFileId(2);

    fn tag2(blk: u32) -> BufferTag {
        BufferTag {
            rel: REL2,
            blk: BlockNumber(blk),
        }
    }

    #[test]
    fn extend_returns_zeroed_pinned_page_without_read() {
        let (mem, disk, pool) = setup_with(2, 1, Arc::new(SingleModeFlush::new(FENCE)));
        let reads = mem.reads();
        let (blk, pin) = pool.extend(REL).unwrap();
        assert_eq!(blk, BlockNumber(1));
        assert_eq!(disk.nblocks(REL).unwrap(), 2);
        assert!(page::is_new_page(&pin.read()));
        assert_eq!(pool.pin_count(tag(1)), Some(1));
        assert_eq!(pool.is_dirty(tag(1)), Some(false));
        assert_eq!(mem.reads(), reads, "extend must not read the block");

        {
            let mut w = pin.write();
            let mut p = SlottedPage::init(&mut w[..], PageKind::Heap, 0).unwrap();
            p.add_item(b"new row").unwrap().unwrap();
            w.mark_dirty();
        }
        drop(pin);
        assert_eq!(pool.flush_page(tag(1)).unwrap(), FlushOutcome::Written);
        let disk_page = on_disk(&mem, 1);
        verify_checksum(&disk_page, BlockNumber(1)).unwrap();
        assert_eq!(item(&disk_page), b"new row");
    }

    #[test]
    fn extend_uses_fence_token() {
        let (mem, _disk, pool) = setup_with(2, 0, gate(true, 7));
        let before = mem.fences().len();
        let (_blk, _pin) = pool.extend(REL).unwrap();
        assert_eq!(mem.fences()[before..], [FenceToken::new(7)]);
    }

    #[test]
    fn flush_relation_writes_only_that_relation() {
        let (mem, disk, pool) = setup_with(4, 2, Arc::new(SingleModeFlush::new(FENCE)));
        disk.create_relation(REL2, FENCE).unwrap();
        let (_b, pin) = pool.extend(REL2).unwrap();
        SlottedPage::init(&mut pin.write()[..], PageKind::Heap, 0).unwrap();
        pin.write().mark_dirty();
        drop(pin);
        modify(&pool, 0, 9);
        modify(&pool, 1, 9);

        let stats = pool.flush_relation(REL).unwrap();
        assert_eq!(
            stats,
            FlushStats {
                written: 2,
                deferred: 0
            }
        );
        assert_eq!(pool.is_dirty(tag(0)), Some(false));
        assert_eq!(pool.is_dirty(tag2(0)), Some(true));
        assert_eq!(item(&on_disk(&mem, 1))[0], 9);

        let stats = pool.flush_all().unwrap();
        assert_eq!(stats.written, 1);
        assert_eq!(pool.is_dirty(tag2(0)), Some(false));
        assert_eq!(pool.flush_all().unwrap(), FlushStats::default());
    }

    #[test]
    fn bulk_flush_counts_deferred_pages() {
        let g = gate(false, 1);
        let (_mem, _disk, pool) = setup_with(4, 3, g.clone());
        for b in 0..3 {
            modify(&pool, b, 1);
        }
        assert_eq!(
            pool.flush_all().unwrap(),
            FlushStats {
                written: 0,
                deferred: 3
            }
        );
        g.allow.store(true, Ordering::SeqCst);
        assert_eq!(pool.flush_relation(REL).unwrap().written, 3);
    }

    #[test]
    fn drop_relation_buffers_discards_without_writing() {
        let (mem, disk, pool) = setup_with(2, 2, Arc::new(SingleModeFlush::new(FENCE)));
        modify(&pool, 0, 0xDD);
        modify(&pool, 1, 0xDD);
        let writes = mem.writes();

        pool.drop_relation_buffers(REL).unwrap();
        assert_eq!(pool.pin_count(tag(0)), None);
        assert_eq!(pool.pin_count(tag(1)), None);

        // Frames are reusable without evicting (and thus writing) anything.
        disk.create_relation(REL2, FENCE).unwrap();
        let _a = pool.extend(REL2).unwrap();
        let _b = pool.extend(REL2).unwrap();
        assert_eq!(mem.writes(), writes + 2, "only the two extend writes");
        assert_ne!(item(&on_disk(&mem, 0))[0], 0xDD, "dirty data discarded");
    }

    #[test]
    fn discard_relation_buffers_leaves_pinned() {
        let (_mem, pool) = setup(4, 3);
        let pin = pool.fetch(tag(0)).unwrap();
        drop(pool.fetch(tag(1)).unwrap());
        drop(pool.fetch(tag(2)).unwrap());
        assert_eq!(pool.discard_relation_buffers(REL), 1);
        // The pinned page is still there and readable, the others went.
        assert_eq!(pool.pin_count(tag(0)), Some(1));
        assert_eq!(pool.pin_count(tag(1)), None);
        assert_eq!(pool.pin_count(tag(2)), None);
        drop(pin);
        assert_eq!(pool.discard_relation_buffers(REL), 0);
        assert_eq!(pool.pin_count(tag(0)), None);
    }

    #[test]
    fn drop_relation_buffers_rejects_pinned() {
        let (_mem, pool) = setup(2, 1);
        let _pin = pool.fetch(tag(0)).unwrap();
        assert!(matches!(
            pool.drop_relation_buffers(REL),
            Err(BufferError::Pinned { rel: 1, blk: 0 })
        ));
    }

    #[test]
    fn bgwriter_writes_only_upcoming_victims() {
        let (mem, pool) = setup(8, 4);
        for b in 0..4 {
            modify(&pool, b, 0x11);
        }
        // Blocks 0 and 1 look like replacement victims; 2 is still hot.
        for b in [0u32, 1, 2] {
            let fid = *pool.partition(tag(b)).read().get(&tag(b)).unwrap();
            pool.frame(fid).hdr.lock().usage_count = u8::from(b == 2);
        }
        let pinned = pool.fetch(tag(3)).unwrap();
        pool.frame(*pool.partition(tag(3)).read().get(&tag(3)).unwrap())
            .hdr
            .lock()
            .usage_count = 0;
        let writes = mem.writes();
        assert_eq!(pool.bgwriter_pass(10).unwrap(), 2);
        assert_eq!(mem.writes(), writes + 2);
        assert_eq!(pool.is_dirty(tag(0)), Some(false));
        assert_eq!(pool.is_dirty(tag(1)), Some(false));
        assert_eq!(pool.is_dirty(tag(2)), Some(true), "hot page left alone");
        assert_eq!(pool.is_dirty(tag(3)), Some(true), "pinned page left alone");
        drop(pinned);
        assert_eq!(pool.bgwriter_pass(1).unwrap(), 1, "respects the page limit");
    }

    #[test]
    fn concurrent_fetch_reads_once() {
        let n = 8;
        let (mem, pool) = setup(pool_size(n), 1);
        let reads = mem.reads();
        let barrier = Barrier::new(n);
        std::thread::scope(|s| {
            for _ in 0..n {
                s.spawn(|| {
                    barrier.wait();
                    let pin = fetch_or_fail(&pool, 0);
                    assert_eq!(item(&pin.read()), vec![0u8; 16]);
                });
            }
        });
        assert_eq!(mem.reads(), reads + 1);
        assert_eq!(pool.pin_count(tag(0)), Some(0));
    }

    #[test]
    fn concurrent_dirty_eviction_uses_pool_fence() {
        const THREADS: u32 = 4;
        const PAGES: u32 = 32; // well above the pool size: constant eviction
        let (mem, _disk, pool) = setup_with(pool_size(THREADS as usize), PAGES, gate(true, 99));
        let before = mem.fences().len();
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let pool = &pool;
                s.spawn(move || {
                    for i in 0..300u32 {
                        let pin = fetch_or_fail(pool, (i * 7 + t * 3) % PAGES);
                        let mut w = pin.write();
                        SlottedPage::open(&mut w[..])
                            .unwrap()
                            .get_item_mut(SlotId(0))
                            .unwrap()[0] = (i % 251) as u8;
                        w.mark_dirty();
                    }
                });
            }
        });
        pool.flush_all().unwrap();
        let page_writes = &mem.fences()[before..];
        assert!(page_writes.len() >= PAGES as usize);
        assert!(page_writes.iter().all(|&f| f == FenceToken::new(99)));
        for b in 0..PAGES {
            verify_checksum(&on_disk(&mem, b), BlockNumber(b)).unwrap();
        }
    }

    #[test]
    fn concurrent_fetch_with_eviction() {
        const THREADS: u32 = 4;
        let (_mem, pool) = setup(pool_size(THREADS as usize), 32);
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let pool = &pool;
                s.spawn(move || {
                    for i in 0..500u32 {
                        let b = (i * 13 + t * 5) % 32;
                        let pin = fetch_or_fail(pool, b);
                        assert_eq!(item(&pin.read()), vec![b as u8; 16]);
                    }
                });
            }
        });
    }
}
