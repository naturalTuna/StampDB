//! WAL files: inserting records, flushing them durably, and reading them back.
//!
//! An LSN is a byte position in the WAL stream; segment `n` holds positions
//! `[n * segment_size, (n + 1) * segment_size)`. The first record starts at
//! [`FIRST_LSN`] so that LSN 0 can mean "none".
//!
//! Writes use Direct I/O in 4KB blocks. The last, partially filled block is
//! padded with zeros and written again by the next flush (DESIGN: Direct
//! I/O details). Segments are created zero-filled and never recycled, so the
//! end of WAL is the first position where no valid record (length, CRC,
//! `prev_lsn` chain) starts.
//!
//! Concurrency: one insert lock assigns positions and appends to an
//! in-memory buffer; one flush lock serializes writers, so a thread that
//! waited for the flush lock often finds its LSN already durable (group
//! commit). Write or fsync failures abort the process (DESIGN r6).

use std::sync::Arc;

use parking_lot::{Condvar, Mutex};

use super::record::{self, BlockRef, Decoded, HEADER_SIZE, Record, RmgrId};
use super::{Result, WalError, fatal, is_not_found};
use crate::storage::backend::{FenceSource, FileKey, RelFileId, StorageBackend};
use crate::storage::page::{BlockNumber, Lsn, PAGE_SIZE, is_new_page, page_lsn};
use crate::storage::{AlignedBuf, IO_ALIGN};

/// Default segment size (same as PostgreSQL).
pub const DEFAULT_SEGMENT_SIZE: u64 = 16 << 20;

/// Position of the first record.
pub const FIRST_LSN: Lsn = Lsn(32);

/// `info` values of the Xlog resource manager.
pub mod xlog_info {
    /// A checkpoint; main data is the redo LSN (u64 LE).
    pub const CHECKPOINT: u8 = 0;
    /// A full page image taken because only hint bits changed.
    pub const FPI_FOR_HINT: u8 = 1;
    /// OIDs below the value in main data (u32 LE) may be in use.
    pub const NEXTOID: u8 = 2;
    /// End of the segment's records: the next record starts at the next
    /// segment boundary (the rest of the segment stays zero).
    pub const SWITCH: u8 = 3;
    /// A writer started under the lease of the epoch in main data (u64
    /// LE). Nothing to redo: readers on the shared storage learn the
    /// writer's epoch from it.
    pub const EPOCH: u8 = 4;
}

/// Where the record after one ending at `end` starts: past a SWITCH
/// record, the next segment boundary.
fn next_start(rec: &Record, end: Lsn, segment_size: u64) -> Lsn {
    if rec.rmgr == RmgrId::Xlog && rec.info == xlog_info::SWITCH {
        Lsn(end.0.next_multiple_of(segment_size))
    } else {
        end
    }
}

const BLOCK: u64 = IO_ALIGN as u64;
const ZERO_CHUNK: usize = 1 << 20;

/// WAL layout parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalConfig {
    pub timeline: u32,
    pub segment_size: u64,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            timeline: 1,
            segment_size: DEFAULT_SEGMENT_SIZE,
        }
    }
}

impl WalConfig {
    fn validate(&self) -> Result<()> {
        if self.segment_size < 2 * BLOCK || !self.segment_size.is_multiple_of(BLOCK) {
            return Err(WalError::InvalidConfig(
                "segment size must be a multiple of 4096 and at least 8192",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    fn key(&self, segno: u64) -> FileKey {
        FileKey::Wal {
            timeline: self.timeline,
            segno,
        }
    }
}

/// State protected by the insert lock.
#[derive(Debug)]
struct InsertState {
    /// Where the next record starts.
    next: Lsn,
    /// Start of the last inserted record.
    prev: Lsn,
    /// Redo point of the latest checkpoint. A page whose LSN is not above
    /// it gets a full page image on its next logged change (full page
    /// writes). Changed only under the insert lock, so the decision made
    /// in `insert_fpw` cannot race with a checkpoint starting.
    redo: Lsn,
    /// LSN of `buf[0]`; always block-aligned.
    buf_start: u64,
    /// Bytes from `buf_start` to `next` not yet known durable (the first
    /// block may be durable already but gets rewritten).
    buf: Vec<u8>,
}

/// State protected by the flush lock.
#[derive(Debug)]
struct FlushState {
    flushed: Lsn,
    /// Segments below this number are known to exist.
    created_upto: u64,
    /// Segments below this number have been removed (or never existed).
    removed_upto: u64,
    /// Segments at or above this number are kept even if a checkpoint no
    /// longer needs them: not archived yet (set by the archiver).
    floor: u64,
    /// Like `floor`, per holder: a base backup copying segments
    /// ([`BACKUP_HOLD`]) or a standby streaming them (its sender id).
    holds: std::collections::BTreeMap<u64, u64>,
}

/// Holder id of a base backup in [`Wal::hold`]; WAL senders use others.
pub const BACKUP_HOLD: u64 = 0;

/// The write side of the WAL.
#[derive(Debug)]
pub struct Wal {
    backend: Arc<dyn StorageBackend>,
    fence: Arc<dyn FenceSource>,
    cfg: WalConfig,
    /// Which timeline's file holds each segment (DESIGN r22): the current
    /// timeline's from the segment where it began.
    history: super::TimelineHistory,
    insert: Mutex<InsertState>,
    flush: Mutex<FlushState>,
    /// Signalled whenever `flushed` advances (WAL senders wait on it).
    flushed_cv: Condvar,
    /// Commits wait here for a standby's flush (DESIGN r24).
    sync: super::SyncRep,
    readers: super::ReaderSet,
}

impl Wal {
    /// Starts a new, empty log (initdb).
    pub fn create(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
        cfg: WalConfig,
    ) -> Result<Self> {
        cfg.validate()?;
        Ok(Self::with_state(
            backend,
            fence,
            cfg,
            InsertState {
                next: FIRST_LSN,
                prev: Lsn::INVALID,
                redo: FIRST_LSN,
                buf_start: 0,
                buf: vec![0u8; FIRST_LSN.0 as usize],
            },
            FIRST_LSN,
        ))
    }

    /// Continues an existing log after its last valid record: `end` is where
    /// the next record goes and `prev` is the start of the last record (both
    /// as found by [`WalReader`]); `redo` is the latest checkpoint's redo
    /// point.
    pub fn open_at(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
        cfg: WalConfig,
        end: Lsn,
        prev: Lsn,
        redo: Lsn,
    ) -> Result<Self> {
        let history = super::TimelineHistory::root(cfg.timeline);
        Self::open_on(backend, fence, cfg, history, end, prev, redo)
    }

    /// [`Wal::open_at`] on a timeline with a history (DESIGN r22). `end`
    /// may lie before the timeline began (a standby that has not reached
    /// the switch point yet): the bytes up to the segment where it began
    /// go to the ancestors' files, where the history has readers look.
    pub fn open_on(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
        cfg: WalConfig,
        history: super::TimelineHistory,
        end: Lsn,
        prev: Lsn,
        redo: Lsn,
    ) -> Result<Self> {
        cfg.validate()?;
        debug_assert_eq!(history.current(), cfg.timeline);
        let buf_start = end.0 - end.0 % BLOCK;
        let mut buf = Vec::new();
        if buf_start < end.0 {
            // Keep the valid head of the partial block: it is rewritten.
            let segno = buf_start / cfg.segment_size;
            let mut block = AlignedBuf::new(IO_ALIGN)?;
            backend.read_at(
                history_key(&history, cfg.segment_size, segno),
                buf_start % cfg.segment_size,
                &mut block,
            )?;
            buf.extend_from_slice(&block[..(end.0 - buf_start) as usize]);
        }
        let mut wal = Self::with_state(
            backend,
            fence,
            cfg,
            InsertState {
                next: end,
                prev,
                redo,
                buf_start,
                buf,
            },
            end,
        );
        wal.history = history;
        Ok(wal)
    }

    /// A log with nothing in it yet, to be filled by [`Wal::append_raw`]
    /// from the start (tests).
    #[cfg(test)]
    fn open_at_empty(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
        cfg: WalConfig,
    ) -> Self {
        Self::with_state(
            backend,
            fence,
            cfg,
            InsertState {
                next: Lsn(0),
                prev: Lsn::INVALID,
                redo: FIRST_LSN,
                buf_start: 0,
                buf: Vec::new(),
            },
            Lsn(0),
        )
    }

    fn with_state(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
        cfg: WalConfig,
        insert: InsertState,
        flushed: Lsn,
    ) -> Self {
        Self {
            backend,
            fence,
            cfg,
            history: super::TimelineHistory::root(cfg.timeline),
            insert: Mutex::new(insert),
            flush: Mutex::new(FlushState {
                flushed,
                created_upto: 0,
                removed_upto: 0,
                floor: u64::MAX,
                holds: std::collections::BTreeMap::new(),
            }),
            flushed_cv: Condvar::new(),
            sync: super::SyncRep::default(),
            readers: super::ReaderSet::default(),
        }
    }

    /// The synchronous replication state: fed by the WAL senders, waited
    /// on by commits.
    pub fn sync_rep(&self) -> &super::SyncRep {
        &self.sync
    }

    /// The reader nodes attached to this writer (shared storage) and the
    /// flush constraint they impose: fed by the WAL senders, consulted
    /// before every page write.
    pub fn readers(&self) -> &super::ReaderSet {
        &self.readers
    }

    /// Uses `history` (of the current timeline) to find older segments
    /// for WAL senders and segment removal.
    pub fn with_history(mut self, history: super::TimelineHistory) -> Self {
        debug_assert_eq!(history.current(), self.cfg.timeline);
        self.history = history;
        self
    }

    /// The current timeline's history.
    pub fn history(&self) -> &super::TimelineHistory {
        &self.history
    }

    /// The file holding segment `segno` (by the history), for reading
    /// and writing.
    fn read_key(&self, segno: u64) -> FileKey {
        history_key(&self.history, self.cfg.segment_size, segno)
    }

    pub fn config(&self) -> WalConfig {
        self.cfg
    }

    /// Appends a record. Returns its start and end LSN; the end is what a
    /// modified page's LSN is set to. Not durable until [`Wal::flush_to`].
    pub fn insert(&self, rec: &Record) -> Result<(Lsn, Lsn)> {
        let mut g = self.insert.lock();
        Self::append(&mut g, rec)
    }

    /// Appends a record, adding a full page image for each block whose page
    /// has not been logged since the redo point (and is not rebuilt by redo
    /// anyway). `pages[i]` is the current, already modified, content of
    /// `rec.blocks[i]`.
    pub fn insert_fpw(&self, mut rec: Record, pages: &[&[u8]]) -> Result<(Lsn, Lsn)> {
        if pages.len() != rec.blocks.len() {
            return Err(WalError::InvalidConfig("one page per block reference"));
        }
        let mut g = self.insert.lock();
        for (b, page) in rec.blocks.iter_mut().zip(pages) {
            if !b.will_init && needs_image(page, g.redo) {
                b.image = Some(page.to_vec());
            }
        }
        Self::append(&mut g, &rec)
    }

    /// Logs a full page image for a hint-bit-only change if the page has
    /// not been logged since the redo point (DESIGN: hint bit policy).
    /// Returns the record's end LSN, to become the page LSN, or `None` if
    /// no image was needed.
    pub fn log_hint_fpi(
        &self,
        rel: RelFileId,
        blk: BlockNumber,
        page: &[u8],
    ) -> Result<Option<Lsn>> {
        let mut g = self.insert.lock();
        if !needs_image(page, g.redo) {
            return Ok(None);
        }
        let mut rec = Record::new(RmgrId::Xlog, xlog_info::FPI_FOR_HINT);
        let mut b = BlockRef::new(rel, blk);
        b.image = Some(page.to_vec());
        rec.blocks.push(b);
        Self::append(&mut g, &rec).map(|(_, end)| Some(end))
    }

    fn append(g: &mut InsertState, rec: &Record) -> Result<(Lsn, Lsn)> {
        let bytes = rec.encode(g.prev)?;
        let start = g.next;
        let end = Lsn(start.0 + bytes.len() as u64);
        g.buf.extend_from_slice(&bytes);
        g.prev = start;
        g.next = end;
        Ok((start, end))
    }

    /// Starts a checkpoint: the current insert position becomes the redo
    /// point, so every page changed from now on is logged with a full image
    /// first. Returns the redo point.
    pub fn begin_checkpoint(&self) -> Lsn {
        let mut g = self.insert.lock();
        g.redo = g.next;
        g.redo
    }

    /// Redo point of the latest (possibly in-progress) checkpoint.
    pub fn redo_ptr(&self) -> Lsn {
        self.insert.lock().redo
    }

    /// Where the next record will start.
    pub fn insert_lsn(&self) -> Lsn {
        self.insert.lock().next
    }

    /// Everything before this LSN is durable.
    pub fn flushed_lsn(&self) -> Lsn {
        self.flush.lock().flushed
    }

    /// Makes the log durable up to at least `lsn` (clamped to what has been
    /// inserted). Aborts the process if writing or syncing fails.
    pub fn flush_to(&self, lsn: Lsn) {
        let mut f = self.flush.lock();
        if f.flushed >= lsn {
            return;
        }
        let (start, bytes) = {
            let g = self.insert.lock();
            (g.buf_start, g.buf.clone())
        };
        let end = start + bytes.len() as u64;
        if end <= f.flushed.0 {
            return;
        }
        self.write_durably(&mut f, start, &bytes);
        f.flushed = Lsn(end);
        self.flushed_cv.notify_all();

        // Drop fully written blocks; the partial last block stays buffered.
        let keep_from = end - end % BLOCK;
        let mut g = self.insert.lock();
        let cut = (keep_from - g.buf_start) as usize;
        g.buf.drain(..cut);
        g.buf_start = keep_from;
    }

    /// Writes and syncs `bytes` at block-aligned `start`; aborts the
    /// process on failure.
    fn write_durably(&self, f: &mut FlushState, start: u64, bytes: &[u8]) {
        let touched = match self.write_range(f, start, bytes) {
            Ok(t) => t,
            Err(e) => fatal("WAL write failed", &e),
        };
        for segno in touched {
            if let Err(e) = self.backend.sync(self.read_key(segno)) {
                fatal("WAL fsync failed", &e);
            }
        }
    }

    /// Ends the current segment: logs a SWITCH record, flushes, and moves
    /// the insert position to the next segment boundary, so the segment is
    /// complete (and can be archived). Returns the SWITCH record's end, or
    /// `None` if the insert position already is at a boundary.
    pub fn switch_segment(&self) -> Result<Option<Lsn>> {
        let seg = self.cfg.segment_size;
        let mut f = self.flush.lock();
        let mut g = self.insert.lock();
        if g.next.0.is_multiple_of(seg) {
            return Ok(None);
        }
        let rec = Record::new(RmgrId::Xlog, xlog_info::SWITCH);
        let (_, end) = Self::append(&mut g, &rec)?;
        let bytes = std::mem::take(&mut g.buf);
        self.write_durably(&mut f, g.buf_start, &bytes);
        // The skipped rest of the segment was zero-filled at creation.
        let boundary = next_start(&rec, end, seg);
        g.next = boundary;
        g.buf_start = boundary.0;
        f.flushed = boundary;
        self.flushed_cv.notify_all();
        Ok(Some(end))
    }

    /// Segment number of `lsn`.
    pub fn segno(&self, lsn: Lsn) -> u64 {
        lsn.0 / self.cfg.segment_size
    }

    /// Deletes the segments that lie entirely before `redo` (no longer
    /// needed for recovery once a checkpoint with that redo point is
    /// recorded in the control file). Returns how many files were removed.
    pub fn remove_segments_before(&self, redo: Lsn) -> Result<usize> {
        let mut f = self.flush.lock();
        let held = f.holds.values().copied().min().unwrap_or(u64::MAX);
        let keep_from = (redo.0 / self.cfg.segment_size).min(f.floor).min(held);
        let mut removed = 0;
        while f.removed_upto < keep_from {
            // Every timeline's copy (DESIGN r22).
            let segno = f.removed_upto;
            for (timeline, _) in self
                .history
                .timelines_for_segment(segno, self.cfg.segment_size)
            {
                let key = FileKey::Wal { timeline, segno };
                match self.backend.remove(key, self.fence.fence_token()) {
                    Ok(()) => removed += 1,
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            f.removed_upto += 1;
        }
        Ok(removed)
    }

    /// Keeps segments `segno` and later from removal (`u64::MAX`: no
    /// limit). Returns the previous floor.
    pub fn set_floor(&self, segno: u64) -> u64 {
        std::mem::replace(&mut self.flush.lock().floor, segno)
    }

    /// Keeps segments `segno` and later for a base backup, on top of the
    /// floor (`u64::MAX`: release). Returns the previous hold.
    pub fn set_hold(&self, segno: u64) -> u64 {
        let prev = self.hold(BACKUP_HOLD, (segno != u64::MAX).then_some(segno));
        prev.unwrap_or(u64::MAX)
    }

    /// Keeps segments `segno` and later for `holder` (`None`: release).
    /// Returns the holder's previous segment.
    pub fn hold(&self, holder: u64, segno: Option<u64>) -> Option<u64> {
        let mut f = self.flush.lock();
        match segno {
            Some(s) => f.holds.insert(holder, s),
            None => f.holds.remove(&holder),
        }
    }

    /// Waits until the flushed position passes `after` or `timeout`
    /// elapses; returns the flushed position.
    pub fn wait_flushed(&self, after: Lsn, timeout: std::time::Duration) -> Lsn {
        let mut f = self.flush.lock();
        if f.flushed <= after {
            self.flushed_cv.wait_for(&mut f, timeout);
        }
        f.flushed
    }

    /// Up to `max` flushed bytes from `from`, not crossing a segment end
    /// (empty if nothing is flushed past `from`). `None` if the segment
    /// was removed. For WAL senders: the bytes are the WAL as stored.
    pub fn read_flushed(&self, from: Lsn, max: usize) -> Result<Option<Vec<u8>>> {
        let seg = self.cfg.segment_size;
        let (flushed, removed_upto) = {
            let f = self.flush.lock();
            (f.flushed, f.removed_upto)
        };
        let segno = from.0 / seg;
        if segno < removed_upto {
            return Ok(None);
        }
        let upto = flushed.0.min(from.0 + max as u64).min((segno + 1) * seg);
        if upto <= from.0 {
            return Ok(Some(Vec::new()));
        }
        let off = from.0 % seg;
        let first = off - off % BLOCK;
        let last = (upto - segno * seg).next_multiple_of(BLOCK);
        let mut buf = AlignedBuf::new((last - first) as usize)?;
        match self.backend.read_at(self.read_key(segno), first, &mut buf) {
            Ok(()) => {}
            Err(e) if is_not_found(&e) => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let skip = (off - first) as usize;
        Ok(Some(buf[skip..skip + (upto - from.0) as usize].to_vec()))
    }

    /// Appends WAL received from a primary (a standby's log is a byte copy
    /// of the primary's). `start` must be where the local WAL ends; the
    /// bytes become durable with [`Wal::flush_all`].
    pub fn append_raw(&self, start: Lsn, bytes: &[u8]) -> Result<()> {
        let mut g = self.insert.lock();
        if start != g.next {
            return Err(WalError::NotContiguous {
                expected: g.next,
                got: start,
            });
        }
        g.buf.extend_from_slice(bytes);
        g.next = Lsn(g.next.0 + bytes.len() as u64);
        Ok(())
    }

    /// Flushes everything inserted so far.
    pub fn flush_all(&self) {
        let lsn = self.insert_lsn();
        self.flush_to(lsn);
    }

    /// Writes `bytes` (starting at block-aligned `start`) padded to whole
    /// blocks. Returns the segments written.
    fn write_range(&self, f: &mut FlushState, start: u64, bytes: &[u8]) -> Result<Vec<u64>> {
        let seg = self.cfg.segment_size;
        let end = start + (bytes.len() as u64).next_multiple_of(BLOCK);
        let fence = self.fence.fence_token();
        let mut touched = Vec::new();
        let mut pos = start;
        while pos < end {
            let segno = pos / seg;
            let off = pos % seg;
            let n = (seg - off).min(end - pos);
            self.ensure_segment(f, segno)?;
            let mut buf = AlignedBuf::new(n as usize)?;
            let from = (pos - start) as usize;
            let avail = bytes.len().saturating_sub(from).min(n as usize);
            buf[..avail].copy_from_slice(&bytes[from..from + avail]);
            self.backend
                .write_at(self.read_key(segno), off, &buf, fence)?;
            touched.push(segno);
            pos += n;
        }
        Ok(touched)
    }

    /// Creates segment `segno` zero-filled if it does not exist yet.
    fn ensure_segment(&self, f: &mut FlushState, segno: u64) -> Result<()> {
        if segno < f.created_upto {
            return Ok(());
        }
        let key = self.read_key(segno);
        let seg = self.cfg.segment_size;
        let have = match self.backend.file_len(key) {
            Ok(len) => len,
            Err(e) if is_not_found(&e) => {
                self.backend.create(key, self.fence.fence_token())?;
                0
            }
            Err(e) => return Err(e.into()),
        };
        if have < seg {
            let zeros = AlignedBuf::new(ZERO_CHUNK.min(seg as usize))?;
            let mut pos = have - have % BLOCK;
            while pos < seg {
                let n = (seg - pos).min(zeros.len() as u64) as usize;
                self.backend
                    .write_at(key, pos, &zeros[..n], self.fence.fence_token())?;
                pos += n as u64;
            }
            if let Err(e) = self.backend.sync(key) {
                fatal("WAL segment fsync failed", &e);
            }
        }
        f.created_upto = segno + 1;
        Ok(())
    }
}

/// Makes the current timeline's file of the segment holding `end`
/// (DESIGN r22): the bytes before `end` come from the newest older
/// timeline in `history` that has the segment, zeros after. Nothing to do
/// when `end` starts a segment, the file exists already, or the current
/// timeline began in a later segment (the segment is an ancestor's).
pub fn fork_segment(
    backend: &dyn StorageBackend,
    fence: &dyn FenceSource,
    history: &super::TimelineHistory,
    segment_size: u64,
    end: Lsn,
) -> Result<()> {
    let (segno, off) = (end.0 / segment_size, (end.0 % segment_size) as usize);
    let key = FileKey::Wal {
        timeline: history.current(),
        segno,
    };
    if off == 0
        || history.timeline_of_segment(segno, segment_size) != history.current()
        || backend.file_len(key).is_ok()
    {
        return Ok(());
    }
    let mut buf = AlignedBuf::new(segment_size as usize)?;
    let mut found = None;
    for (tl, _) in history.timelines_for_segment(segno, segment_size) {
        if tl == history.current() {
            continue;
        }
        let from = FileKey::Wal {
            timeline: tl,
            segno,
        };
        match backend.read_at(from, 0, &mut buf) {
            Ok(()) => {
                found = Some(from);
                break;
            }
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e.into()),
        }
    }
    if found.is_none() {
        return Err(crate::storage::StorageError::FileIo {
            op: "fork timeline from",
            path: FileKey::wal_name(history.current(), segno).into(),
            source: std::io::Error::from(std::io::ErrorKind::NotFound),
        }
        .into());
    }
    buf[off..].fill(0);
    match backend.create(key, fence.fence_token()) {
        Ok(()) => {}
        Err(crate::storage::StorageError::FileIo { source, .. })
            if source.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e.into()),
    }
    backend.write_at(key, 0, &buf, fence.fence_token())?;
    backend.sync(key)?;
    Ok(())
}

/// The file of segment `segno` by `history`.
fn history_key(history: &super::TimelineHistory, segment_size: u64, segno: u64) -> FileKey {
    FileKey::Wal {
        timeline: history.timeline_of_segment(segno, segment_size),
        segno,
    }
}

/// Whether a page must be logged with a full image: it has a header and
/// its LSN is not past the redo point. (An all-zero page has no content to
/// protect from torn writes.)
fn needs_image(page: &[u8], redo: Lsn) -> bool {
    page.len() == PAGE_SIZE && !is_new_page(page) && page_lsn(page) <= redo
}

/// Sequential reader of WAL records.
#[derive(Debug)]
pub struct WalReader {
    backend: Arc<dyn StorageBackend>,
    cfg: WalConfig,
    next: Lsn,
    prev: Lsn,
    /// Whether to check the next record's `prev_lsn` against `prev`.
    check_prev: bool,
    cache: Option<(u64, AlignedBuf)>,
    /// Archive recovery: segments the archive has are copied over the
    /// local ones before reading (DESIGN r16).
    restore: Option<super::ArchiveDir>,
    fence: Option<Arc<dyn FenceSource>>,
    /// Which timeline's file holds each segment (DESIGN r22).
    history: super::TimelineHistory,
}

impl WalReader {
    /// Starts reading at `start`. If `prev` is given, the first record's
    /// `prev_lsn` must match it.
    pub fn new(
        backend: Arc<dyn StorageBackend>,
        cfg: WalConfig,
        start: Lsn,
        prev: Option<Lsn>,
    ) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            backend,
            cfg,
            next: start,
            prev: prev.unwrap_or(Lsn::INVALID),
            check_prev: prev.is_some(),
            cache: None,
            restore: None,
            fence: None,
            history: super::TimelineHistory::root(cfg.timeline),
        })
    }

    /// Reads each segment from the timeline that `history` names for it.
    pub fn with_history(mut self, history: super::TimelineHistory) -> Self {
        self.history = history;
        self
    }

    fn key(&self, segno: u64) -> FileKey {
        history_key(&self.history, self.cfg.segment_size, segno)
    }

    /// Reads segments from `archive` when it has them, replacing the local
    /// copies (written with `fence`).
    pub fn with_restore(mut self, archive: super::ArchiveDir, fence: Arc<dyn FenceSource>) -> Self {
        self.restore = Some(archive);
        self.fence = Some(fence);
        self
    }

    /// The next record as `(start, end, record)`, or `None` at the end of
    /// valid WAL.
    pub fn next_record(&mut self) -> Result<Option<(Lsn, Lsn, Decoded)>> {
        let Some(header) = self.read(self.next.0, HEADER_SIZE)? else {
            return Ok(None);
        };
        let Some(len) = record::peek_len(&header) else {
            return Ok(None);
        };
        let Some(bytes) = self.read(self.next.0, len)? else {
            return Ok(None);
        };
        let Ok(d) = record::decode(&bytes) else {
            return Ok(None);
        };
        if self.check_prev && d.prev_lsn != self.prev {
            return Ok(None);
        }
        let start = self.next;
        let end = Lsn(start.0 + len as u64);
        self.next = next_start(&d.record, end, self.cfg.segment_size);
        self.prev = start;
        self.check_prev = true;
        Ok(Some((start, end, d)))
    }

    /// After `next_record` returned `None`: where valid WAL ends.
    pub fn end_lsn(&self) -> Lsn {
        self.next
    }

    /// Start of the last record returned.
    pub fn last_start(&self) -> Lsn {
        self.prev
    }

    /// After `next_record` returned `None` on a log that is still growing
    /// (a standby receiving WAL): re-reads the cached segment from the
    /// block holding the next record up to `upto`, so the next call sees
    /// the new bytes.
    pub fn refresh(&mut self, upto: Lsn) -> Result<()> {
        let seg = self.cfg.segment_size;
        let segno = self.next.0 / seg;
        let key = self.key(segno);
        let Some((cached, buf)) = &mut self.cache else {
            return Ok(());
        };
        if *cached != segno {
            self.cache = None;
            return Ok(());
        }
        let off = self.next.0 % seg;
        let first = (off - off % BLOCK) as usize;
        let last = (upto.0.saturating_sub(segno * seg))
            .min(seg)
            .next_multiple_of(BLOCK) as usize;
        if last > first {
            self.backend
                .read_at(key, first as u64, &mut buf[first..last])?;
        }
        Ok(())
    }

    /// Archive recovery: copies segment `segno` from the archive into the
    /// data directory and `buf`, if the archive has it.
    fn restore_segment(&self, tl: u32, segno: u64, buf: &mut AlignedBuf) -> Result<bool> {
        let (Some(archive), Some(fence)) = (&self.restore, &self.fence) else {
            return Ok(false);
        };
        match archive.get(tl, segno, buf) {
            Ok(true) => {}
            Ok(false) => return Ok(false),
            Err(e) => {
                return Err(crate::storage::StorageError::FileIo {
                    op: "restore from archive",
                    path: archive.path().join(FileKey::wal_name(tl, segno)),
                    source: e,
                }
                .into());
            }
        }
        let key = FileKey::Wal {
            timeline: tl,
            segno,
        };
        match self.backend.create(key, fence.fence_token()) {
            Ok(()) => {}
            Err(crate::storage::StorageError::FileIo { source, .. })
                if source.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        self.backend.write_at(key, 0, buf, fence.fence_token())?;
        self.backend.sync(key)?;
        Ok(true)
    }

    /// Loads segment `segno` from the newest timeline that has it (archive
    /// first, then local), keeping only the bytes before where that
    /// timeline ended. `None` if no timeline has it.
    fn load_segment(&self, segno: u64) -> Result<Option<AlignedBuf>> {
        let seg = self.cfg.segment_size;
        let mut buf = AlignedBuf::new(seg as usize)?;
        for (tl, end) in self.history.timelines_for_segment(segno, seg) {
            let found = self.restore_segment(tl, segno, &mut buf)? || {
                let key = FileKey::Wal {
                    timeline: tl,
                    segno,
                };
                match self.backend.read_at(key, 0, &mut buf) {
                    Ok(()) => true,
                    Err(e) if is_not_found(&e) => false,
                    Err(crate::storage::StorageError::ShortRead { .. }) => false,
                    Err(e) => return Err(e.into()),
                }
            };
            if found {
                if let Some(end) = end
                    && end.0 < (segno + 1) * seg
                {
                    // Past the switch point the old timeline's WAL is not
                    // part of this history.
                    buf[(end.0 - segno * seg) as usize..].fill(0);
                }
                return Ok(Some(buf));
            }
        }
        Ok(None)
    }

    /// Reads `len` bytes at `lsn`, or `None` if a segment is missing.
    fn read(&mut self, lsn: u64, len: usize) -> Result<Option<Vec<u8>>> {
        let seg = self.cfg.segment_size;
        let mut out = Vec::with_capacity(len);
        let mut pos = lsn;
        while out.len() < len {
            let segno = pos / seg;
            if self.cache.as_ref().map(|c| c.0) != Some(segno) {
                let Some(buf) = self.load_segment(segno)? else {
                    return Ok(None);
                };
                self.cache = Some((segno, buf));
            }
            let Some((_, data)) = &self.cache else {
                return Ok(None);
            };
            let off = (pos % seg) as usize;
            let n = (len - out.len()).min(seg as usize - off);
            out.extend_from_slice(&data[off..off + n]);
            pos += n as u64;
        }
        Ok(Some(out))
    }
}

/// Random access to single records of a WAL that someone else writes: a
/// reader node's lazy replay reads the records its index names
/// (DESIGN: lazy replay). Each call reads just the blocks the record
/// occupies.
#[derive(Debug)]
pub struct RecordFetcher {
    backend: Arc<dyn StorageBackend>,
    cfg: WalConfig,
    history: super::TimelineHistory,
}

impl RecordFetcher {
    pub fn new(
        backend: Arc<dyn StorageBackend>,
        cfg: WalConfig,
        history: super::TimelineHistory,
    ) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            backend,
            cfg,
            history,
        })
    }

    /// The record that starts at `lsn` and where it ends, or `None` if
    /// there is no valid record there (its segment was removed, or the
    /// bytes are not a record).
    pub fn fetch(&self, lsn: Lsn) -> Result<Option<(Lsn, Record)>> {
        let Some(header) = self.read(lsn.0, HEADER_SIZE)? else {
            return Ok(None);
        };
        let Some(len) = record::peek_len(&header) else {
            return Ok(None);
        };
        let Some(bytes) = self.read(lsn.0, len)? else {
            return Ok(None);
        };
        Ok(record::decode(&bytes)
            .ok()
            .map(|d| (Lsn(lsn.0 + len as u64), d.record)))
    }

    /// Reads `len` bytes at `lsn`, or `None` if a segment is missing.
    fn read(&self, lsn: u64, len: usize) -> Result<Option<Vec<u8>>> {
        let seg = self.cfg.segment_size;
        let mut out = Vec::with_capacity(len);
        let mut pos = lsn;
        while out.len() < len {
            let segno = pos / seg;
            let off = pos % seg;
            let n = ((len - out.len()) as u64).min(seg - off);
            let first = off - off % BLOCK;
            let last = (off + n).next_multiple_of(BLOCK);
            let mut buf = AlignedBuf::new((last - first) as usize)?;
            let key = history_key(&self.history, seg, segno);
            match self.backend.read_at(key, first, &mut buf) {
                Ok(()) => {}
                Err(e) if is_not_found(&e) => return Ok(None),
                Err(crate::storage::StorageError::ShortRead { .. }) => return Ok(None),
                Err(e) => return Err(e.into()),
            }
            let at = (off - first) as usize;
            out.extend_from_slice(&buf[at..at + n as usize]);
            pos += n;
        }
        Ok(Some(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::RelFileId;
    use crate::storage::backend::{FenceToken, FixedFence};
    use crate::storage::mem::MemBackend;
    use crate::storage::page::BlockNumber;
    use crate::wal::record::{BlockRef, RmgrId};

    const SEG: u64 = 16 * 1024;

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: SEG,
        }
    }

    fn fence() -> Arc<dyn FenceSource> {
        Arc::new(FixedFence(FenceToken::new(5)))
    }

    fn rec(tag: u8, len: usize) -> Record {
        let mut r = Record::new(RmgrId::Heap, tag);
        r.main = vec![tag; len];
        r
    }

    fn read_all(mem: &Arc<MemBackend>) -> (Vec<(Lsn, Record)>, WalReader) {
        let mut rd = WalReader::new(mem.clone(), cfg(), FIRST_LSN, Some(Lsn::INVALID)).unwrap();
        let mut out = Vec::new();
        while let Some((start, _, d)) = rd.next_record().unwrap() {
            out.push((start, d.record));
        }
        (out, rd)
    }

    #[test]
    fn insert_flush_read_back() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        let mut expected = Vec::new();
        for i in 0..20u8 {
            let r = rec(i, 100 + usize::from(i));
            let (start, end) = wal.insert(&r).unwrap();
            assert_eq!(start, expected.last().map_or(FIRST_LSN, |(_, e, _)| *e));
            assert!(end > start);
            expected.push((start, end, r));
        }
        assert_eq!(wal.flushed_lsn(), FIRST_LSN);
        wal.flush_all();
        assert_eq!(wal.flushed_lsn(), wal.insert_lsn());
        let (got, rd) = read_all(&mem);
        assert_eq!(got.len(), 20);
        for ((s, r), (es, _, er)) in got.iter().zip(&expected) {
            assert_eq!((s, r), (es, er));
        }
        assert_eq!(rd.end_lsn(), wal.insert_lsn());
        assert!(mem.fences().iter().all(|&f| f == FenceToken::new(5)));
    }

    #[test]
    fn reading_follows_the_timeline_history() {
        use crate::wal::TimelineHistory;
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        let mut ends = Vec::new();
        for i in 0..60u8 {
            ends.push(wal.insert(&rec(i, 400)).unwrap().1);
        }
        wal.flush_all();
        // Timeline 2 branched off in the middle of segment 1; its copy of
        // that segment does not exist locally yet.
        let switch = *ends.iter().find(|e| e.0 > SEG + SEG / 2).unwrap();
        let h = TimelineHistory::root(1).child(2, switch, "test");
        let read = |h: &TimelineHistory| {
            let mut rd = WalReader::new(mem.clone(), cfg(), FIRST_LSN, None)
                .unwrap()
                .with_history(h.clone());
            let mut n = 0;
            while rd.next_record().unwrap().is_some() {
                n += 1;
            }
            (n, rd.end_lsn())
        };
        // Timeline 1's bytes after the switch point are not read.
        let n = ends.iter().position(|e| *e == switch).unwrap() + 1;
        assert_eq!(read(&h), (n, switch));
        // The fork copies the segment up to the switch point.
        fork_segment(mem.as_ref(), fence().as_ref(), &h, SEG, switch).unwrap();
        let key2 = FileKey::Wal {
            timeline: 2,
            segno: 1,
        };
        let off = (switch.0 - SEG) as usize;
        assert_eq!(
            mem.raw(key2, 0, off),
            mem.raw(
                FileKey::Wal {
                    timeline: 1,
                    segno: 1
                },
                0,
                off
            )
        );
        assert!(
            mem.raw(key2, off, SEG as usize - off)
                .iter()
                .all(|&b| b == 0)
        );
        assert_eq!(read(&h), (n, switch));
        // Timeline 2 continues there; segment removal takes every copy.
        let w2 = Wal::open_at(
            mem.clone(),
            fence(),
            WalConfig {
                timeline: 2,
                ..cfg()
            },
            switch,
            ends[n - 2],
            FIRST_LSN,
        )
        .unwrap()
        .with_history(h.clone());
        w2.insert(&rec(99, 400)).unwrap();
        w2.flush_all();
        assert_eq!(read(&h).0, n + 1);
        w2.remove_segments_before(Lsn(2 * SEG)).unwrap();
        let left: Vec<FileKey> = mem.list().unwrap();
        assert!(
            left.iter()
                .all(|k| !matches!(k, FileKey::Wal { segno: 0 | 1, .. })),
            "{left:?}"
        );
    }

    #[test]
    fn unflushed_records_are_not_durable() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        let (_, end) = wal.insert(&rec(1, 10)).unwrap();
        wal.flush_to(end);
        wal.insert(&rec(2, 10)).unwrap();
        assert_eq!(read_all(&mem).0.len(), 1);
    }

    #[test]
    fn partial_block_is_rewritten_not_clobbered() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        for i in 0..50u8 {
            let (_, end) = wal.insert(&rec(i, 30)).unwrap();
            wal.flush_to(end); // many flushes within the same 4KB block
        }
        let (got, _) = read_all(&mem);
        assert_eq!(got.len(), 50);
        assert!(got.iter().enumerate().all(|(i, (_, r))| r.info == i as u8));
    }

    #[test]
    fn records_cross_segment_boundaries() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        for i in 0..10u8 {
            wal.insert(&rec(i, 7000)).unwrap(); // ~4 segments in total
        }
        wal.flush_all();
        assert!(wal.insert_lsn().0 / SEG >= 4);
        let (got, _) = read_all(&mem);
        assert_eq!(got.len(), 10);
        assert!(got.iter().all(|(_, r)| r.main.len() == 7000));
    }

    #[test]
    fn reopen_continues_after_last_record() {
        let mem = Arc::new(MemBackend::default());
        {
            let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
            for i in 0..5u8 {
                wal.insert(&rec(i, 50)).unwrap();
            }
            wal.flush_all();
            wal.insert(&rec(99, 50)).unwrap(); // lost: never flushed
        }
        let (got, rd) = read_all(&mem);
        assert_eq!(got.len(), 5);
        let wal = Wal::open_at(
            mem.clone(),
            fence(),
            cfg(),
            rd.end_lsn(),
            rd.last_start(),
            FIRST_LSN,
        )
        .unwrap();
        for i in 5..8u8 {
            wal.insert(&rec(i, 50)).unwrap();
        }
        wal.flush_all();
        let (got, _) = read_all(&mem);
        let infos: Vec<u8> = got.iter().map(|(_, r)| r.info).collect();
        assert_eq!(infos, (0..8).collect::<Vec<u8>>());
    }

    #[test]
    fn stops_at_corruption_and_broken_chain() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        let mut starts = Vec::new();
        for i in 0..5u8 {
            starts.push(wal.insert(&rec(i, 40)).unwrap().0);
        }
        wal.flush_all();
        mem.corrupt(cfg().key(0), starts[3].0 as usize + HEADER_SIZE + 1);
        let (got, rd) = read_all(&mem);
        assert_eq!(got.len(), 3);
        assert_eq!(rd.end_lsn(), starts[3]);

        // A valid record whose prev does not chain is not accepted.
        let mut rd = WalReader::new(mem.clone(), cfg(), starts[1], Some(starts[2])).unwrap();
        assert!(rd.next_record().unwrap().is_none());
        // Without a prev check, reading can start mid-log (redo point).
        let mut rd = WalReader::new(mem.clone(), cfg(), starts[1], None).unwrap();
        assert_eq!(rd.next_record().unwrap().unwrap().2.record.info, 1);
    }

    #[test]
    fn empty_log_and_missing_segment() {
        let mem = Arc::new(MemBackend::default());
        let (got, rd) = read_all(&mem);
        assert!(got.is_empty());
        assert_eq!(rd.end_lsn(), FIRST_LSN);
    }

    #[test]
    fn concurrent_inserts_and_flushes() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        std::thread::scope(|s| {
            for t in 0..4u8 {
                let wal = &wal;
                s.spawn(move || {
                    for i in 0..100u16 {
                        let mut r = rec(t, 20 + usize::from(i % 50));
                        r.blocks.push(BlockRef::new(
                            RelFileId(u32::from(t)),
                            BlockNumber(u32::from(i)),
                        ));
                        let (_, end) = wal.insert(&r).unwrap();
                        if i % 7 == 0 {
                            wal.flush_to(end);
                            assert!(wal.flushed_lsn() >= end);
                        }
                    }
                });
            }
        });
        wal.flush_all();
        let (got, _) = read_all(&mem);
        assert_eq!(got.len(), 400);
        for t in 0..4u8 {
            let blks: Vec<u32> = got
                .iter()
                .filter(|(_, r)| r.info == t)
                .map(|(_, r)| r.blocks[0].blk.0)
                .collect();
            assert_eq!(
                blks,
                (0..100).collect::<Vec<u32>>(),
                "per-thread order kept"
            );
        }
    }

    #[test]
    fn switch_moves_to_the_next_segment() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        wal.insert(&rec(1, 100)).unwrap();
        let end = wal.switch_segment().unwrap().unwrap();
        assert!(end.0 < SEG);
        assert_eq!(wal.insert_lsn(), Lsn(SEG));
        assert_eq!(wal.flushed_lsn(), Lsn(SEG));
        // At a boundary there is nothing to switch.
        assert_eq!(wal.switch_segment().unwrap(), None);
        let (s2, _) = wal.insert(&rec(2, 100)).unwrap();
        assert_eq!(s2, Lsn(SEG));
        wal.flush_all();
        let (got, rd) = read_all(&mem);
        let infos: Vec<(RmgrId, u8)> = got.iter().map(|(_, r)| (r.rmgr, r.info)).collect();
        assert_eq!(
            infos,
            [
                (RmgrId::Heap, 1),
                (RmgrId::Xlog, xlog_info::SWITCH),
                (RmgrId::Heap, 2)
            ]
        );
        assert_eq!(got[2].0, Lsn(SEG));
        assert_eq!(rd.end_lsn(), wal.insert_lsn());

        // Reopening right after a switch continues at the boundary.
        wal.insert(&rec(3, 10)).unwrap();
        wal.switch_segment().unwrap().unwrap();
        let (got, rd) = read_all(&mem);
        assert_eq!(rd.end_lsn(), Lsn(2 * SEG));
        let wal2 = Wal::open_at(
            mem.clone(),
            fence(),
            cfg(),
            rd.end_lsn(),
            rd.last_start(),
            FIRST_LSN,
        )
        .unwrap();
        assert_eq!(got.len(), 5);
        wal2.insert(&rec(4, 10)).unwrap();
        wal2.flush_all();
        assert_eq!(read_all(&mem).0.len(), 6);
    }

    #[test]
    fn raw_bytes_copy_a_log_and_a_reader_follows_it() {
        // A primary's log, copied byte for byte into a standby's log in
        // pieces that split records and blocks.
        let pmem = Arc::new(MemBackend::default());
        let primary = Wal::create(pmem.clone(), fence(), cfg()).unwrap();
        let smem = Arc::new(MemBackend::default());
        let standby = Wal::open_at_empty(smem.clone(), fence(), cfg());
        let mut rd = WalReader::new(smem.clone(), cfg(), FIRST_LSN, Some(Lsn::INVALID)).unwrap();
        let mut sent = Lsn(0);
        let mut seen = Vec::new();
        for round in 0..6u8 {
            for i in 0..5u8 {
                primary
                    .insert(&rec(round * 10 + i, 700 + 300 * usize::from(i)))
                    .unwrap();
            }
            if round == 3 {
                primary.switch_segment().unwrap();
            }
            primary.flush_all();
            let flushed = primary.wait_flushed(Lsn(0), std::time::Duration::ZERO);
            while sent < flushed {
                let chunk = primary.read_flushed(sent, 3000).unwrap().unwrap();
                assert!(!chunk.is_empty());
                standby.append_raw(sent, &chunk).unwrap();
                standby.flush_all();
                sent = Lsn(sent.0 + chunk.len() as u64);
            }
            rd.refresh(standby.flushed_lsn()).unwrap();
            while let Some((_, _, d)) = rd.next_record().unwrap() {
                seen.push(d.record.info);
            }
        }
        let expected: Vec<u8> = read_all(&pmem).0.into_iter().map(|(_, r)| r.info).collect();
        assert_eq!(seen, expected);
        assert_eq!(seen.len(), 31, "30 records and the switch");
        assert!(matches!(
            standby.append_raw(Lsn(sent.0 + 1), &[0]),
            Err(WalError::NotContiguous { .. })
        ));
        // Removed segments are reported as such.
        primary.remove_segments_before(Lsn(2 * SEG)).unwrap();
        assert!(
            primary
                .read_flushed(Lsn(FIRST_LSN.0), 10)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn holds_are_per_holder() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        for i in 0..4u8 {
            wal.insert(&rec(i, 100)).unwrap();
            wal.switch_segment().unwrap();
        }
        wal.hold(7, Some(1));
        wal.set_hold(2);
        assert_eq!(wal.remove_segments_before(Lsn(3 * SEG)).unwrap(), 1);
        assert_eq!(wal.hold(7, None), Some(1));
        assert_eq!(wal.remove_segments_before(Lsn(3 * SEG)).unwrap(), 1);
        wal.set_hold(u64::MAX);
        assert_eq!(wal.remove_segments_before(Lsn(3 * SEG)).unwrap(), 1);
    }

    #[test]
    fn floor_keeps_segments() {
        let mem = Arc::new(MemBackend::default());
        let wal = Wal::create(mem.clone(), fence(), cfg()).unwrap();
        for i in 0..4u8 {
            wal.insert(&rec(i, 100)).unwrap();
            wal.switch_segment().unwrap();
        }
        assert_eq!(wal.set_floor(1), u64::MAX);
        assert_eq!(wal.remove_segments_before(Lsn(3 * SEG)).unwrap(), 1);
        assert!(mem.file_len(cfg().key(1)).is_ok());
        wal.set_floor(u64::MAX);
        // A backup's hold works the same way, independently of the floor.
        assert_eq!(wal.set_hold(2), u64::MAX);
        assert_eq!(wal.remove_segments_before(Lsn(3 * SEG)).unwrap(), 1);
        assert!(mem.file_len(cfg().key(2)).is_ok());
        wal.set_hold(u64::MAX);
        assert_eq!(wal.remove_segments_before(Lsn(3 * SEG)).unwrap(), 1);
        assert!(mem.file_len(cfg().key(3)).is_ok());
    }

    #[test]
    fn reader_prefers_archived_segments() {
        let t = tempfile::tempdir().unwrap();
        let archive = crate::wal::ArchiveDir::open(t.path()).unwrap();
        // The archive has the complete history; the local copy of segment
        // 0 stops early (as in a base backup taken mid-segment).
        let full = Arc::new(MemBackend::default());
        let wal = Wal::create(full.clone(), fence(), cfg()).unwrap();
        for i in 0..6u8 {
            wal.insert(&rec(i, 1000)).unwrap();
        }
        wal.switch_segment().unwrap();
        wal.insert(&rec(6, 1000)).unwrap();
        wal.switch_segment().unwrap();
        for segno in 0..2 {
            let mut buf = AlignedBuf::new(SEG as usize).unwrap();
            full.read_at(cfg().key(segno), 0, &mut buf).unwrap();
            archive.put(1, segno, &buf).unwrap();
        }
        let local = Arc::new(MemBackend::default());
        let w2 = Wal::create(local.clone(), fence(), cfg()).unwrap();
        for i in 0..3u8 {
            w2.insert(&rec(i, 1000)).unwrap();
        }
        w2.flush_all();
        assert_eq!(read_all(&local).0.len(), 3);
        let mut rd = WalReader::new(local.clone(), cfg(), FIRST_LSN, None)
            .unwrap()
            .with_restore(archive, fence());
        let mut n = 0;
        while rd.next_record().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 9, "7 records and 2 switches");
        // The restored segments are now local.
        assert_eq!(read_all(&local).0.len(), 9);
    }

    #[test]
    fn rejects_bad_config() {
        let mem = Arc::new(MemBackend::default());
        let bad = WalConfig {
            timeline: 1,
            segment_size: 5000,
        };
        assert!(Wal::create(mem, fence(), bad).is_err());
    }
}
