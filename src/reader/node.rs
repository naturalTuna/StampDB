//! A running reader node: its read-only buffer pool and the thread that
//! follows the writer's WAL in the shared storage.
//!
//! [`Reader::start`] reads the writer's control file (never writing it)
//! and indexes the WAL from the latest checkpoint's redo point, which the
//! disk covers, to the end of the valid WAL. The follow thread then takes
//! in every record the writer appends ([`LazyReplay::record`]). At a
//! checkpoint record it trims the index to that checkpoint's redo point.
//!
//! The thread is told how far the writer has flushed
//! ([`Reader::notify_flushed`], from the replication channel). Without
//! news it looks at the WAL itself now and then: a record with a valid
//! checksum that continues the chain is taken even if the writer has not
//! announced it.
//!
//! The thread also keeps the writer's running transactions as far as the
//! WAL tells ([`super::xids::KnownXids`]); [`Reader::txn`] takes
//! snapshots of them once [`Reader::has_snapshots`].
//!
//! Limits (step 19): the reader stays on the timeline it started on. If
//! the writer removes a WAL segment the reader has not read yet, the
//! reader does not notice and stops advancing; if it removes one whose
//! records the index still names, loading those pages fails. The segment
//! hold (the reader reports [`Reader::needed`]) and the lag limit
//! (step 20) are what prevent it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::replay::{LazyReplay, NeverFlush, ReaderError};
use super::xids::ReaderTxnManager;
use crate::buffer::BufferPool;
use crate::server::log::log;
use crate::storage::backend::StorageBackend;
use crate::storage::disk::DiskManager;
use crate::storage::page::Lsn;
use crate::txn::RunningXacts;
use crate::wal::recovery::{checkpoint_redo, is_checkpoint};
use crate::wal::{ControlFile, WalConfig, WalReader};

/// How long the follow thread waits for news of flushed WAL before it
/// looks at the WAL itself.
const POLL: Duration = Duration::from_millis(50);
/// How much of the WAL past the last record an unprompted look reads at
/// first; doubled while nothing is found there (a longer record), up to
/// the segment.
const PROBE: u64 = 64 * 1024;

#[derive(Debug, Default)]
struct Progress {
    /// End of the last record taken in.
    replayed: Lsn,
    /// The writer's flushed position, as far as the reader was told.
    flushed: Lsn,
    /// Why following stopped, if it failed.
    error: Option<String>,
    /// While attached to the writer: its flushed position when the
    /// reader attached. No page newer than that was on disk then.
    safe_point: Option<Lsn>,
}

#[derive(Debug, Default)]
struct Shared {
    stop: AtomicBool,
    progress: Mutex<Progress>,
    cv: Condvar,
    /// The highest writer epoch seen: the control file's when the reader
    /// started, then the EPOCH records of the WAL.
    writer_epoch: AtomicU64,
}

/// Why a reader cannot answer a statement.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NotServing {
    #[error("the reader has stopped following the WAL: {0}")]
    Failed(String),

    #[error("the reader is not attached to the writer or has not caught up with it")]
    NotSafe,

    #[error("the reader has no snapshot of the writer's transactions yet")]
    NoSnapshots,

    #[error("the reader read a page newer than the WAL it has replayed")]
    FutureRead,
}

/// A running reader node.
#[derive(Debug)]
pub struct Reader {
    pool: Arc<BufferPool>,
    replay: Arc<LazyReplay>,
    txn: Arc<ReaderTxnManager>,
    shared: Arc<Shared>,
    timeline: u32,
    handle: Option<JoinHandle<()>>,
}

/// What the follow thread owns.
struct Follower {
    pool: Arc<BufferPool>,
    replay: Arc<LazyReplay>,
    txn: Arc<ReaderTxnManager>,
    rd: WalReader,
    segment_size: u64,
}

impl Follower {
    /// Takes in every record readable now; returns how many.
    fn take_available(&mut self, shared: &Shared) -> Result<usize, ReaderError> {
        let mut n = 0;
        while let Some((start, end, d)) = self.rd.next_record()? {
            // Its transaction runs before its changes can be seen, and
            // has ended only after the commit log says how.
            let known = self.txn.known();
            known.observe(d.record.xid);
            // Before the versions go: no snapshot taken from here on
            // needs them.
            if let Some(removed) = crate::access::heap::prune_conflict_xid(&d.record) {
                let n = known.conflict(removed);
                if n > 0 {
                    log(
                        "LOG",
                        None,
                        &format!(
                            "replay at {start} removes rows deleted up to transaction {}: \
                             {n} snapshot(s) of this reader conflict with it",
                            removed.0
                        ),
                    );
                }
            }
            self.replay.record(&self.pool, start, end, &d.record)?;
            if crate::txn::clog::is_outcome(&d.record) {
                known.finished(d.record.xid);
            } else if let Some(r) = RunningXacts::from_record(&d.record) {
                // The commit log is as of this record only if no page on
                // disk is newer than it.
                let exact = {
                    let p = shared.progress.lock();
                    p.safe_point.is_some_and(|s| p.replayed >= s)
                };
                let was_ready = known.is_ready();
                known.running_xacts(&r, exact, |x| self.txn.clog_status(x))?;
                if !was_ready && known.is_ready() {
                    log("LOG", None, &format!("reader has snapshots as of {start}"));
                }
            }
            if let Some(epoch) = crate::wal::record_epoch(&d.record)
                && shared.writer_epoch.fetch_max(epoch, Ordering::SeqCst) < epoch
            {
                log(
                    "LOG",
                    None,
                    &format!("the WAL at {start} is written by the writer of epoch {epoch}"),
                );
            }
            if is_checkpoint(&d.record)
                && let Some(redo) = checkpoint_redo(&d.record)
            {
                // The writer wrote everything before `redo` to disk
                // before it logged this record.
                self.replay.index().trim(redo);
            }
            shared.progress.lock().replayed = self.rd.end_lsn();
            shared.cv.notify_all();
            n += 1;
            if shared.stop.load(Ordering::SeqCst) {
                break;
            }
        }
        Ok(n)
    }

    fn follow(mut self, shared: &Shared) -> Result<(), ReaderError> {
        let mut probe = PROBE;
        while !shared.stop.load(Ordering::SeqCst) {
            let at = self.rd.end_lsn();
            let told = {
                let mut p = shared.progress.lock();
                if p.flushed <= at {
                    shared.cv.wait_for(&mut p, POLL);
                }
                p.flushed
            };
            if shared.stop.load(Ordering::SeqCst) {
                break;
            }
            // Read again what the writer may have appended meanwhile.
            let upto = told.max(Lsn(at.0.saturating_add(probe)));
            self.rd.refresh(upto)?;
            if self.take_available(shared)? > 0 {
                probe = PROBE;
            } else if told <= at {
                probe = probe.saturating_mul(2).min(self.segment_size);
            }
        }
        Ok(())
    }
}

impl Reader {
    /// Starts a reader on the shared storage `backend` of a cluster, with
    /// a buffer pool of `nframes` pages. Returns once the WAL present
    /// now has been taken in. `cfg.timeline` is ignored: the timeline is
    /// the control file's.
    pub fn start(
        backend: Arc<dyn StorageBackend>,
        cfg: WalConfig,
        nframes: usize,
    ) -> Result<Self, ReaderError> {
        let data = ControlFile::read(backend.as_ref())?;
        let cfg = WalConfig {
            timeline: data.timeline,
            ..cfg
        };
        // Without an archive this only reads the history file.
        let history =
            crate::wal::timeline::load(backend.as_ref(), &NeverFlush, None, data.timeline)?;
        let redo = data.redo;
        let replay = Arc::new(LazyReplay::new(
            backend.clone(),
            cfg,
            history.clone(),
            redo,
        )?);
        let pool = Arc::new(
            BufferPool::new(
                nframes,
                Arc::new(DiskManager::new(backend.clone())),
                Arc::new(NeverFlush),
            )?
            .with_source(replay.clone()),
        );
        let txn = Arc::new(ReaderTxnManager::new(pool.clone())?);
        let shared = Arc::new(Shared::default());
        shared.progress.lock().replayed = redo;
        // The control file may be ahead of the WAL read from `redo`.
        shared.writer_epoch.store(data.epoch, Ordering::SeqCst);
        let mut follower = Follower {
            pool: pool.clone(),
            replay: replay.clone(),
            txn: txn.clone(),
            rd: WalReader::new(backend, cfg, redo, None)?.with_history(history),
            segment_size: cfg.segment_size,
        };
        follower.take_available(&shared)?;
        log(
            "LOG",
            None,
            &format!(
                "reader indexed the WAL from {redo} to {} on timeline {}",
                follower.rd.end_lsn(),
                cfg.timeline
            ),
        );
        let handle = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("reader-follow".into())
                .spawn(move || {
                    if let Err(e) = follower.follow(&shared) {
                        log("FATAL", None, &format!("reader replay failed: {e}"));
                        shared.progress.lock().error = Some(e.to_string());
                        shared.cv.notify_all();
                    }
                })
                .map_err(|e| ReaderError::Wal(crate::wal::WalError::Storage(e.into())))?
        };
        Ok(Self {
            pool,
            replay,
            txn,
            shared,
            timeline: cfg.timeline,
            handle: Some(handle),
        })
    }

    /// The read-only buffer pool: pages as of the replay position.
    pub fn pool(&self) -> &Arc<BufferPool> {
        &self.pool
    }

    /// The reader's transaction manager: snapshots of the writer's
    /// transactions as of the replay position.
    pub fn txn(&self) -> &Arc<ReaderTxnManager> {
        &self.txn
    }

    /// Whether the reader can take snapshots: it has met a
    /// running-transactions record while it was safe.
    pub fn has_snapshots(&self) -> bool {
        self.txn.known().is_ready()
    }

    /// The timeline the reader follows.
    pub fn timeline(&self) -> u32 {
        self.timeline
    }

    /// The epoch of the newest writer the reader knows of (0 without
    /// fencing): no writer of an older epoch may write any more.
    pub fn writer_epoch(&self) -> u64 {
        self.shared.writer_epoch.load(Ordering::SeqCst)
    }

    /// End of the last record taken in.
    pub fn replayed(&self) -> Lsn {
        self.shared.progress.lock().replayed
    }

    /// The oldest WAL position the reader still reads records from: the
    /// writer must keep the segments from here on.
    pub fn needed(&self) -> Lsn {
        self.replay.index().floor()
    }

    /// Number of entries in the WAL index.
    pub fn index_entries(&self) -> usize {
        self.replay.index().entries()
    }

    /// Pages found on disk newer than the replay position (see
    /// [`LazyReplay::future_reads`]).
    pub fn future_reads(&self) -> u64 {
        self.replay.future_reads()
    }

    /// Why following the WAL stopped, if it failed.
    pub fn error(&self) -> Option<String> {
        self.shared.progress.lock().error.clone()
    }

    /// Tells the reader that the writer has flushed its WAL up to `lsn`.
    pub fn notify_flushed(&self, lsn: Lsn) {
        let mut p = self.shared.progress.lock();
        if lsn > p.flushed {
            p.flushed = lsn;
            self.shared.cv.notify_all();
        }
    }

    /// The writer's flushed position, as far as the reader was told.
    pub fn flushed(&self) -> Lsn {
        self.shared.progress.lock().flushed
    }

    /// The reader has attached to the writer, which had flushed its WAL
    /// up to `flushed` after it started to hold its page writes back for
    /// this reader (DESIGN: flush constraint). The pages on disk are at
    /// most that new, so the reader's pages are consistent once it has
    /// replayed up to there ([`Reader::is_safe`]).
    pub fn attached(&self, flushed: Lsn) {
        let mut p = self.shared.progress.lock();
        p.safe_point = Some(flushed);
        if flushed > p.flushed {
            p.flushed = flushed;
        }
        self.shared.cv.notify_all();
    }

    /// The reader is no longer attached (disconnected or excluded): the
    /// writer may write pages the reader has not replayed.
    pub fn detached(&self) {
        self.shared.progress.lock().safe_point = None;
    }

    /// While attached, the position from which the reader is safe.
    pub fn safe_point(&self) -> Option<Lsn> {
        self.shared.progress.lock().safe_point
    }

    /// Whether every page the reader can read is as of its replay
    /// position: it is attached, and has replayed up to the writer's
    /// flushed position at the time it attached. Until then a page on
    /// disk may be from the reader's future. A reader that is not
    /// attached is never safe.
    pub fn is_safe(&self) -> bool {
        let p = self.shared.progress.lock();
        p.safe_point.is_some_and(|s| p.replayed >= s)
    }

    /// Whether the reader can answer a statement now: it follows the
    /// WAL, is safe, and has snapshots. Returns a mark for
    /// [`Reader::end_read`].
    pub fn begin_read(&self) -> Result<u64, NotServing> {
        {
            let p = self.shared.progress.lock();
            if let Some(e) = &p.error {
                return Err(NotServing::Failed(e.clone()));
            }
            if !p.safe_point.is_some_and(|s| p.replayed >= s) {
                return Err(NotServing::NotSafe);
            }
        }
        if !self.has_snapshots() {
            return Err(NotServing::NoSnapshots);
        }
        Ok(self.future_reads())
    }

    /// Whether what was read since [`Reader::begin_read`] returned `mark`
    /// can be trusted: the reader stayed safe, and no page came from
    /// disk newer than the replay position. The count is the reader's,
    /// not the statement's: another statement's such read fails this one
    /// too.
    pub fn end_read(&self, mark: u64) -> Result<(), NotServing> {
        if self.future_reads() != mark {
            return Err(NotServing::FutureRead);
        }
        if !self.is_safe() {
            return Err(NotServing::NotSafe);
        }
        Ok(())
    }

    /// Waits until the reader has taken in the WAL up to `lsn` (or
    /// failed) or `timeout` elapses; returns the replay position.
    pub fn wait_replayed(&self, lsn: Lsn, timeout: Duration) -> Lsn {
        let deadline = Instant::now() + timeout;
        let mut p = self.shared.progress.lock();
        while p.replayed < lsn && p.error.is_none() {
            if self.shared.cv.wait_until(&mut p, deadline).timed_out() {
                break;
            }
        }
        p.replayed
    }

    /// Stops the follow thread without waiting for it: the reader stays
    /// where it is.
    #[cfg(test)]
    pub(crate) fn freeze(&self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        self.shared.cv.notify_all();
    }

    /// Stops following the WAL.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        self.shared.cv.notify_all();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.halt();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::btree::BTree;
    use crate::access::btree::key::encode_key;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::{FenceToken, FixedFence, RelFileId};
    use crate::storage::mem::MemBackend;
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::{Engine, initdb};
    use std::ops::Bound;

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const IDX: RelFileId = RelFileId(101);
    const WAIT: Duration = Duration::from_secs(10);

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: 256 * 1024,
        }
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

    /// Inserts rows `ids` and flushes the WAL; returns the flushed end.
    fn load(e: &Engine, ids: std::ops::Range<i64>) -> Lsn {
        let desc = TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap();
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let tree = BTree::open(IDX, e.pool().clone()).unwrap();
        for i in ids {
            let t = form_tuple(
                &desc,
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
        e.wal().flushed_lsn()
    }

    /// Rows found by a heap scan and by an index scan on the reader.
    fn rows(r: &Reader) -> (usize, usize) {
        let heap = HeapFile::open(HEAP, r.pool().clone()).unwrap();
        let tree = BTree::open(IDX, r.pool().clone()).unwrap();
        (
            heap.scan().unwrap().count(),
            tree.scan(Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .count(),
        )
    }

    #[test]
    fn follows_a_running_writer_without_writing() {
        let (mem, e) = writer();
        load(&e, 0..100);
        // Not checkpointed since the tables were made: the reader starts
        // from the WAL of the startup checkpoint on.
        let r = Reader::start(mem.clone(), cfg(), 32).unwrap();
        assert_eq!(r.timeline(), 1);
        assert_eq!(r.replayed(), e.wal().flushed_lsn());
        assert_eq!(rows(&r), (100, 100));

        // Unprompted: the follow thread finds the new WAL by itself.
        let end = load(&e, 100..400);
        assert_eq!(r.wait_replayed(end, WAIT), end);
        assert_eq!(rows(&r), (400, 400));

        // Told: it reads up to the announced position right away.
        let end = load(&e, 400..1000);
        r.notify_flushed(end);
        assert_eq!(r.wait_replayed(end, WAIT), end);
        assert_eq!(rows(&r), (1000, 1000));
        assert_eq!(r.error(), None);

        // Everything the storage saw from the reader was a read.
        let writes = mem.writes();
        assert_eq!(rows(&r), (1000, 1000));
        r.stop();
        assert_eq!(mem.writes(), writes);
        assert_eq!(mem.fences().iter().filter(|f| **f != FENCE).count(), 0);
    }

    /// Waits until the reader has replayed the writer's WAL, flushed.
    fn caught_up(e: &Engine, r: &Reader) {
        e.wal().flush_all();
        let end = e.wal().flushed_lsn();
        r.notify_flushed(end);
        assert_eq!(r.wait_replayed(end, WAIT), end);
        assert_eq!(r.error(), None);
    }

    #[test]
    fn snapshots_follow_the_writers_transactions() {
        use crate::txn::{TransactionManager, TxnError, XidStatus};
        let (mem, e) = writer();
        let tm = e.txn();
        let a = tm.assign_xid().unwrap();
        let b = tm.assign_xid().unwrap();
        tm.commit(b).unwrap();
        e.checkpoint().unwrap();
        // The checkpoint's list is read, but an unattached reader cannot
        // trust the commit log on disk.
        let r = Reader::start(mem.clone(), cfg(), 32).unwrap();
        let rt = r.txn().clone();
        assert!(!r.has_snapshots());
        assert!(rt.snapshot().is_running(b), "nothing is visible yet");
        assert_eq!(rt.status(b).unwrap(), XidStatus::InProgress);

        r.attached(e.wal().flushed_lsn());
        assert!(r.is_safe());
        e.log_running_xacts().unwrap();
        caught_up(&e, &r);
        assert!(r.has_snapshots());
        let s1 = rt.snapshot();
        assert_eq!((s1.xmin, s1.xmax), (a, b.next()));
        assert_eq!(s1.running, [a]);
        assert_eq!(rt.status(a).unwrap(), XidStatus::InProgress);
        assert_eq!(rt.status(b).unwrap(), XidStatus::Committed);
        assert_eq!(rt.status(Xid::BOOTSTRAP).unwrap(), XidStatus::Committed);
        assert_eq!(rt.status(Xid(999)).unwrap(), XidStatus::InProgress);

        let c = tm.assign_xid().unwrap();
        let d = tm.assign_xid().unwrap();
        tm.abort(c).unwrap();
        tm.commit(a).unwrap();
        caught_up(&e, &r);
        let s2 = rt.snapshot();
        // d has written nothing, so the reader has not seen it: it is
        // past the snapshot's xmax, which is running all the same.
        assert!(!s2.is_running(a) && !s2.is_running(c));
        assert!(s2.is_running(d));
        assert!(s1.is_running(a), "the older snapshot is unchanged");
        assert_eq!(rt.status(a).unwrap(), XidStatus::Committed);
        assert_eq!(rt.status(c).unwrap(), XidStatus::Aborted);
        assert_eq!(rt.status(d).unwrap(), XidStatus::InProgress);

        // The feedback xmin: an open snapshot holds it back.
        let txn = rt.begin();
        let held = rt.snapshot_for(txn);
        tm.commit(d).unwrap();
        caught_up(&e, &r);
        assert_eq!(rt.oldest_xmin(), held.xmin);
        rt.release_snapshot(txn);
        assert_eq!(rt.oldest_xmin(), d.next());

        assert!(matches!(rt.assign_xid(), Err(TxnError::ReadOnly)));
        assert!(matches!(rt.commit(a), Err(TxnError::ReadOnly)));
    }

    #[test]
    fn a_listed_transaction_that_ended_before_the_list_is_not_running() {
        use crate::txn::{TransactionManager, XidStatus};
        let (mem, e) = writer();
        let tm = e.txn();
        e.wal().flush_all();
        let r = Reader::start(mem.clone(), cfg(), 32).unwrap();
        r.attached(e.wal().flushed_lsn());
        // The list is taken, then a commits, then the list is logged.
        let a = tm.assign_xid().unwrap();
        let stays = tm.assign_xid().unwrap();
        let list = tm.running_xacts();
        assert_eq!(list.xids, [a, stays]);
        // Assigned after the list, with a record before the list's.
        let later = tm.assign_xid().unwrap();
        tm.commit(a).unwrap();
        tm.commit(later).unwrap();
        e.wal().insert(&list.to_record()).unwrap();
        caught_up(&e, &r);
        assert!(r.has_snapshots());
        let rt = r.txn();
        assert_eq!(rt.snapshot().running, [stays]);
        assert_eq!(rt.snapshot().xmax, later.next());
        assert_eq!(rt.status(a).unwrap(), XidStatus::Committed);
        assert_eq!(rt.status(later).unwrap(), XidStatus::Committed);
    }

    #[test]
    fn transactions_lost_in_a_writer_crash_end_as_aborted() {
        use crate::txn::{TransactionManager, XidStatus};
        use crate::wal::record::{Record, RmgrId};
        let (mem, e) = writer();
        e.wal().flush_all();
        let r = Reader::start(mem.clone(), cfg(), 32).unwrap();
        r.attached(e.wal().flushed_lsn());
        let done = e.txn().assign_xid().unwrap();
        let lost = e.txn().assign_xid().unwrap();
        let mut rec = Record::new(RmgrId::Smgr, crate::wal::recovery::smgr_info::CREATE);
        rec.xid = lost;
        rec.main = 50_000u32.to_le_bytes().to_vec();
        e.wal().insert(&rec).unwrap();
        e.txn().commit(done).unwrap();
        e.log_running_xacts().unwrap();
        caught_up(&e, &r);
        let rt = r.txn().clone();
        assert_eq!(rt.snapshot().running, [lost]);
        assert_eq!(rt.status(lost).unwrap(), XidStatus::InProgress);

        // The writer crashes and recovers: its checkpoint says that
        // nothing runs.
        drop(e);
        let e = Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            512,
        )
        .unwrap();
        caught_up(&e, &r);
        assert!(rt.snapshot().running.is_empty());
        assert_eq!(rt.status(lost).unwrap(), XidStatus::Aborted);
        assert_eq!(rt.status(done).unwrap(), XidStatus::Committed);
    }

    #[test]
    fn learns_the_writers_epoch_from_the_control_file_and_the_wal() {
        use crate::wal::StartOptions;
        let start = |mem: &Arc<MemBackend>, epoch| {
            Engine::start_with(
                mem.clone(),
                Arc::new(SingleModeFlush::new(FENCE)),
                cfg(),
                512,
                StartOptions {
                    epoch: Some(epoch),
                    ..StartOptions::default()
                },
            )
            .unwrap()
        };
        let (mem, e) = writer();
        let r0 = Reader::start(mem.clone(), cfg(), 32).unwrap();
        assert_eq!(r0.writer_epoch(), 0, "no fencing");
        drop(e);

        // The record is before the redo point a new reader starts from:
        // it has the epoch from the control file.
        let e = start(&mem, 2);
        let r = Reader::start(mem.clone(), cfg(), 32).unwrap();
        assert_eq!(r.writer_epoch(), 2);
        // A reader that was running reads the record.
        caught_up(&e, &r0);
        assert_eq!(r0.writer_epoch(), 2);

        // Another node takes over at the next epoch and recovers.
        drop(e);
        let e = start(&mem, 3);
        caught_up(&e, &r);
        caught_up(&e, &r0);
        assert_eq!((r.writer_epoch(), r0.writer_epoch()), (3, 3));
    }

    #[test]
    fn a_checkpoint_trims_the_index() {
        let (mem, e) = writer();
        let r = Reader::start(mem.clone(), cfg(), 32).unwrap();
        let start = r.needed();
        let end = load(&e, 0..500);
        assert_eq!(r.wait_replayed(end, WAIT), end);
        let entries = r.index_entries();
        assert!(entries > 500);
        assert_eq!(r.needed(), start);

        let redo = e.checkpoint().unwrap();
        let end = e.wal().flushed_lsn();
        assert_eq!(r.wait_replayed(end, WAIT), end);
        // Everything before the checkpoint is on disk now.
        assert_eq!(r.needed(), redo);
        assert_eq!(r.index_entries(), 0);
        assert_eq!(rows(&r), (500, 500));

        // A reader that starts now begins at that redo point.
        let late = Reader::start(mem.clone(), cfg(), 32).unwrap();
        assert_eq!(late.needed(), redo);
        let end = load(&e, 500..600);
        assert_eq!(late.wait_replayed(end, WAIT), end);
        assert_eq!(r.wait_replayed(end, WAIT), end);
        assert_eq!(rows(&late), (600, 600));
        assert_eq!(rows(&r), (600, 600));
    }

    #[test]
    fn follows_across_segments() {
        let (mem, e) = writer();
        let r = Reader::start(mem.clone(), cfg(), 64).unwrap();
        // Several 256 kB segments of WAL.
        let end = load(&e, 0..4000);
        assert!(end.0 > 3 * cfg().segment_size);
        assert_eq!(r.wait_replayed(end, WAIT), end);
        assert_eq!(rows(&r), (4000, 4000));
    }

    #[test]
    fn scans_run_while_the_writer_writes() {
        let (mem, e) = writer();
        let e = Arc::new(e);
        // The index's creation must be in the WAL the reader sees: until
        // then its metapage is a zeroed block on disk (a reader's catalog
        // would not know the index yet either).
        e.wal().flush_all();
        // A small pool, so pages are evicted and rebuilt under replay.
        let r = Reader::start(mem.clone(), cfg(), 24).unwrap();
        let done = Arc::new(AtomicBool::new(false));
        let w = {
            let (e, done) = (e.clone(), done.clone());
            std::thread::spawn(move || {
                for i in 0..30 {
                    load(&e, i * 50..(i + 1) * 50);
                }
                done.store(true, Ordering::SeqCst);
            })
        };
        let mut seen = 0;
        while !done.load(Ordering::SeqCst) {
            // Rows only appear; an index entry may be ahead of or behind
            // the heap scan that ran before it.
            let (heap, _) = rows(&r);
            assert!(heap >= seen, "{heap} rows after {seen}");
            seen = heap;
        }
        w.join().unwrap();
        let end = e.wal().flushed_lsn();
        assert_eq!(r.wait_replayed(end, WAIT), end);
        assert_eq!(rows(&r), (1500, 1500));
        assert_eq!(r.error(), None);
    }
}
