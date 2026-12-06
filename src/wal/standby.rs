//! Standby mode (DESIGN r19): recovery that does not end.
//!
//! A standby is a cluster whose control file carries a recovery request
//! of kind [`RecoveryTarget::Standby`] (set when it is made from a base
//! backup), so a restart comes back as a standby, never as a primary on a
//! forked timeline. [`Standby::start`] replays the local WAL like a
//! startup recovery, opens the WAL for appending at its end (the WAL
//! receiver writes the primary's bytes there), and leaves a replay thread
//! that follows the flushed end of that WAL record by record.
//!
//! Pages are written by the replay pool under the same rule as an archive
//! recovery: before a page reaches disk the control file's consistent
//! point (PostgreSQL's minRecoveryPoint) is moved to the replay position.
//! Like PostgreSQL's startup process, the standby does not log anything
//! itself; it stays on the primary's timeline.
//!
//! Restartpoints (PostgreSQL's CreateRestartPoint): when replay has passed
//! a checkpoint record and the restartpoint interval has elapsed, and at
//! stop, the replayed pages are written, the control file's checkpoint
//! and redo point move to that record, and older WAL segments are removed.
//! A restart then replays from there. The replay thread writes the pages
//! itself (PostgreSQL leaves it to the checkpointer), so replay pauses
//! meanwhile.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::archive::ArchiveDir;
use super::control::{ControlFile, DbState, RecoveryRequest, RecoveryTarget};
use super::log::{Wal, WalConfig, WalReader};
use super::recovery::{
    FIRST_OID, RecoveryError, ReplayFlush, Result, checkpoint_redo, is_checkpoint, replay_record,
};
use crate::buffer::{BufferPool, FlushControl};
use crate::server::log::log;
use crate::storage::backend::{FenceSource, StorageBackend};
use crate::storage::disk::DiskManager;
use crate::storage::page::Lsn;
use crate::txn::Xid;

/// Name of the file in the data directory that asks a running standby to
/// promote itself (`tidemark promote`, DESIGN r22; PostgreSQL's promote
/// signal file).
pub const PROMOTE_FILE: &str = "promote";

/// How long the replay thread waits for new WAL before checking for stop.
const POLL: Duration = Duration::from_millis(50);

#[derive(Debug, Default)]
struct Progress {
    /// End of the last record replayed.
    replayed: Lsn,
    /// Why replay stopped, if it failed.
    error: Option<String>,
}

#[derive(Debug, Default)]
struct Shared {
    stop: AtomicBool,
    /// Promotion: replay what is flushed, then end (DESIGN r22).
    finish: AtomicBool,
    progress: Mutex<Progress>,
    cv: Condvar,
}

/// A running standby: its WAL and the replay thread.
#[derive(Debug)]
pub struct Standby {
    backend: Arc<dyn StorageBackend>,
    fence: Arc<dyn FenceSource>,
    wal: Arc<Wal>,
    shared: Arc<Shared>,
    /// Replay has reached this point (the base backup's end), so the data
    /// files are consistent from here on.
    consistent: Lsn,
    handle: Option<JoinHandle<Result<()>>>,
}

/// What the replay thread owns.
struct Replayer {
    disk: Arc<DiskManager>,
    pool: BufferPool,
    replay: Arc<ReplayFlush>,
    fence: Arc<dyn FenceSource>,
    rd: WalReader,
    max_oid: u32,
    /// Newest xid in the replayed records, for the control file's next
    /// xid at a restartpoint (checkpoint records do not carry it).
    max_xid: Xid,
    /// The last checkpoint record replayed and its redo point, not yet
    /// used for a restartpoint.
    pending: Option<(Lsn, Lsn)>,
    interval: Duration,
    last_restart: Instant,
}

impl Replayer {
    /// Replays every record available now; returns how many.
    fn replay_available(&mut self, shared: &Shared) -> Result<usize> {
        let mut n = 0;
        while let Some((start, end, d)) = self.rd.next_record()? {
            self.max_xid = self.max_xid.max(d.record.xid);
            replay_record(
                &self.disk,
                &self.pool,
                &self.replay,
                &d.record,
                start,
                end,
                self.fence.as_ref(),
                &mut self.max_oid,
            )?;
            if is_checkpoint(&d.record) {
                let redo = checkpoint_redo(&d.record).ok_or(RecoveryError::BadRecord(start))?;
                self.pending = Some((start, redo));
            }
            let at = self.rd.end_lsn();
            self.replay.replayed.store(at.0, Ordering::SeqCst);
            shared.progress.lock().replayed = at;
            shared.cv.notify_all();
            n += 1;
            if shared.stop.load(Ordering::SeqCst) {
                break;
            }
        }
        Ok(n)
    }

    /// Writes the replayed pages and moves the control file's checkpoint
    /// to the last checkpoint record replayed; removes older segments.
    fn restartpoint(&mut self, wal: &Wal) -> Result<()> {
        let Some((checkpoint, redo)) = self.pending.take() else {
            return Ok(());
        };
        // Pages first (each moves the consistent point before it is
        // written), durably, then the control file.
        self.pool.flush_all()?;
        {
            let mut c = self.replay.control.lock();
            c.1.checkpoint = checkpoint;
            c.1.redo = redo;
            c.1.next_oid = c.1.next_oid.max(self.max_oid);
            // Replayed pages may hold xids newer than the control file's;
            // a later start (after promotion, or a copy) must not reuse
            // them.
            c.1.next_xid = c.1.next_xid.max(self.max_xid.next());
            let data = c.1.clone();
            c.0.write(&data);
        }
        let removed = wal.remove_segments_before(redo)?;
        self.last_restart = Instant::now();
        log(
            "LOG",
            None,
            &format!("restartpoint at {checkpoint} (redo {redo}), {removed} WAL segments removed"),
        );
        Ok(())
    }

    /// Follows the WAL as it is flushed until stopped; then makes a last
    /// restartpoint (or at least writes the replayed pages).
    /// `seen` is the end of the WAL the reader has read (where the WAL
    /// was opened): bytes appended later make it reread.
    fn follow(mut self, wal: &Wal, shared: &Shared, mut seen: Lsn) -> Result<()> {
        let r = (|| {
            while !shared.stop.load(Ordering::SeqCst) && !shared.finish.load(Ordering::SeqCst) {
                if self.pending.is_some() && self.last_restart.elapsed() >= self.interval {
                    self.restartpoint(wal)?;
                }
                if self.replay_available(shared)? > 0 {
                    continue;
                }
                let flushed = wal.wait_flushed(seen, POLL);
                if flushed > seen {
                    self.rd.refresh(flushed)?;
                    seen = flushed;
                }
            }
            if shared.finish.load(Ordering::SeqCst) && !shared.stop.load(Ordering::SeqCst) {
                // Promotion: nothing is appended any more (the receiver
                // has stopped), so this is the whole local WAL.
                let flushed = wal.flushed_lsn();
                if flushed > seen {
                    self.rd.refresh(flushed)?;
                }
                self.replay_available(shared)?;
            }
            Ok(())
        })();
        if r.is_ok() {
            self.restartpoint(wal)?;
        }
        // Written under the consistent-point rule, also after a failure.
        self.pool.flush_all()?;
        r
    }
}

impl Standby {
    /// Whether the cluster's control file asks for standby mode.
    pub fn requested(
        backend: Arc<dyn StorageBackend>,
        fence: Arc<dyn FenceSource>,
    ) -> Result<bool> {
        let (_, data) = ControlFile::open(backend, fence)?;
        Ok(matches!(&data.recovery, Some(r) if r.target == RecoveryTarget::Standby))
    }

    /// Starts a standby on a cluster made for it: replays the local WAL,
    /// then keeps replaying what is appended to [`Standby::wal`]. A
    /// restartpoint is made at most once per `restartpoint_interval`
    /// (checkpoint_timeout).
    pub fn start(
        backend: Arc<dyn StorageBackend>,
        flush: Arc<dyn FlushControl>,
        cfg: WalConfig,
        nframes: usize,
        restartpoint_interval: Duration,
    ) -> Result<Self> {
        let fence: Arc<dyn FenceSource> = flush.clone();
        let (mut cf, mut data) = ControlFile::open(backend.clone(), fence.clone())?;
        let archive = match &data.recovery {
            Some(r) if r.target == RecoveryTarget::Standby => r.archive.clone(),
            _ => return Err(RecoveryError::NotStandby),
        };
        let archive = match archive {
            Some(path) => {
                Some(
                    ArchiveDir::open(&path).map_err(|source| RecoveryError::Archive {
                        path: path.clone(),
                        source,
                    })?,
                )
            }
            None => None,
        };
        // Follows the latest timeline that branched off after the data
        // files' state (DESIGN r22).
        let history = super::timeline::recovery_target(
            backend.as_ref(),
            fence.as_ref(),
            archive.as_ref(),
            data.timeline,
            data.checkpoint.max(data.backup_end),
            None,
        )?;
        if history.current() != data.timeline {
            log(
                "LOG",
                None,
                &format!(
                    "standby follows timeline {} (was {})",
                    history.current(),
                    data.timeline
                ),
            );
            data.timeline = history.current();
        }
        let cfg = WalConfig {
            timeline: data.timeline,
            ..cfg
        };
        let reader = |start: Lsn| -> Result<WalReader> {
            let rd =
                WalReader::new(backend.clone(), cfg, start, None)?.with_history(history.clone());
            Ok(match &archive {
                Some(a) => rd.with_restore(a.clone(), fence.clone()),
                None => rd,
            })
        };
        let mut rd = reader(data.checkpoint)?;
        let (redo, checkpoint_end) = match rd.next_record()? {
            Some((_, end, d)) if is_checkpoint(&d.record) => (
                checkpoint_redo(&d.record).ok_or(RecoveryError::BadCheckpoint(data.checkpoint))?,
                end,
            ),
            _ => return Err(RecoveryError::BadCheckpoint(data.checkpoint)),
        };
        data.state = DbState::InRecovery;
        cf.write(&data);
        let consistent = data.backup_end.max(checkpoint_end);
        let max_oid = data.next_oid.max(FIRST_OID);

        let disk = Arc::new(DiskManager::new(backend.clone()));
        let replay = Arc::new(ReplayFlush::new(flush, true, (cf, data), redo));
        let pool = BufferPool::new(nframes, disk.clone(), replay.clone())?;
        let shared = Arc::new(Shared::default());
        shared.progress.lock().replayed = redo;
        let mut replayer = Replayer {
            disk,
            pool,
            replay,
            fence: fence.clone(),
            rd: reader(redo)?,
            max_oid,
            max_xid: Xid::INVALID,
            pending: None,
            interval: restartpoint_interval,
            last_restart: Instant::now(),
        };
        // The local WAL first, so that the WAL can be opened at its end.
        replayer.replay_available(&shared)?;
        let (end, last) = (replayer.rd.end_lsn(), replayer.rd.last_start());
        // The current timeline's file of the last segment, if the local
        // WAL ended on an older timeline.
        super::log::fork_segment(
            backend.as_ref(),
            fence.as_ref(),
            &history,
            cfg.segment_size,
            end,
        )?;
        let wal = Arc::new(
            Wal::open_at(backend.clone(), fence.clone(), cfg, end, last, redo)?
                .with_history(history),
        );
        log(
            "LOG",
            None,
            &format!(
                "standby replayed the local WAL up to {end} on timeline {}; consistent at {consistent}",
                cfg.timeline
            ),
        );
        let handle = {
            let (wal, shared) = (wal.clone(), shared.clone());
            std::thread::Builder::new()
                .name("standby-replay".into())
                .spawn(move || {
                    let r = replayer.follow(&wal, &shared, end);
                    if let Err(e) = &r {
                        log("FATAL", None, &format!("standby replay failed: {e}"));
                        shared.progress.lock().error = Some(e.to_string());
                        shared.cv.notify_all();
                    }
                    r
                })
                .map_err(RecoveryError::Thread)?
        };
        Ok(Self {
            backend,
            fence,
            wal,
            shared,
            consistent,
            handle: Some(handle),
        })
    }

    /// The local WAL, for the WAL receiver to append to.
    pub fn wal(&self) -> &Arc<Wal> {
        &self.wal
    }

    /// End of the last record replayed.
    pub fn replayed(&self) -> Lsn {
        self.shared.progress.lock().replayed
    }

    /// Whether the data files are consistent (replay passed the base
    /// backup's end).
    pub fn consistent(&self) -> bool {
        self.replayed() >= self.consistent
    }

    /// Why replay stopped, if it failed.
    pub fn error(&self) -> Option<String> {
        self.shared.progress.lock().error.clone()
    }

    /// Waits until replay reaches `lsn` (or fails) or `timeout` elapses;
    /// returns the replay position.
    pub fn wait_replayed(&self, lsn: Lsn, timeout: Duration) -> Lsn {
        let deadline = std::time::Instant::now() + timeout;
        let mut p = self.shared.progress.lock();
        while p.replayed < lsn && p.error.is_none() {
            if self.shared.cv.wait_until(&mut p, deadline).timed_out() {
                break;
            }
        }
        p.replayed
    }

    /// Stops replay and writes the replayed pages; returns the replay
    /// error, if any.
    pub fn stop(mut self) -> Result<()> {
        self.halt()
    }

    /// Ends standby mode for a promotion (DESIGN r22): replays the rest of
    /// the local WAL, makes a last restartpoint, and replaces the standby
    /// request in the control file by a recovery to the end of the WAL on
    /// this timeline (keeping the archive), in one write. The next
    /// [`super::Engine::start`] then finishes the promotion as an archive
    /// recovery: new timeline, history file, checkpoint. A crash after the
    /// control file write still ends promoted.
    ///
    /// The WAL receiver must have been stopped. Returns the replay
    /// position. Fails, leaving the cluster a standby, when the data
    /// files are not consistent yet.
    pub fn promote(mut self) -> Result<Lsn> {
        self.shared.finish.store(true, Ordering::SeqCst);
        self.join()?;
        let replayed = self.replayed();
        if replayed < self.consistent {
            // The control file still says standby: a restart continues.
            return Err(RecoveryError::BeforeConsistent {
                stop: replayed,
                consistent: self.consistent,
            });
        }
        let (mut cf, mut data) = ControlFile::open(self.backend.clone(), self.fence.clone())?;
        let archive = data.recovery.take().and_then(|r| r.archive);
        data.recovery = Some(RecoveryRequest {
            target: RecoveryTarget::End,
            archive,
            // Not a newer timeline that some other node made meanwhile.
            timeline: Some(data.timeline),
        });
        cf.write(&data);
        Ok(replayed)
    }

    fn halt(&mut self) -> Result<()> {
        self.shared.stop.store(true, Ordering::SeqCst);
        self.join()
    }

    fn join(&mut self) -> Result<()> {
        match self.handle.take() {
            Some(h) => h
                .join()
                .map_err(|_| RecoveryError::Internal("standby replay thread panicked"))?,
            None => Ok(()),
        }
    }
}

impl Drop for Standby {
    fn drop(&mut self) {
        let _ = self.halt();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::backup::base::copy_cluster;
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::{FenceToken, FixedFence, RelFileId};
    use crate::storage::mem::MemBackend;
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::control::RecoveryRequest;
    use crate::wal::{Engine, StartOptions, initdb};

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const SEG: u64 = 64 * 1024;

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: SEG,
        }
    }

    fn engine(mem: &Arc<MemBackend>) -> Result<Engine> {
        Engine::start_with(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            32,
            StartOptions::default(),
        )
    }

    fn insert(e: &Engine, from: i64, n: i64) {
        let desc = TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap();
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        for i in from..from + n {
            let t = form_tuple(
                &desc,
                &[Value::Int8(i), Value::Text("s".repeat(200))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            heap.insert(&t).unwrap();
        }
        e.wal().flush_all();
    }

    fn count(e: &Engine) -> usize {
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        heap.scan().unwrap().inspect(|r| assert!(r.is_ok())).count()
    }

    /// A base backup of `p` marked as a standby.
    fn make_standby(p: &Engine) -> Arc<MemBackend> {
        let mem = Arc::new(MemBackend::default());
        copy_cluster(p, mem.clone()).unwrap();
        let (mut cf, mut data) =
            ControlFile::open(mem.clone(), Arc::new(FixedFence(FENCE))).unwrap();
        data.recovery = Some(RecoveryRequest {
            timeline: None,
            target: RecoveryTarget::Standby,
            archive: None,
        });
        cf.write(&data);
        mem
    }

    fn standby(mem: &Arc<MemBackend>) -> Standby {
        standby_every(mem, Duration::from_secs(3600))
    }

    fn standby_every(mem: &Arc<MemBackend>, interval: Duration) -> Standby {
        Standby::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            32,
            interval,
        )
        .unwrap()
    }

    fn wal_segments(mem: &MemBackend) -> Vec<u64> {
        let mut v: Vec<u64> = mem
            .list()
            .unwrap()
            .into_iter()
            .filter_map(|k| match k {
                crate::storage::backend::FileKey::Wal { segno, .. } => Some(segno),
                _ => None,
            })
            .collect();
        v.sort_unstable();
        v
    }

    /// Copies the primary's flushed WAL into the standby's (what the WAL
    /// receiver does over the network).
    fn ship(p: &Engine, s: &Standby) {
        let upto = p.wal().flushed_lsn();
        let mut at = s.wal().insert_lsn();
        while at < upto {
            let c = p.wal().read_flushed(at, 5000).unwrap().unwrap();
            s.wal().append_raw(at, &c).unwrap();
            s.wal().flush_all();
            at = Lsn(at.0 + c.len() as u64);
        }
    }

    /// The standby replays what it receives, survives restarts as a
    /// standby, and ends up with the primary's rows.
    #[test]
    fn replays_received_wal_across_restarts() {
        let pm = Arc::new(MemBackend::default());
        initdb(pm.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let p = engine(&pm).unwrap();
        p.create_relation(HEAP).unwrap();
        insert(&p, 0, 100);
        let sm = make_standby(&p);
        let fence = || -> Arc<dyn FenceSource> { Arc::new(FixedFence(FENCE)) };
        assert!(Standby::requested(sm.clone(), fence()).unwrap());
        assert!(!Standby::requested(pm.clone(), fence()).unwrap());
        // A normal start refuses a standby.
        assert!(matches!(engine(&sm), Err(RecoveryError::IsStandby)));

        let s = standby(&sm);
        assert!(s.consistent(), "a backup alone reaches its end");
        insert(&p, 100, 300);
        p.wal().switch_segment().unwrap();
        insert(&p, 400, 50);
        ship(&p, &s);
        let end = p.wal().flushed_lsn();
        assert_eq!(s.wait_replayed(end, Duration::from_secs(10)), end);
        assert_eq!(s.error(), None);
        s.stop().unwrap();

        // Restarted, it is still a standby and continues where it was.
        let s = standby(&sm);
        assert_eq!(s.wal().insert_lsn(), end);
        insert(&p, 450, 50);
        ship(&p, &s);
        let end = p.wal().flushed_lsn();
        assert_eq!(s.wait_replayed(end, Duration::from_secs(10)), end);
        s.stop().unwrap();

        // Without the standby request (what promotion will do), the data
        // is the primary's.
        let (mut cf, mut data) =
            ControlFile::open(sm.clone(), Arc::new(FixedFence(FENCE))).unwrap();
        data.recovery = None;
        data.backup_end = Lsn::INVALID;
        cf.write(&data);
        let s = engine(&sm).unwrap();
        assert_eq!(count(&s), 500);
        assert_eq!(count(&p), 500);
    }

    /// Replayed checkpoints become restartpoints: the control file moves
    /// forward, old segments go, and a restart replays from there.
    #[test]
    fn restartpoints_move_the_checkpoint_and_remove_segments() {
        let pm = Arc::new(MemBackend::default());
        initdb(pm.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let p = engine(&pm).unwrap();
        p.create_relation(HEAP).unwrap();
        insert(&p, 0, 10);
        let sm = make_standby(&p);
        let first = ControlFile::open(sm.clone(), Arc::new(FixedFence(FENCE)))
            .unwrap()
            .1;

        let s = standby_every(&sm, Duration::ZERO);
        // As a connected WAL sender would, keep the primary's segments.
        p.wal().hold(99, Some(0));
        for round in 0..4 {
            insert(&p, 10 + round * 100, 100);
            p.wal().switch_segment().unwrap();
            p.checkpoint().unwrap();
        }
        ship(&p, &s);
        let end = p.wal().flushed_lsn();
        assert_eq!(s.wait_replayed(end, Duration::from_secs(10)), end);
        // The last checkpoint's restartpoint happens on the next pass.
        let primary_redo = p.control_data().redo;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let data = ControlFile::open(sm.clone(), Arc::new(FixedFence(FENCE)))
                .unwrap()
                .1;
            if data.redo == primary_redo {
                assert!(data.checkpoint > first.checkpoint);
                // The replayed rows' xid is not handed out again.
                assert!(first.next_xid <= Xid(7), "{first:?}");
                assert!(data.next_xid > Xid(7), "{data:?}");
                break;
            }
            assert!(Instant::now() < deadline, "{data:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
        let segs = wal_segments(&sm);
        assert_eq!(
            segs.first().copied(),
            Some(primary_redo.0 / SEG),
            "older segments removed: {segs:?}"
        );
        s.stop().unwrap();

        // A restart starts from the restartpoint and keeps following.
        let s = standby(&sm);
        assert_eq!(s.wal().insert_lsn(), end);
        insert(&p, 1000, 10);
        ship(&p, &s);
        let end = p.wal().flushed_lsn();
        assert_eq!(s.wait_replayed(end, Duration::from_secs(10)), end);
        s.stop().unwrap();
        let (mut cf, mut data) =
            ControlFile::open(sm.clone(), Arc::new(FixedFence(FENCE))).unwrap();
        data.recovery = None;
        data.backup_end = Lsn::INVALID;
        cf.write(&data);
        assert_eq!(count(&engine(&sm).unwrap()), 420);
    }

    /// Promotion replays what was received, and the next start continues
    /// on a new timeline with a history file; the cluster is no standby
    /// any more.
    #[test]
    fn promotion_ends_on_a_new_timeline() {
        let pm = Arc::new(MemBackend::default());
        initdb(pm.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let p = engine(&pm).unwrap();
        p.create_relation(HEAP).unwrap();
        insert(&p, 0, 100);
        let sm = make_standby(&p);
        let s = standby(&sm);
        // As a connected WAL sender would, keep the primary's segments.
        p.wal().hold(99, Some(0));
        insert(&p, 100, 200);
        p.checkpoint().unwrap();
        insert(&p, 300, 50);
        ship(&p, &s);
        // Not waiting for replay: promotion replays the rest itself.
        let end = p.wal().flushed_lsn();
        assert_eq!(s.promote().unwrap(), end);

        let fence = || -> Arc<dyn FenceSource> { Arc::new(FixedFence(FENCE)) };
        assert!(!Standby::requested(sm.clone(), fence()).unwrap());
        let data = ControlFile::open(sm.clone(), fence()).unwrap().1;
        assert_eq!(
            data.recovery,
            Some(RecoveryRequest {
                target: RecoveryTarget::End,
                archive: None,
                timeline: Some(1),
            })
        );
        assert_eq!(data.timeline, 1);

        let e = engine(&sm).unwrap();
        let info = e.recovery_info().unwrap();
        assert_eq!((info.stop, info.timeline), (end, 2));
        assert_eq!(count(&e), 350);
        let data = e.control_data();
        assert_eq!((data.timeline, data.recovery.clone()), (2, None));
        let h = crate::wal::timeline::load(sm.as_ref(), fence().as_ref(), None, 2).unwrap();
        assert_eq!(h.switch_point(1), Some(end));
        // Writable on the new timeline, and still there after a restart.
        insert(&e, 350, 50);
        e.shutdown().unwrap();
        drop(e);
        assert_eq!(count(&engine(&sm).unwrap()), 400);
    }

    #[test]
    fn only_a_standby_starts_as_one() {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        assert!(matches!(
            Standby::start(
                mem,
                Arc::new(SingleModeFlush::new(FENCE)),
                cfg(),
                32,
                Duration::ZERO
            ),
            Err(RecoveryError::NotStandby)
        ));
    }
}
