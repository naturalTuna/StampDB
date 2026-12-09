//! Cluster creation, startup with crash recovery, and checkpoints.
//!
//! Recovery is redo only (DESIGN r6): starting at the redo point of the
//! latest checkpoint, every record is replayed. A block whose record carries
//! a full image (or rebuilds the page) is overwritten without reading the
//! page from disk, so a torn page is never read. Other blocks are redone
//! only if the page LSN is below the record's end. Afterwards all pages are
//! flushed and an end-of-recovery checkpoint is written.
//!
//! A checkpoint (fuzzy, as in PostgreSQL): take the current insert position
//! as the redo point, write every dirty page, log a CHECKPOINT record
//! carrying the redo point, flush the WAL, and record both in the control
//! file.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use super::archive::ArchiveDir;
use super::control::{ControlData, ControlFile, DbState, RecoveryTarget};
use super::log::{Wal, WalConfig, WalReader, xlog_info};
use super::record::{Record, RmgrId};
use super::{WalError, fatal};
use crate::access::{RedoError, redo_page};
use crate::buffer::{BufferError, BufferPool, BufferTag, FlushControl};
use crate::storage::StorageError;
use crate::storage::backend::{FenceSource, FileKey, RelFileId, StorageBackend};
use crate::storage::disk::DiskManager;
use crate::storage::page::Lsn;
use crate::txn::{LocalTxnManager, TxnError, Xid};

/// First OID handed out for user objects; lower ones are reserved for the
/// system (as in PostgreSQL).
pub const FIRST_OID: u32 = 16384;

/// OIDs reserved per NEXTOID record.
const OID_PREFETCH: u32 = 8192;

/// OID counter state.
#[derive(Debug)]
struct OidState {
    next: u32,
    /// Upper bound already logged (or recorded in the control file).
    logged_upto: u32,
}

/// `info` values of the Smgr resource manager.
pub mod smgr_info {
    /// Main data: relation file id (u32 LE).
    pub const CREATE: u8 = 0;
}

/// Errors from startup, recovery, and checkpoints.
#[derive(Debug, thiserror::Error)]
pub enum RecoveryError {
    #[error(transparent)]
    Wal(#[from] WalError),

    #[error(transparent)]
    Buffer(#[from] BufferError),

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Redo(#[from] RedoError),

    #[error("checkpoint record at {0:?} not found or invalid")]
    BadCheckpoint(Lsn),

    #[error("record {0:?} is malformed")]
    BadRecord(Lsn),

    #[error(transparent)]
    Txn(#[from] TxnError),

    #[error("checkpoint could not write {0} pages (flush deferred)")]
    CheckpointDeferred(usize),

    #[error("internal error: {0}")]
    Internal(&'static str),

    #[error("WAL archive {path}: {source}")]
    Archive {
        path: String,
        source: std::io::Error,
    },

    #[error("recovery ended at {0} before the configured recovery target was reached")]
    TargetNotReached(Lsn),

    #[error(
        "recovery stopped at {stop}, before the consistent point {consistent} (end of the base backup)"
    )]
    BeforeConsistent { stop: Lsn, consistent: Lsn },

    #[error(
        "new timeline {timeline} {} (WAL end {end}); the standby needs a new base backup",
        match .switch {
            Some(sp) => format!("forked off this standby's timeline {} at {sp}, before the end of its WAL", .ours),
            None => format!("is not a child of this standby's timeline {}", .ours),
        }
    )]
    Diverged {
        timeline: u32,
        ours: u32,
        end: Lsn,
        switch: Option<Lsn>,
    },

    #[error("the cluster is a standby: start it in standby mode")]
    IsStandby,

    #[error("the cluster is not a standby")]
    NotStandby,

    #[error("could not start a thread: {0}")]
    Thread(std::io::Error),
}

/// Result alias for this module.
pub type Result<T> = std::result::Result<T, RecoveryError>;

/// Creates a new cluster: an empty WAL with an initial checkpoint and the
/// control file (initdb).
pub fn initdb(
    backend: Arc<dyn StorageBackend>,
    fence: Arc<dyn FenceSource>,
    cfg: WalConfig,
) -> Result<()> {
    // The commit log's file exists from the start; its pages are created
    // (and logged) as xids are assigned.
    backend.create(
        crate::storage::backend::FileKey::Relation(crate::txn::clog::CLOG_REL),
        fence.fence_token(),
    )?;
    let wal = Wal::create(backend.clone(), fence.clone(), cfg)?;
    let redo = wal.begin_checkpoint();
    let (start, end) = wal.insert(&checkpoint_record(redo))?;
    wal.flush_to(end);
    ControlFile::create(
        backend,
        fence,
        &ControlData {
            state: DbState::Shutdown,
            timeline: cfg.timeline,
            checkpoint: start,
            redo,
            next_xid: Xid::FIRST,
            next_oid: FIRST_OID,
            backup_end: Lsn::INVALID,
            recovery: None,
            epoch: 0,
        },
    )?;
    Ok(())
}

/// How often a checkpoint writes again after waiting for readers.
const CHECKPOINT_ROUNDS: usize = 20;

/// Options of [`Engine::start_with`].
#[derive(Debug, Clone, Copy, Default)]
pub struct StartOptions {
    /// Keep every WAL segment (no removal at checkpoints) until
    /// [`Wal::set_floor`] says otherwise: archive_mode=on, whose archiver
    /// sets the floor once segments are archived.
    pub keep_wal: bool,
    /// The epoch of the writer lease this start runs under (ha mode):
    /// logged as an EPOCH record once recovery has found the end of the
    /// WAL, and recorded in the control file by the end-of-recovery
    /// checkpoint.
    pub epoch: Option<u64>,
}

/// What the startup recovery of a base backup or a requested recovery
/// did (DESIGN r16).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryInfo {
    /// Where replay stopped: the next record would have started here.
    pub stop: Lsn,
    /// The new timeline the cluster continues on.
    pub timeline: u32,
}

/// A running storage engine: buffer pool with WAL, and the control file.
///
/// Dropping it without [`Engine::shutdown`] flushes nothing, which behaves
/// like a crash; the next [`Engine::start`] recovers.
#[derive(Debug)]
pub struct Engine {
    backend: Arc<dyn StorageBackend>,
    disk: Arc<DiskManager>,
    pool: Arc<BufferPool>,
    wal: Arc<Wal>,
    txn: Arc<LocalTxnManager>,
    oids: Mutex<OidState>,
    control: Mutex<(ControlFile, ControlData)>,
    /// Serializes checkpoints.
    checkpoint_lock: Mutex<()>,
    /// Insert position right after the last running-transactions record.
    running_logged: AtomicU64,
    recovered: Option<RecoveryInfo>,
}

impl Engine {
    /// Starts the engine on an initialized cluster, replaying WAL from the
    /// latest checkpoint's redo point.
    ///
    /// The WAL timeline is the control file's (`cfg.timeline` is ignored).
    /// If the control file carries a recovery request or a base backup's
    /// end (DESIGN r16), this is an archive recovery: segments come from
    /// the archive when it has them, replay stops at the target, must have
    /// passed the backup's end, and the cluster continues on a new
    /// timeline; the end-of-recovery checkpoint clears the request.
    pub fn start(
        backend: Arc<dyn StorageBackend>,
        flush: Arc<dyn FlushControl>,
        cfg: WalConfig,
        nframes: usize,
    ) -> Result<Self> {
        Self::start_with(backend, flush, cfg, nframes, StartOptions::default())
    }

    /// [`Engine::start`] with options.
    pub fn start_with(
        backend: Arc<dyn StorageBackend>,
        flush: Arc<dyn FlushControl>,
        cfg: WalConfig,
        nframes: usize,
        opts: StartOptions,
    ) -> Result<Self> {
        let fence: Arc<dyn FenceSource> = flush.clone();
        let (mut cf, mut data) = ControlFile::open(backend.clone(), fence.clone())?;
        if matches!(&data.recovery, Some(r) if r.target == RecoveryTarget::Standby) {
            return Err(RecoveryError::IsStandby);
        }
        let mut cfg = WalConfig {
            timeline: data.timeline,
            ..cfg
        };
        let archive_recovery = data.recovery.is_some() || data.backup_end != Lsn::INVALID;
        let target = data.recovery.as_ref().map(|r| r.target);
        let archive = match data.recovery.as_ref().and_then(|r| r.archive.as_deref()) {
            Some(path) => {
                Some(
                    ArchiveDir::open(path).map_err(|source| RecoveryError::Archive {
                        path: path.to_owned(),
                        source,
                    })?,
                )
            }
            None => None,
        };
        // The timeline to follow and which file holds each segment.
        let mut history = if archive_recovery {
            super::timeline::recovery_target(
                backend.as_ref(),
                fence.as_ref(),
                archive.as_ref(),
                data.timeline,
                data.checkpoint.max(data.backup_end),
                data.recovery.as_ref().and_then(|r| r.timeline),
            )?
        } else {
            super::timeline::load(backend.as_ref(), fence.as_ref(), None, data.timeline)?
        };
        let reader = |start: Lsn| -> Result<WalReader> {
            let rd =
                WalReader::new(backend.clone(), cfg, start, None)?.with_history(history.clone());
            Ok(match &archive {
                Some(a) => rd.with_restore(a.clone(), fence.clone()),
                None => rd,
            })
        };

        // The checkpoint record names the redo point.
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

        // Replay with an unlogged pool: the WAL being replayed is already
        // durable, so WAL-before-data holds trivially.
        let disk = Arc::new(DiskManager::new(backend.clone()));
        let mut max_oid = data.next_oid.max(FIRST_OID);
        let replay = Arc::new(ReplayFlush {
            inner: flush.clone(),
            track: archive_recovery,
            control: Mutex::new((cf, data)),
            replayed: AtomicU64::new(redo.0),
        });
        let replayed = {
            let pool = BufferPool::new(nframes, disk.clone(), replay.clone())?;
            let mut rd = reader(redo)?;
            let mut max_xid = Xid::INVALID;
            let (mut end, mut last) = (redo, Lsn::INVALID);
            let mut reached = false;
            while let Some((start, rec_end, d)) = rd.next_record()? {
                if stops_before(target, start, &d.record) {
                    reached = true;
                    break;
                }
                max_xid = max_xid.max(d.record.xid);
                replay_record(
                    &disk,
                    &pool,
                    &replay,
                    &d.record,
                    start,
                    rec_end,
                    fence.as_ref(),
                    &mut max_oid,
                )?;
                (end, last) = (rd.end_lsn(), rd.last_start());
                replay.replayed.store(end.0, Ordering::SeqCst);
                if stops_after(target, &d.record) {
                    reached = true;
                    break;
                }
            }
            // WAL that ends exactly at an LSN target has reached it.
            reached |= matches!(target, Some(RecoveryTarget::Lsn(t)) if end >= t);
            if archive_recovery {
                // Fail before writing the replayed pages, so that a retry
                // with another target can still stop early.
                if matches!(target, Some(t) if t != RecoveryTarget::End) && !reached {
                    return Err(RecoveryError::TargetNotReached(end));
                }
                let consistent = replay.control.lock().1.backup_end.max(checkpoint_end);
                if end < consistent {
                    return Err(RecoveryError::BeforeConsistent {
                        stop: end,
                        consistent,
                    });
                }
            }
            pool.flush_all()?;
            (end, last, max_xid)
        };
        let (end, last, max_xid) = replayed;
        let Ok(replay) = Arc::try_unwrap(replay) else {
            return Err(RecoveryError::Internal("replay pool still referenced"));
        };
        let (cf, mut data) = replay.control.into_inner();
        // Xids seen in WAL may be newer than the control file's value.
        let next_xid = data.next_xid.max(max_xid.next());

        let mut recovered = None;
        if archive_recovery {
            let archived = match &archive {
                Some(a) => a.max_timeline().map_err(|source| RecoveryError::Archive {
                    path: a.path().display().to_string(),
                    source,
                })?,
                None => None,
            };
            let local = super::timeline::max_local_timeline(backend.as_ref())?;
            let timeline = history
                .current()
                .max(archived.unwrap_or(0))
                .max(local.unwrap_or(0))
                + 1;
            history = history.child(timeline, end, &switch_reason(target));
            super::log::fork_segment(
                backend.as_ref(),
                fence.as_ref(),
                &history,
                cfg.segment_size,
                end,
            )?;
            // Before the control file names the new timeline.
            super::timeline::write(backend.as_ref(), fence.as_ref(), &history)?;
            cfg.timeline = timeline;
            data.timeline = timeline;
            data.backup_end = Lsn::INVALID;
            data.recovery = None;
            recovered = Some(RecoveryInfo {
                stop: end,
                timeline,
            });
        }

        let wal = Arc::new(Wal::open_on(
            backend.clone(),
            fence.clone(),
            cfg,
            history.clone(),
            end,
            last,
            redo,
        )?);
        if opts.keep_wal {
            // Until the archiver has looked at them.
            wal.set_floor(0);
        }
        let pool = Arc::new(BufferPool::new(nframes, disk.clone(), flush)?.with_wal(wal.clone()));
        let txn = Arc::new(LocalTxnManager::new(pool.clone(), next_xid)?);
        let engine = Self {
            backend: backend.clone(),
            disk,
            pool,
            wal,
            txn,
            oids: Mutex::new(OidState {
                next: max_oid,
                logged_upto: max_oid,
            }),
            control: Mutex::new((cf, data)),
            checkpoint_lock: Mutex::new(()),
            running_logged: AtomicU64::new(0),
            recovered,
        };
        if let Some(epoch) = opts.epoch {
            // At every start, so that no crash can leave an epoch that
            // the control file has and the WAL does not.
            engine.wal.insert(&epoch_record(epoch))?;
            engine.control.lock().1.epoch = epoch;
        }
        // End-of-recovery checkpoint: every replayed page is on disk now.
        // For an archive recovery this also records the new timeline and
        // clears the request, in one control file write.
        engine.checkpoint()?;
        if recovered.is_some() {
            // Segments of abandoned timelines, and older copies of segments
            // the new history reads from a newer timeline, are no longer
            // needed (DESIGN r22).
            remove_unused_segments(backend.as_ref(), fence.as_ref(), &history, cfg.segment_size)?;
        }
        Ok(engine)
    }

    /// The storage of the data directory.
    pub fn backend(&self) -> &Arc<dyn StorageBackend> {
        &self.backend
    }

    /// What the startup recovery did, if it was an archive recovery.
    pub fn recovery_info(&self) -> Option<RecoveryInfo> {
        self.recovered
    }

    pub fn pool(&self) -> &Arc<BufferPool> {
        &self.pool
    }

    pub fn wal(&self) -> &Arc<Wal> {
        &self.wal
    }

    /// The transaction manager.
    pub fn txn(&self) -> &Arc<LocalTxnManager> {
        &self.txn
    }

    /// Current control file contents.
    pub fn control_data(&self) -> ControlData {
        self.control.lock().1.clone()
    }

    /// Allocates a new OID (never reused, even after a crash, once anything
    /// logged after it is durable).
    pub fn allocate_oid(&self) -> Result<u32> {
        let mut o = self.oids.lock();
        if o.next >= o.logged_upto {
            let upto = o.next + OID_PREFETCH;
            let mut rec = Record::new(RmgrId::Xlog, xlog_info::NEXTOID);
            rec.main = upto.to_le_bytes().to_vec();
            self.wal.insert(&rec)?;
            o.logged_upto = upto;
        }
        let oid = o.next;
        o.next += 1;
        Ok(oid)
    }

    /// Creates an empty relation file and logs it, so recovery recreates
    /// the file if it is lost.
    pub fn create_relation(&self, rel: RelFileId) -> Result<()> {
        self.disk.create_relation(rel, self.pool.fence_token())?;
        let mut rec = Record::new(RmgrId::Smgr, smgr_info::CREATE);
        rec.main = rel.0.to_le_bytes().to_vec();
        self.wal.insert(&rec)?;
        Ok(())
    }

    /// Logs the transactions running now (PostgreSQL's LogStandbySnapshot),
    /// so a reader following the WAL can build snapshots. Returns the
    /// record's end.
    pub fn log_running_xacts(&self) -> Result<Lsn> {
        let (_, end) = self.wal.insert(&self.txn.running_xacts().to_record())?;
        self.running_logged.fetch_max(end.0, Ordering::SeqCst);
        Ok(end)
    }

    /// Whether WAL was written since the last running-transactions record
    /// (a new one would say something new).
    pub fn running_xacts_stale(&self) -> bool {
        self.wal.insert_lsn().0 != self.running_logged.load(Ordering::SeqCst)
    }

    /// Runs a checkpoint and returns its redo point.
    pub fn checkpoint(&self) -> Result<Lsn> {
        Ok(self.checkpoint_control()?.redo)
    }

    /// Runs a checkpoint and returns the control data it recorded (its
    /// location and redo point; a base backup starts from it).
    pub fn checkpoint_control(&self) -> Result<ControlData> {
        let _serial = self.checkpoint_lock.lock();
        let redo = self.wal.begin_checkpoint();
        // At the redo point, where a reader starting from this checkpoint
        // begins: it has a snapshot as soon as it has read this.
        self.log_running_xacts()?;
        // Pages newer than what a reader on the shared storage has
        // replayed are deferred: wait for the readers (those that stay
        // behind are excluded) and write again. Pages dirtied meanwhile
        // may need another round.
        let mut rounds = 0;
        loop {
            let stats = self.pool.write_all()?;
            if stats.deferred == 0 {
                break;
            }
            rounds += 1;
            if rounds > CHECKPOINT_ROUNDS || self.wal.readers().count() == 0 {
                return Err(RecoveryError::CheckpointDeferred(stats.deferred));
            }
            self.wal.flush_all();
            self.wal.readers().wait_for(self.wal.flushed_lsn());
        }
        if let Err(e) = self.pool.sync_pending() {
            fatal("data file fsync failed during checkpoint", &e);
        }
        let (start, end) = self.wal.insert(&checkpoint_record(redo))?;
        self.wal.flush_to(end);
        let mut ctl = self.control.lock();
        ctl.1.state = DbState::InProduction;
        ctl.1.checkpoint = start;
        ctl.1.redo = redo;
        ctl.1.next_xid = self.txn.next_xid();
        ctl.1.next_oid = self.oids.lock().logged_upto;
        let data = ctl.1.clone();
        ctl.0.write(&data);
        drop(ctl);
        // Segments before the redo point are no longer needed.
        self.wal.remove_segments_before(redo)?;
        Ok(data)
    }

    /// Checkpoints and marks the cluster cleanly shut down. Background
    /// threads must be stopped first.
    pub fn shutdown(&self) -> Result<()> {
        self.checkpoint()?;
        let mut ctl = self.control.lock();
        ctl.1.state = DbState::Shutdown;
        let data = ctl.1.clone();
        ctl.0.write(&data);
        Ok(())
    }
}

/// Replays one record of a recovery or a standby: applies it, tracks the
/// OID counter, and drops the relations its commit deletes.
#[allow(clippy::too_many_arguments)]
pub(super) fn replay_record(
    disk: &DiskManager,
    pool: &BufferPool,
    replay: &ReplayFlush,
    rec: &Record,
    start: Lsn,
    end: Lsn,
    fence: &dyn FenceSource,
    max_oid: &mut u32,
) -> Result<()> {
    if rec.rmgr == RmgrId::Xlog && rec.info == xlog_info::NEXTOID {
        let b: [u8; 4] = rec
            .main
            .as_slice()
            .try_into()
            .map_err(|_| RecoveryError::BadRecord(start))?;
        *max_oid = (*max_oid).max(u32::from_le_bytes(b));
    }
    apply(disk, pool, rec, start, end, fence)?;
    let dropped = crate::txn::clog::dropped_rels(rec);
    if !dropped.is_empty() {
        // Deleting files moves the data past this record.
        replay.reached(end);
    }
    for rel in dropped {
        pool.remove_relation(rel)?;
    }
    Ok(())
}

/// Replays one record.
fn apply(
    disk: &DiskManager,
    pool: &BufferPool,
    rec: &Record,
    start: Lsn,
    end: Lsn,
    fence: &dyn FenceSource,
) -> Result<()> {
    match rec.rmgr {
        RmgrId::Smgr => {
            let rel = rel_from_main(rec).ok_or(RecoveryError::BadRecord(start))?;
            if disk.nblocks(rel).is_err() {
                disk.create_relation(rel, fence.fence_token())?;
            }
            return Ok(());
        }
        RmgrId::Xlog
            if matches!(
                rec.info,
                xlog_info::CHECKPOINT | xlog_info::NEXTOID | xlog_info::SWITCH | xlog_info::EPOCH
            ) =>
        {
            return Ok(());
        }
        _ => {}
    }
    for (idx, b) in rec.blocks.iter().enumerate() {
        // A relation dropped later in the WAL may already be gone: recreate
        // it so replay can continue; the later commit record deletes it.
        if matches!(disk.nblocks(b.rel), Err(ref e) if super::is_not_found(e)) {
            disk.create_relation(b.rel, fence.fence_token())?;
        }
        // Blocks extended but never written before the crash: re-extend.
        while disk.nblocks(b.rel)? <= b.blk.0 {
            drop(pool.extend(b.rel)?);
        }
        let tag = BufferTag {
            rel: b.rel,
            blk: b.blk,
        };
        let pin = if b.image.is_some() || b.will_init {
            pool.fetch_for_overwrite(tag)?
        } else {
            pool.fetch(tag)?
        };
        let mut page = pin.write();
        if redo_page(rec, idx, end, &mut page)? {
            page.mark_dirty();
        }
    }
    Ok(())
}

/// The flush gate of the replay pool. In an archive recovery it keeps the
/// control file's consistent point (`backup_end`, PostgreSQL's
/// minRecoveryPoint) at or past every page written and file deleted, before
/// the write: once the data files have moved past an LSN, no later recovery
/// of them may stop before it.
#[derive(Debug)]
pub(super) struct ReplayFlush {
    inner: Arc<dyn FlushControl>,
    track: bool,
    pub(super) control: Mutex<(ControlFile, ControlData)>,
    /// End of the last record replayed.
    pub(super) replayed: AtomicU64,
}

impl ReplayFlush {
    pub(super) fn new(
        inner: Arc<dyn FlushControl>,
        track: bool,
        control: (ControlFile, ControlData),
        replayed: Lsn,
    ) -> Self {
        Self {
            inner,
            track,
            control: Mutex::new(control),
            replayed: AtomicU64::new(replayed.0),
        }
    }

    /// The data files are about to reflect WAL up to `lsn`.
    fn reached(&self, lsn: Lsn) {
        if !self.track {
            return;
        }
        let mut c = self.control.lock();
        if lsn > c.1.backup_end {
            // Advance to the replay position, so that following writes of
            // older pages need no control file update.
            c.1.backup_end = lsn.max(Lsn(self.replayed.load(Ordering::SeqCst)));
            let data = c.1.clone();
            c.0.write(&data);
        }
    }
}

impl FenceSource for ReplayFlush {
    fn fence_token(&self) -> crate::storage::backend::FenceToken {
        self.inner.fence_token()
    }
}

impl FlushControl for ReplayFlush {
    fn may_flush(&self, tag: BufferTag, page_lsn: Lsn) -> bool {
        if !self.inner.may_flush(tag, page_lsn) {
            return false;
        }
        self.reached(page_lsn);
        true
    }
}

/// Whether replay stops before the record starting at `start`.
fn stops_before(target: Option<RecoveryTarget>, start: Lsn, rec: &Record) -> bool {
    match target {
        Some(RecoveryTarget::Lsn(t)) => start >= t,
        Some(RecoveryTarget::Time(t)) => {
            crate::txn::clog::outcome_time(rec).is_some_and(|time| time > t)
        }
        _ => false,
    }
}

/// Removes every WAL segment file that is not the one `history` reads for
/// its segment number (the newest timeline with a file for it).
pub(super) fn remove_unused_segments(
    backend: &dyn StorageBackend,
    fence: &dyn FenceSource,
    history: &super::TimelineHistory,
    segment_size: u64,
) -> Result<()> {
    let keys = backend.list()?;
    let present: std::collections::HashSet<FileKey> = keys.iter().copied().collect();
    for key in keys {
        let FileKey::Wal { timeline, segno } = key else {
            continue;
        };
        let used = history
            .timelines_for_segment(segno, segment_size)
            .into_iter()
            .map(|(tl, _)| tl)
            .find(|&tl| {
                present.contains(&FileKey::Wal {
                    timeline: tl,
                    segno,
                })
            });
        if used != Some(timeline) {
            backend.remove(key, fence.fence_token())?;
        }
    }
    Ok(())
}

/// The reason recorded in the history file for a recovery that stopped
/// at `target` (PostgreSQL's wording where it has one).
fn switch_reason(target: Option<RecoveryTarget>) -> String {
    match target {
        None | Some(RecoveryTarget::End | RecoveryTarget::Standby) => {
            "no recovery target specified".to_owned()
        }
        Some(RecoveryTarget::Lsn(l)) => format!("before {l}"),
        Some(RecoveryTarget::Xid(x)) => format!("after transaction {}", x.0),
        Some(RecoveryTarget::Time(t)) => {
            format!("before {}", crate::sql::datum::format_timestamp(t))
        }
    }
}

/// Whether replay stops after applying `rec`.
fn stops_after(target: Option<RecoveryTarget>, rec: &Record) -> bool {
    matches!(target, Some(RecoveryTarget::Xid(x)) if rec.xid == x && crate::txn::clog::is_outcome(rec))
}

fn checkpoint_record(redo: Lsn) -> Record {
    let mut rec = Record::new(RmgrId::Xlog, xlog_info::CHECKPOINT);
    rec.main = redo.0.to_le_bytes().to_vec();
    rec
}

pub(crate) fn is_checkpoint(rec: &Record) -> bool {
    rec.rmgr == RmgrId::Xlog && rec.info == xlog_info::CHECKPOINT
}

pub(crate) fn checkpoint_redo(rec: &Record) -> Option<Lsn> {
    let b: [u8; 8] = rec.main.as_slice().try_into().ok()?;
    Some(Lsn(u64::from_le_bytes(b)))
}

fn epoch_record(epoch: u64) -> Record {
    let mut rec = Record::new(RmgrId::Xlog, xlog_info::EPOCH);
    rec.main = epoch.to_le_bytes().to_vec();
    rec
}

/// The epoch an EPOCH record announces: the lease its writer started
/// under.
pub fn record_epoch(rec: &Record) -> Option<u64> {
    if rec.rmgr != RmgrId::Xlog || rec.info != xlog_info::EPOCH {
        return None;
    }
    let b: [u8; 8] = rec.main.as_slice().try_into().ok()?;
    Some(u64::from_le_bytes(b))
}

fn rel_from_main(rec: &Record) -> Option<RelFileId> {
    let b: [u8; 4] = rec.main.as_slice().try_into().ok()?;
    Some(RelFileId(u32::from_le_bytes(b)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::btree::BTree;
    use crate::access::btree::key::encode_key;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{Tid, TupleDesc, TupleHeader, deform_tuple, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::{FenceToken, FileKey, FixedFence, StorageBackend};
    use crate::storage::mem::MemBackend;
    use crate::storage::page::{BlockNumber, PAGE_SIZE};
    use crate::txn::CommandId;
    use crate::types::{DataType, Value};
    use std::collections::BTreeSet;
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

    fn fresh() -> Arc<MemBackend> {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        mem
    }

    fn start(mem: &Arc<MemBackend>, frames: usize) -> Engine {
        Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            frames,
        )
        .unwrap()
    }

    fn desc() -> TupleDesc {
        TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap()
    }

    /// The running-transactions record at `lsn`.
    fn running_at(mem: &Arc<MemBackend>, lsn: Lsn) -> crate::txn::RunningXacts {
        let mut rd = WalReader::new(mem.clone(), cfg(), lsn, None).unwrap();
        let (start, _, d) = rd.next_record().unwrap().unwrap();
        assert_eq!(start, lsn);
        crate::txn::RunningXacts::from_record(&d.record).unwrap()
    }

    fn start_at_epoch(mem: &Arc<MemBackend>, epoch: Option<u64>) -> Engine {
        Engine::start_with(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            32,
            StartOptions {
                epoch,
                ..StartOptions::default()
            },
        )
        .unwrap()
    }

    /// The epochs announced in the WAL from `from` on.
    fn epochs_from(mem: &Arc<MemBackend>, from: Lsn) -> Vec<u64> {
        let mut rd = WalReader::new(mem.clone(), cfg(), from, None).unwrap();
        let mut found = Vec::new();
        while let Some((_, _, d)) = rd.next_record().unwrap() {
            found.extend(record_epoch(&d.record));
        }
        found
    }

    #[test]
    fn a_start_under_a_lease_logs_its_epoch() {
        let mem = fresh();
        let from = ControlFile::read(mem.as_ref()).unwrap().checkpoint;
        // Without a lease (single mode) nothing is logged.
        let e = start(&mem, 32);
        assert_eq!(e.control_data().epoch, 0);
        drop(e);
        assert!(epochs_from(&mem, from).is_empty());

        let e = start_at_epoch(&mem, Some(3));
        assert_eq!(e.control_data().epoch, 3);
        assert_eq!(ControlFile::read(mem.as_ref()).unwrap().epoch, 3);
        let before_redo = e.control_data().redo;
        drop(e);
        assert_eq!(epochs_from(&mem, from), [3]);
        assert!(
            epochs_from(&mem, before_redo).is_empty(),
            "logged before the end-of-recovery checkpoint's redo point"
        );

        // Every start logs it, also at an unchanged epoch; recovery reads
        // over the records.
        let e = start_at_epoch(&mem, Some(3));
        drop(e);
        let e = start_at_epoch(&mem, Some(4));
        assert_eq!(e.control_data().epoch, 4);
        drop(e);
        assert_eq!(epochs_from(&mem, from), [3, 3, 4]);
        // A start without a lease keeps the recorded epoch.
        let e = start(&mem, 32);
        assert_eq!(e.control_data().epoch, 4);
    }

    #[test]
    fn a_checkpoint_logs_the_running_transactions_at_its_redo_point() {
        use crate::txn::{TransactionManager, XidStatus};
        let mem = fresh();
        let (a, b, c) = {
            let e = start(&mem, 32);
            let tm = e.txn();
            let a = tm.assign_xid().unwrap();
            let b = tm.assign_xid().unwrap();
            let c = tm.assign_xid().unwrap();
            tm.commit(b).unwrap();
            let redo = e.checkpoint().unwrap();
            let r = running_at(&mem, redo);
            assert_eq!((r.next_xid, r.oldest()), (c.next(), a));
            assert_eq!(r.xids, [a, c], "b has finished");
            assert!(e.running_xacts_stale(), "the checkpoint record follows");
            let end = e.log_running_xacts().unwrap();
            assert_eq!(end, e.wal().insert_lsn());
            assert!(!e.running_xacts_stale());
            tm.commit(c).unwrap();
            assert!(e.running_xacts_stale());
            (a, b, c)
        };
        // Recovery reads over the records; the checkpoint that ends it
        // says that nothing runs any more.
        let e = start(&mem, 32);
        let r = running_at(&mem, e.control_data().redo);
        assert_eq!(r.next_xid, c.next());
        assert!(r.xids.is_empty());
        assert_eq!(e.txn().status(a).unwrap(), XidStatus::Aborted);
        assert_eq!(e.txn().status(b).unwrap(), XidStatus::Committed);
        assert_eq!(e.txn().status(c).unwrap(), XidStatus::Committed);
    }

    fn key(id: i64) -> Vec<u8> {
        let mut k = Vec::new();
        encode_key(&[DataType::Int8], &[Value::Int8(id)], &mut k).unwrap();
        k
    }

    fn create_tables(e: &Engine) {
        e.create_relation(HEAP).unwrap();
        e.create_relation(IDX).unwrap();
        BTree::create(IDX, e.pool().clone()).unwrap();
    }

    /// Inserts rows `ids` into the heap and the index.
    fn load(e: &Engine, ids: std::ops::Range<i64>) -> Vec<Tid> {
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let tree = BTree::open(IDX, e.pool().clone()).unwrap();
        ids.map(|i| {
            let t = form_tuple(
                &desc(),
                &[Value::Int8(i), Value::Text("r".repeat(120))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            let tid = heap.insert(&t).unwrap();
            tree.insert(&key(i), tid).unwrap();
            tid
        })
        .collect()
    }

    /// Checks heap and index agree and returns the ids present in both.
    fn verify(e: &Engine) -> BTreeSet<i64> {
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let tree = BTree::open(IDX, e.pool().clone()).unwrap();
        let heap_ids: BTreeSet<i64> = heap
            .scan()
            .unwrap()
            .map(|r| match deform_tuple(&desc(), &r.unwrap().1).unwrap()[0] {
                Value::Int8(i) => i,
                _ => panic!("bad row"),
            })
            .collect();
        let entries: Vec<(Vec<u8>, Tid)> = tree
            .scan(Bound::Unbounded, Bound::Unbounded)
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert!(entries.windows(2).all(|w| w[0] < w[1]), "index sorted");
        let mut index_ids = BTreeSet::new();
        for (k, tid) in &entries {
            let row = heap
                .fetch(*tid)
                .unwrap()
                .expect("index points at a heap row");
            let Value::Int8(id) = deform_tuple(&desc(), &row).unwrap()[0] else {
                panic!("bad row");
            };
            assert_eq!(*k, key(id), "index key matches heap row");
            index_ids.insert(id);
        }
        // The index may only lack the very last row (crash between the
        // heap insert and the index insert).
        assert!(index_ids.is_subset(&heap_ids));
        assert!(heap_ids.len() - index_ids.len() <= 1);
        index_ids
    }

    #[test]
    fn initdb_then_clean_restart() {
        let mem = fresh();
        let e = start(&mem, 16);
        assert_eq!(e.control_data().state, DbState::InProduction);
        create_tables(&e);
        load(&e, 0..10);
        e.shutdown().unwrap();
        let (_, data) = ControlFile::open(mem.clone(), Arc::new(FixedFence(FENCE))).unwrap();
        assert_eq!(data.state, DbState::Shutdown);
        let e = start(&mem, 16);
        assert_eq!(verify(&e), (0..10).collect());
    }

    #[test]
    fn recovers_after_crash_with_evictions() {
        let mem = fresh();
        let e = start(&mem, 24);
        create_tables(&e);
        load(&e, 0..1500);
        e.wal().flush_all(); // "commit": everything so far is durable
        load(&e, 1500..1600); // may be partly lost
        drop(e); // crash: buffer pool contents are gone

        let e = start(&mem, 24);
        let ids = verify(&e);
        assert!((0..1500).all(|i| ids.contains(&i)), "durable rows survive");
        // The recovered cluster keeps working.
        load(&e, 5000..5100);
        e.wal().flush_all();
        drop(e);
        let e = start(&mem, 24);
        let ids = verify(&e);
        assert!((5000..5100).all(|i| ids.contains(&i)));
    }

    #[test]
    fn recovers_from_later_checkpoint() {
        let mem = fresh();
        let e = start(&mem, 32);
        create_tables(&e);
        load(&e, 0..500);
        let redo = e.checkpoint().unwrap();
        assert_eq!(e.control_data().redo, redo);
        load(&e, 500..900);
        e.wal().flush_all();
        drop(e);
        let e = start(&mem, 32);
        assert!(e.control_data().redo > redo);
        assert_eq!(verify(&e), (0..900).collect());
    }

    #[test]
    fn torn_page_is_repaired_from_full_page_image() {
        let mem = fresh();
        let e = start(&mem, 64);
        create_tables(&e);
        let tids = load(&e, 0..200);
        e.checkpoint().unwrap();
        // First change to heap block 0 after the checkpoint: logged with a
        // full image. Then the page is written and its write "tears".
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let victim = tids[0];
        assert_eq!(victim.blk, BlockNumber(0));
        heap.delete(victim, Xid(9), CommandId(1)).unwrap();
        e.wal().flush_all();
        e.pool().flush_all().unwrap();
        drop(heap);
        drop(e);
        mem.overwrite(
            FileKey::Relation(HEAP),
            PAGE_SIZE / 2,
            &[0xEE; PAGE_SIZE / 2],
        );

        let e = start(&mem, 64);
        assert_eq!(verify(&e), (0..200).collect());
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let row = heap.fetch(victim).unwrap().unwrap();
        assert_eq!(TupleHeader::decode(&row).unwrap().xmax, Xid(9));
    }

    #[test]
    fn lost_relation_file_is_recreated() {
        let mem = fresh();
        let e = start(&mem, 32);
        e.checkpoint().unwrap();
        create_tables(&e);
        load(&e, 0..50);
        e.wal().flush_all();
        drop(e);
        // The files' creation "did not survive" the crash.
        mem.remove(FileKey::Relation(HEAP), FENCE).unwrap();
        mem.remove(FileKey::Relation(IDX), FENCE).unwrap();
        let e = start(&mem, 32);
        assert_eq!(verify(&e), (0..50).collect());
    }

    #[test]
    fn old_segments_are_removed_after_checkpoint() {
        let mem = fresh();
        let e = start(&mem, 32);
        create_tables(&e);
        load(&e, 0..3000);
        e.wal().flush_all();
        assert!(e.wal().insert_lsn().0 / cfg().segment_size >= 3);
        let seg0 = FileKey::Wal {
            timeline: 1,
            segno: 0,
        };
        assert!(mem.file_len(seg0).is_ok());
        let redo = e.checkpoint().unwrap();
        assert!(
            mem.file_len(seg0).is_err(),
            "segment before the redo point removed"
        );
        let cur = FileKey::Wal {
            timeline: 1,
            segno: redo.0 / cfg().segment_size,
        };
        assert!(
            mem.file_len(cur).is_ok(),
            "segment holding the redo point kept"
        );
        load(&e, 3000..3100);
        e.wal().flush_all();
        drop(e);
        let e = start(&mem, 32);
        assert_eq!(verify(&e), (0..3100).collect());
    }

    #[test]
    fn background_threads_then_crash() {
        use crate::wal::{Background, BackgroundConfig};
        use std::time::Duration;
        let mem = fresh();
        let e = Arc::new(start(&mem, 24));
        create_tables(&e);
        let bg = Background::start(
            &e,
            BackgroundConfig {
                checkpoint_timeout: Duration::from_millis(30),
                checkpoint_wal_bytes: 64 * 1024,
                bgwriter_delay: Duration::from_millis(5),
                bgwriter_max_pages: 8,
                running_xacts_interval: Duration::from_millis(10),
            },
        )
        .unwrap();
        let first_redo = e.control_data().redo;
        load(&e, 0..1500);
        e.wal().flush_all();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while e.control_data().redo == first_redo {
            assert!(std::time::Instant::now() < deadline, "no checkpoint ran");
            std::thread::sleep(Duration::from_millis(10));
        }
        bg.stop();
        drop(e);
        let e = start(&mem, 24);
        assert_eq!(verify(&e), (0..1500).collect());
    }

    #[test]
    fn oids_are_unique_across_crash_and_checkpoint() {
        let mem = fresh();
        let used = {
            let e = start(&mem, 16);
            let a = e.allocate_oid().unwrap();
            let b = e.allocate_oid().unwrap();
            assert_eq!((a, b), (FIRST_OID, FIRST_OID + 1));
            e.create_relation(RelFileId(b)).unwrap();
            e.wal().flush_all();
            b
        };
        let e = start(&mem, 16);
        let c = e.allocate_oid().unwrap();
        assert!(c > used, "{c} reused after crash");
        let redo = e.checkpoint().unwrap();
        let _ = redo;
        drop(e);
        let e = start(&mem, 16);
        assert!(e.allocate_oid().unwrap() > c);
    }

    #[test]
    fn bootstrap_xid_is_committed() {
        use crate::txn::{TransactionManager, XidStatus};
        let mem = fresh();
        let e = start(&mem, 16);
        assert_eq!(
            e.txn().status(Xid::BOOTSTRAP).unwrap(),
            XidStatus::Committed
        );
        assert_eq!(e.txn().assign_xid().unwrap(), Xid::FIRST);
    }

    fn txn(e: &Engine, locks: &Arc<crate::lock::LockManager>) -> crate::txn::Transaction {
        let tm: Arc<dyn crate::txn::TransactionManager> = e.txn().clone();
        crate::txn::Transaction::begin(
            tm,
            locks.clone(),
            crate::txn::Isolation::ReadCommitted,
            crate::lock::WaitPolicy::default(),
        )
    }

    fn exists(mem: &MemBackend, rel: RelFileId) -> bool {
        mem.file_len(FileKey::Relation(rel)).is_ok()
    }

    #[test]
    fn created_file_is_removed_on_abort() {
        let mem = fresh();
        let e = start(&mem, 16);
        let locks = Arc::new(crate::lock::LockManager::new());
        let mut t = txn(&e, &locks);
        t.write_xid().unwrap();
        e.create_relation(HEAP).unwrap();
        t.drop_on_abort(HEAP);
        assert!(exists(&mem, HEAP));
        t.abort().unwrap();
        assert!(!exists(&mem, HEAP));
    }

    #[test]
    fn dropped_file_is_removed_only_on_commit() {
        let mem = fresh();
        let e = start(&mem, 16);
        let locks = Arc::new(crate::lock::LockManager::new());
        e.create_relation(HEAP).unwrap();
        let mut t = txn(&e, &locks);
        t.write_xid().unwrap();
        t.drop_on_commit(HEAP);
        t.abort().unwrap();
        assert!(exists(&mem, HEAP), "DROP rolled back");
        let mut t = txn(&e, &locks);
        t.write_xid().unwrap();
        t.drop_on_commit(HEAP);
        t.commit().unwrap();
        assert!(!exists(&mem, HEAP));
    }

    #[test]
    fn replay_of_a_later_dropped_relation() {
        let mem = fresh();
        {
            let e = start(&mem, 16);
            let locks = Arc::new(crate::lock::LockManager::new());
            e.checkpoint().unwrap();
            create_tables(&e);
            load(&e, 0..200); // page records for HEAP and IDX
            let mut t = txn(&e, &locks);
            t.write_xid().unwrap();
            t.drop_on_commit(HEAP);
            t.drop_on_commit(IDX);
            t.commit().unwrap(); // files deleted
            assert!(!exists(&mem, HEAP));
        }
        // Replay meets HEAP/IDX page records with the files gone.
        let e = start(&mem, 16);
        assert!(!exists(&mem, HEAP) && !exists(&mem, IDX));
        drop(e);
    }

    #[test]
    fn deletion_is_redone_from_the_commit_record() {
        let mem = fresh();
        {
            let e = start(&mem, 16);
            let locks = Arc::new(crate::lock::LockManager::new());
            e.create_relation(HEAP).unwrap();
            let mut t = txn(&e, &locks);
            t.write_xid().unwrap();
            t.drop_on_commit(HEAP);
            t.commit().unwrap();
        }
        // As if the process died between the commit and the unlink.
        mem.create(FileKey::Relation(HEAP), FENCE).unwrap();
        let e = start(&mem, 16);
        assert!(!exists(&mem, HEAP), "recovery deletes it");
        drop(e);
    }

    #[test]
    fn recovery_is_repeatable() {
        let mem = fresh();
        let e = start(&mem, 16);
        create_tables(&e);
        load(&e, 0..300);
        e.wal().flush_all();
        drop(e);
        let e = start(&mem, 16);
        let first = verify(&e);
        drop(e); // crash right after recovery
        let e = start(&mem, 16);
        assert_eq!(verify(&e), first);
    }

    fn request(mem: &Arc<MemBackend>, f: impl FnOnce(&mut ControlData)) {
        let (mut cf, mut data) =
            ControlFile::open(mem.clone(), Arc::new(FixedFence(FENCE))).unwrap();
        f(&mut data);
        cf.write(&data);
    }

    fn try_start(mem: &Arc<MemBackend>) -> Result<Engine> {
        Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            256,
        )
    }

    /// A crashed cluster whose data files are as of its last checkpoint
    /// (no evictions), like a base backup: rows 0..100 before the
    /// checkpoint, 100..200 before `mid`, 200..300 after.
    fn history() -> (Arc<MemBackend>, Lsn) {
        let mem = fresh();
        let e = start(&mem, 256);
        create_tables(&e);
        load(&e, 0..100);
        e.checkpoint().unwrap();
        load(&e, 100..200);
        let mid = e.wal().insert_lsn();
        load(&e, 200..300);
        e.wal().flush_all();
        drop(e);
        (mem, mid)
    }

    #[test]
    fn recovery_to_an_lsn_forks_a_timeline() {
        use crate::wal::control::{RecoveryRequest, RecoveryTarget};
        let (mem, mid) = history();
        request(&mem, |d| {
            d.recovery = Some(RecoveryRequest {
                timeline: None,
                target: RecoveryTarget::Lsn(mid),
                archive: None,
            });
        });
        let e = try_start(&mem).unwrap();
        let info = e.recovery_info().unwrap();
        assert_eq!(
            info,
            RecoveryInfo {
                stop: mid,
                timeline: 2
            }
        );
        assert_eq!(verify(&e), (0..200).collect());
        let data = e.control_data();
        assert_eq!((data.timeline, data.recovery.clone()), (2, None));
        assert!(
            mem.list()
                .unwrap()
                .iter()
                .all(|k| !matches!(k, FileKey::Wal { timeline: 1, .. })),
            "old timeline removed"
        );
        let h = crate::wal::timeline::read(mem.as_ref(), 2).unwrap();
        assert_eq!(
            h,
            crate::wal::TimelineHistory::root(1).child(2, mid, &format!("before {mid}"))
        );
        // The new timeline continues the history after a crash.
        load(&e, 500..520);
        e.wal().flush_all();
        drop(e);
        let e = start(&mem, 256);
        assert_eq!(e.recovery_info(), None);
        assert_eq!(e.control_data().timeline, 2);
        assert_eq!(verify(&e), (0..200).chain(500..520).collect());
    }

    /// Archives every WAL segment and history file of `mem`.
    fn archive_all(mem: &MemBackend, archive: &crate::wal::ArchiveDir) {
        let seg = cfg().segment_size as usize;
        for key in mem.list().unwrap() {
            match key {
                FileKey::Wal { timeline, segno } => {
                    archive.put(timeline, segno, &mem.raw(key, 0, seg)).unwrap();
                }
                FileKey::History(tl) => {
                    let h = crate::wal::timeline::read(mem, tl).unwrap();
                    archive.put_history(tl, &h.to_text()).unwrap();
                }
                _ => {}
            }
        }
    }

    #[test]
    fn recovery_follows_the_latest_timeline() {
        use crate::wal::control::{RecoveryRequest, RecoveryTarget};
        let t = tempfile::tempdir().unwrap();
        let path = t.path().to_str().unwrap().to_owned();
        let archive = crate::wal::ArchiveDir::open(&path).unwrap();
        // `backup` is the cluster as of its checkpoint, with all its WAL.
        let (backup, mid) = history();
        archive_all(&backup, &archive);
        let ask = |mem: &Arc<MemBackend>, target, timeline| {
            request(mem, |d| {
                d.recovery = Some(RecoveryRequest {
                    target,
                    archive: Some(path.clone()),
                    timeline,
                });
            });
        };

        // One copy recovers to `mid` (timeline 2) and goes on there.
        let a = Arc::new(backup.duplicate());
        ask(&a, RecoveryTarget::Lsn(mid), None);
        let e = try_start(&a).unwrap();
        assert_eq!(e.recovery_info().unwrap().timeline, 2);
        load(&e, 500..520);
        e.wal().switch_segment().unwrap();
        e.wal().flush_all();
        let end2 = e.wal().insert_lsn();
        drop(e);
        archive_all(&a, &archive);

        // Another copy follows timeline 1 to `mid`, then timeline 2.
        let b = Arc::new(backup.duplicate());
        ask(&b, RecoveryTarget::End, None);
        let e = try_start(&b).unwrap();
        let info = e.recovery_info().unwrap();
        assert_eq!(info.timeline, 3);
        assert_eq!(verify(&e), (0..200).chain(500..520).collect());
        let h = crate::wal::timeline::read(b.as_ref(), 3).unwrap();
        assert_eq!(h.switch_point(1), Some(mid));
        assert!(h.switch_point(2).unwrap() >= end2);
        drop(e);

        // Asking for timeline 1 ignores timeline 2.
        let c = Arc::new(backup.duplicate());
        ask(&c, RecoveryTarget::End, Some(1));
        let e = try_start(&c).unwrap();
        assert_eq!(e.recovery_info().unwrap().timeline, 3);
        assert_eq!(verify(&e), (0..300).collect());
        drop(e);

        // A timeline that does not descend from the backup's is refused.
        let d = Arc::new(backup.duplicate());
        ask(&d, RecoveryTarget::End, Some(7));
        assert!(matches!(
            try_start(&d),
            Err(RecoveryError::Wal(WalError::TargetTimeline {
                requested: 7,
                ..
            }))
        ));
    }

    #[test]
    fn unreached_target_or_backup_end_is_an_error() {
        use crate::wal::control::{RecoveryRequest, RecoveryTarget};
        let (mem, _) = history();
        let end = {
            let (_, d) = ControlFile::open(mem.clone(), Arc::new(FixedFence(FENCE))).unwrap();
            d.checkpoint
        };
        request(&mem, |d| {
            d.recovery = Some(RecoveryRequest {
                timeline: None,
                target: RecoveryTarget::Lsn(Lsn(u64::from(u32::MAX))),
                archive: None,
            });
        });
        assert!(matches!(
            try_start(&mem),
            Err(RecoveryError::TargetNotReached(_))
        ));
        // Stopping before the checkpoint the data files are from.
        request(&mem, |d| {
            d.recovery = Some(RecoveryRequest {
                timeline: None,
                target: RecoveryTarget::Lsn(end),
                archive: None,
            });
        });
        assert!(matches!(
            try_start(&mem),
            Err(RecoveryError::BeforeConsistent { .. })
        ));
        // A base backup whose WAL ends early.
        request(&mem, |d| {
            d.recovery = None;
            d.backup_end = Lsn(u64::from(u32::MAX));
        });
        assert!(matches!(
            try_start(&mem),
            Err(RecoveryError::BeforeConsistent { .. })
        ));
        // Recovery to the end of WAL works and keeps everything.
        request(&mem, |d| d.backup_end = Lsn::INVALID);
        request(&mem, |d| {
            d.recovery = Some(RecoveryRequest {
                timeline: None,
                target: RecoveryTarget::End,
                archive: None,
            });
        });
        let e = try_start(&mem).unwrap();
        assert_eq!(e.recovery_info().unwrap().timeline, 2);
        assert_eq!(verify(&e), (0..300).collect());
    }

    #[test]
    fn pages_written_by_a_failed_recovery_raise_the_consistent_point() {
        use crate::wal::control::{RecoveryRequest, RecoveryTarget};
        let mem = fresh();
        let e = start(&mem, 256);
        create_tables(&e);
        load(&e, 0..50);
        e.checkpoint().unwrap();
        let mid = e.wal().insert_lsn();
        load(&e, 50..2000);
        e.wal().flush_all();
        drop(e);
        let too_far = |d: &mut ControlData| {
            d.recovery = Some(RecoveryRequest {
                timeline: None,
                target: RecoveryTarget::Lsn(Lsn(u64::from(u32::MAX))),
                archive: None,
            });
        };
        request(&mem, too_far);
        // A small pool evicts replayed pages before the target check.
        let r = Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            16,
        );
        assert!(matches!(r, Err(RecoveryError::TargetNotReached(_))));
        let (_, d) = ControlFile::open(mem.clone(), Arc::new(FixedFence(FENCE))).unwrap();
        assert!(d.backup_end > mid, "consistent point advanced");
        request(&mem, |d| {
            d.recovery = Some(RecoveryRequest {
                timeline: None,
                target: RecoveryTarget::Lsn(mid),
                archive: None,
            });
        });
        assert!(matches!(
            try_start(&mem),
            Err(RecoveryError::BeforeConsistent { .. })
        ));
    }
}
