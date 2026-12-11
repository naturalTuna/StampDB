//! Base backups (DESIGN r16): a server-side copy of the cluster into
//! `backup_directory/<label>`, self-contained (it carries the WAL it needs,
//! like `pg_basebackup -X fetch`).
//!
//! Procedure:
//! 1. hold the WAL from the current segment on, so checkpoints keep it;
//! 2. checkpoint: its redo point is where recovery of the backup starts;
//! 3. copy every relation file page by page while the server keeps
//!    running (a page torn by a concurrent write is restored by the full
//!    page image its first change after the redo point logs);
//! 4. flush the WAL: that position is the backup's end, the earliest point
//!    where the copy is consistent;
//! 5. copy the segments from the redo point to the end;
//! 6. write a control file that points at the checkpoint of step 2 and
//!    carries the backup's end, so starting on the copy is an archive
//!    recovery that must pass the end;
//! 7. copy `tidemark.conf` and `access.conf` and write `backup_label` (for people; its presence
//!    also marks the backup as complete).
//!
//! PostgreSQL's `pg_backup_start`/`pg_backup_stop` add a backup-end WAL
//! record and keep the label in the backup; here the end goes straight
//! into the backup's control file, which recovery already reads.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use thiserror::Error;

use crate::storage::backend::{FenceToken, FileKey, FixedFence, StorageBackend};
use crate::storage::local::LocalDirBackend;
use crate::storage::page::{Lsn, PAGE_SIZE};
use crate::storage::{AlignedBuf, StorageError};
use crate::wal::{ControlFile, Engine, RecoveryError, WalError};

/// File written last into a backup, describing it.
pub const LABEL_FILE: &str = "backup_label";
/// The server configuration file copied into a backup.
pub const CONFIG_FILE: &str = "tidemark.conf";
/// The client access rules, copied from beside the configuration file.
pub const ACCESS_FILE: &str = crate::server::access::ACCESS_FILE;

/// Pages copied per read.
const CHUNK_PAGES: usize = 32;

#[derive(Debug, Error)]
pub enum BackupError {
    #[error(
        "invalid backup label \"{0}\": use letters, digits, '_', '.' and '-' (not \".\" or \"..\")"
    )]
    BadLabel(String),

    #[error("a base backup is already in progress")]
    InProgress,

    #[error("backup directory \"{0}\" already exists")]
    Exists(PathBuf),

    #[error("directory \"{0}\" exists and is not empty")]
    NotEmpty(PathBuf),

    #[error("\"{0}\" is not a complete base backup (no backup_label)")]
    NotABackup(PathBuf),

    #[error("WAL archive \"{0}\" is not a directory")]
    NoArchive(PathBuf),

    #[error("the cluster in \"{0}\" is already a standby")]
    AlreadyStandby(PathBuf),

    #[error("the cluster in \"{0}\" has an unfinished recovery (run tidemark server first)")]
    RecoveryPending(PathBuf),

    #[error(
        "the cluster in \"{0}\" was not shut down cleanly (is the server running? \
         a crashed primary may hold WAL the new primary never received: \
         make the standby from a new base backup)"
    )]
    NotShutDown(PathBuf),

    #[error("could not {action} \"{path}\": {source}")]
    Io {
        action: &'static str,
        path: PathBuf,
        source: io::Error,
    },

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Wal(#[from] WalError),

    #[error(transparent)]
    Recovery(#[from] RecoveryError),
}

pub type Result<T> = std::result::Result<T, BackupError>;

fn io_err(action: &'static str, path: &Path) -> impl FnOnce(io::Error) -> BackupError {
    let path = path.to_path_buf();
    move |source| BackupError::Io {
        action,
        path,
        source,
    }
}

/// Where a copied cluster's WAL starts and ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyInfo {
    /// Redo point of the backup's checkpoint: recovery starts here.
    pub start: Lsn,
    /// The checkpoint record the backup's control file points at.
    pub checkpoint: Lsn,
    /// End of the backup: recovery must replay at least this far.
    pub end: Lsn,
    pub timeline: u32,
}

/// A finished base backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupInfo {
    pub label: String,
    pub path: PathBuf,
    pub wal: CopyInfo,
}

/// Runs base backups, one at a time.
#[derive(Debug, Default)]
pub struct BaseBackups {
    busy: Mutex<()>,
}

impl BaseBackups {
    pub fn new() -> Self {
        Self::default()
    }

    /// Writes a base backup into the new directory `root/label`; `conf` is
    /// the configuration file to include, if any, with the access rules
    /// file in its directory. On failure the partial
    /// directory is removed.
    pub fn run(
        &self,
        engine: &Engine,
        root: &Path,
        label: &str,
        conf: Option<&Path>,
    ) -> Result<BackupInfo> {
        check_label(label)?;
        let _busy = self.busy.try_lock().ok_or(BackupError::InProgress)?;
        fs::create_dir_all(root).map_err(io_err("create directory", root))?;
        let path = root.join(label);
        match fs::create_dir(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                return Err(BackupError::Exists(path));
            }
            Err(e) => return Err(io_err("create directory", &path)(e)),
        }
        match write_backup(engine, &path, label, conf) {
            Ok(wal) => Ok(BackupInfo {
                label: label.to_owned(),
                path,
                wal,
            }),
            Err(e) => {
                let _ = fs::remove_dir_all(&path);
                Err(e)
            }
        }
    }
}

fn check_label(label: &str) -> Result<()> {
    let ok = !label.is_empty()
        && label != "."
        && label != ".."
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(BackupError::BadLabel(label.to_owned()))
    }
}

fn copy_file(src: &Path, dst: &Path) -> Result<()> {
    fs::copy(src, dst).map_err(io_err("copy configuration file", src))?;
    fs::File::open(dst)
        .and_then(|f| f.sync_all())
        .map_err(io_err("sync", dst))?;
    Ok(())
}

fn write_backup(
    engine: &Engine,
    path: &Path,
    label: &str,
    conf: Option<&Path>,
) -> Result<CopyInfo> {
    let target = Arc::new(LocalDirBackend::open(path)?);
    let info = copy_cluster(engine, target)?;
    if let Some(conf) = conf {
        copy_file(conf, &path.join(CONFIG_FILE))?;
        let access = conf.with_file_name(ACCESS_FILE);
        if access.exists() {
            copy_file(&access, &path.join(ACCESS_FILE))?;
        }
    }
    let text = format!(
        "label: {label}\n\
         start_lsn: {}\n\
         checkpoint_lsn: {}\n\
         end_lsn: {}\n\
         timeline: {}\n\
         finished: {} UTC\n",
        info.start,
        info.checkpoint,
        info.end,
        info.timeline,
        crate::sql::datum::format_timestamp(crate::stats::now_micros()),
    );
    let label_path = path.join(LABEL_FILE);
    fs::write(&label_path, text)
        .and_then(|()| fs::File::open(&label_path)?.sync_all())
        .and_then(|()| fs::File::open(path)?.sync_all())
        .map_err(io_err("write", &label_path))?;
    Ok(info)
}

/// Releases a backup's WAL hold when dropped.
struct Hold<'a>(&'a Engine);

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        self.0.wal().set_hold(u64::MAX);
    }
}

/// Copies the running cluster into `target` (an empty storage): data
/// files, the WAL from the checkpoint to the end, and a control file
/// recording the end (steps 1 to 6 of the module docs).
pub fn copy_cluster(engine: &Engine, target: Arc<dyn StorageBackend>) -> Result<CopyInfo> {
    let wal = engine.wal();
    let cfg = wal.config();
    let fence = engine.pool().fence_token();
    wal.set_hold(wal.segno(wal.insert_lsn()));
    let _hold = Hold(engine);
    let mut control = engine.checkpoint_control()?;

    let source = engine.backend();
    for key in source.list()? {
        if let FileKey::Relation(_) = key {
            copy_relation(source.as_ref(), target.as_ref(), key, fence)?;
        }
    }

    let end = wal.insert_lsn();
    wal.flush_to(end);
    let seg = cfg.segment_size;
    // A segment that would start exactly at the end holds nothing yet.
    let last = if end.0.is_multiple_of(seg) {
        wal.segno(end) - 1
    } else {
        wal.segno(end)
    };
    let mut buf = AlignedBuf::new(seg as usize)?;
    for segno in wal.segno(control.redo)..=last {
        let key = FileKey::Wal {
            timeline: cfg.timeline,
            segno,
        };
        source.read_at(key, 0, &mut buf)?;
        target.create(key, fence)?;
        target.write_at(key, 0, &buf, fence)?;
        target.sync(key)?;
    }

    // The timeline's history, so that recovery can follow it (DESIGN r22).
    let history = crate::wal::timeline::read(source.as_ref(), cfg.timeline)?;
    if !history.ancestors().is_empty() {
        crate::wal::timeline::write(target.as_ref(), &FixedFence(fence), &history)?;
    }

    control.backup_end = end;
    control.recovery = None;
    ControlFile::create(target.clone(), Arc::new(FixedFence(fence)), &control)?;
    Ok(CopyInfo {
        start: control.redo,
        checkpoint: control.checkpoint,
        end,
        timeline: control.timeline,
    })
}

/// Copies one relation file as it is now. A file dropped meanwhile is
/// left out; one truncated meanwhile is copied up to its new length.
fn copy_relation(
    source: &dyn StorageBackend,
    target: &dyn StorageBackend,
    key: FileKey,
    fence: FenceToken,
) -> Result<()> {
    let mut len = match source.file_len(key) {
        Ok(len) => len,
        Err(e) if crate::wal::is_not_found(&e) => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    target.create(key, fence)?;
    let mut buf = AlignedBuf::new(CHUNK_PAGES * PAGE_SIZE)?;
    let mut off = 0;
    while off < len {
        let n = (len - off).min(buf.len() as u64) as usize;
        if let Err(e) = source.read_at(key, off, &mut buf[..n]) {
            match source.file_len(key) {
                Err(e) if crate::wal::is_not_found(&e) => {
                    target.remove(key, fence)?;
                    return Ok(());
                }
                Ok(now) if now < off + n as u64 => {
                    len = now;
                    continue;
                }
                _ => return Err(e.into()),
            }
        }
        target.write_at(key, off, &buf[..n], fence)?;
        off += n as u64;
    }
    target.sync(key)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::RelFileId;
    use crate::storage::mem::MemBackend;
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::{StartOptions, WalConfig, initdb};
    use std::sync::atomic::{AtomicBool, Ordering};

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const SEG: u64 = 64 * 1024;

    fn cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: SEG,
        }
    }

    fn start(mem: &Arc<MemBackend>, frames: usize) -> Engine {
        Engine::start_with(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            frames,
            StartOptions::default(),
        )
        .unwrap()
    }

    fn desc() -> TupleDesc {
        TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap()
    }

    fn insert(e: &Engine, id: i64) {
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        let t = form_tuple(
            &desc(),
            &[Value::Int8(id), Value::Text("r".repeat(200))],
            Xid(7),
            CommandId(0),
        )
        .unwrap();
        heap.insert(&t).unwrap();
    }

    fn count(e: &Engine) -> usize {
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        heap.scan().unwrap().inspect(|r| assert!(r.is_ok())).count()
    }

    #[test]
    fn labels() {
        for ok in ["b1", "2026-11-30_full.v2"] {
            check_label(ok).unwrap();
        }
        for bad in ["", ".", "..", "a/b", "a b", "../x", "ü"] {
            assert!(matches!(check_label(bad), Err(BackupError::BadLabel(_))));
        }
    }

    /// A backup taken while rows are being inserted (with a small pool,
    /// so pages are written during the copy) recovers to a consistent
    /// state with at least the rows inserted before it started.
    #[test]
    fn copy_under_writes_recovers() {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg()).unwrap();
        let e = Arc::new(start(&mem, 32));
        e.create_relation(HEAP).unwrap();
        for i in 0..500 {
            insert(&e, i);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (e, stop) = (e.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut i = 500;
                while !stop.load(Ordering::SeqCst) {
                    insert(&e, i);
                    i += 1;
                }
                i
            })
        };
        let target = Arc::new(MemBackend::default());
        let info = copy_cluster(&e, target.clone()).unwrap();
        stop.store(true, Ordering::SeqCst);
        let inserted = writer.join().unwrap();
        assert!(info.start <= info.checkpoint && info.checkpoint < info.end);

        // Nothing the backup needed was removed, and the hold is released.
        e.checkpoint().unwrap();
        assert!(
            mem.list()
                .unwrap()
                .iter()
                .all(|k| !matches!(k, FileKey::Wal { segno, .. } if *segno < e.wal().segno(e.wal().insert_lsn()))),
            "old segments removed after the backup"
        );

        let r = start(&target, 64);
        let got = count(&r);
        assert!(
            (500..=inserted as usize).contains(&got),
            "{got} rows (at least 500, at most {inserted})"
        );
        let ri = r.recovery_info().unwrap();
        assert!(ri.stop >= info.end);
        assert_eq!(ri.timeline, 2);
        // A backup of the restored cluster carries its timeline's history.
        let again = Arc::new(MemBackend::default());
        copy_cluster(&r, again.clone()).unwrap();
        let h = crate::wal::timeline::read(again.as_ref(), 2).unwrap();
        assert_eq!(h.switch_point(1), Some(ri.stop));
        // The restored cluster keeps working after a restart.
        insert(&r, -1);
        r.shutdown().unwrap();
        drop(r);
        let r = start(&target, 64);
        assert_eq!(count(&r), got + 1);
    }
}
