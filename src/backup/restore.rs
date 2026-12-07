//! Restoring a base backup (DESIGN r16): `tidemark restore` copies the backup
//! into a new data directory and records the recovery request (archive,
//! target) in its control file; the next [`Engine::start`] carries it out
//! and clears it when it forks the new timeline.
//!
//! The request lives in the control file rather than in a signal file
//! (PostgreSQL's recovery.signal), so finishing recovery and dropping the
//! request is one control file write; an interrupted restore is resumed by
//! `tidemark server`.
//!
//! [`Engine::start`]: crate::wal::Engine::start

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::base::{BackupError, LABEL_FILE, Result};
use crate::storage::backend::{FenceToken, FixedFence};
use crate::storage::local::LocalDirBackend;
use crate::storage::page::Lsn;
use crate::txn::Xid;
use crate::wal::ControlFile;
use crate::wal::control::{DbState, RecoveryRequest, RecoveryTarget};

/// The recovery target from at most one of `--target-lsn` (`X/Y`),
/// `--target-xid` and `--target-time` (`YYYY-MM-DD HH:MM:SS[.ffffff]`,
/// UTC); none means the end of the available WAL.
pub fn parse_target(
    lsn: Option<&str>,
    xid: Option<&str>,
    time: Option<&str>,
) -> std::result::Result<RecoveryTarget, String> {
    match (lsn, xid, time) {
        (None, None, None) => Ok(RecoveryTarget::End),
        (Some(l), None, None) => Lsn::parse(l)
            .filter(|l| *l != Lsn::INVALID)
            .map(RecoveryTarget::Lsn)
            .ok_or_else(|| format!("invalid target LSN \"{l}\" (expected X/Y)")),
        (None, Some(x), None) => x
            .parse::<u64>()
            .ok()
            .filter(|&x| x >= Xid::FIRST.0)
            .map(|x| RecoveryTarget::Xid(Xid(x)))
            .ok_or_else(|| format!("invalid target transaction id \"{x}\"")),
        (None, None, Some(t)) => crate::sql::datum::parse_timestamp(t)
            .map(RecoveryTarget::Time)
            .map_err(|e| format!("invalid target time \"{t}\": {e}")),
        _ => Err("give at most one recovery target".to_owned()),
    }
}

/// `--target-timeline`: a timeline number or `latest` (the default,
/// `None`; DESIGN r22).
pub fn parse_timeline(s: Option<&str>) -> std::result::Result<Option<u32>, String> {
    match s {
        None | Some("latest") => Ok(None),
        Some(t) => t
            .parse::<u32>()
            .ok()
            .filter(|&t| t >= 1)
            .map(Some)
            .ok_or_else(|| format!("invalid target timeline \"{t}\" (a number or latest)")),
    }
}

/// Copies the base backup `backup` into `dest` (absent or empty) and
/// records the recovery request in the copy's control file. `archive` is
/// made absolute, since the server may later run from another directory.
pub fn prepare(
    backup: &Path,
    dest: &Path,
    archive: Option<&Path>,
    target: RecoveryTarget,
    timeline: Option<u32>,
) -> Result<()> {
    if !backup.join(LABEL_FILE).is_file() {
        return Err(BackupError::NotABackup(backup.to_path_buf()));
    }
    let archive = archive.map(absolute_archive).transpose()?;
    match fs::read_dir(dest) {
        Ok(mut d) => {
            if d.next().is_some() {
                return Err(BackupError::NotEmpty(dest.to_path_buf()));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io_err("open", dest)(e)),
    }
    copy_tree(backup, dest)?;

    let fence = Arc::new(FixedFence(FenceToken::new(1)));
    let backend = Arc::new(LocalDirBackend::open(dest)?);
    let (mut cf, mut data) = ControlFile::open(backend, fence)?;
    data.recovery = Some(RecoveryRequest {
        target,
        archive,
        timeline,
    });
    cf.write(&data);
    Ok(())
}

/// The archive directory as the absolute path the control file keeps.
fn absolute_archive(archive: &Path) -> Result<String> {
    let abs = std::path::absolute(archive).map_err(io_err("resolve", archive))?;
    if !abs.is_dir() {
        return Err(BackupError::NoArchive(abs));
    }
    Ok(abs.to_string_lossy().into_owned())
}

/// Turns the cleanly shut down cluster in `dir` into a standby (DESIGN r22,
/// `tidemark make-standby`; PostgreSQL: creating standby.signal): records
/// the standby request, with `archive` made absolute, in its control file.
/// The next `tidemark server` replays from the shutdown checkpoint and
/// follows the primary, onto its new timeline if this cluster's WAL ends at
/// or before the point where that timeline began.
///
/// A cluster that crashed or is running is refused: its WAL may hold
/// records the new primary never received, and nothing here rewinds them.
pub fn make_standby(dir: &Path, archive: Option<&Path>) -> Result<()> {
    let archive = archive.map(absolute_archive).transpose()?;
    let fence = Arc::new(FixedFence(FenceToken::new(1)));
    let backend = Arc::new(LocalDirBackend::open(dir)?);
    let (mut cf, mut data) = ControlFile::open(backend, fence)?;
    match &data.recovery {
        Some(r) if r.target == RecoveryTarget::Standby => {
            return Err(BackupError::AlreadyStandby(dir.to_path_buf()));
        }
        Some(_) => return Err(BackupError::RecoveryPending(dir.to_path_buf())),
        None => {}
    }
    if data.state != DbState::Shutdown {
        return Err(BackupError::NotShutDown(dir.to_path_buf()));
    }
    data.recovery = Some(RecoveryRequest {
        target: RecoveryTarget::Standby,
        archive,
        timeline: None,
    });
    cf.write(&data);
    Ok(())
}

fn io_err(action: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> BackupError {
    let path = path.to_path_buf();
    move |source| BackupError::Io {
        action,
        path,
        source,
    }
}

/// Copies a directory tree durably (files synced, then directories).
fn copy_tree(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst).map_err(io_err("create directory", dst))?;
    let entries: Vec<PathBuf> = fs::read_dir(src)
        .map_err(io_err("read directory", src))?
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<_>>()
        .map_err(io_err("read directory", src))?;
    for from in entries {
        let Some(name) = from.file_name() else {
            continue;
        };
        let to = dst.join(name);
        if from.is_dir() {
            copy_tree(&from, &to)?;
        } else {
            fs::copy(&from, &to).map_err(io_err("copy", &from))?;
            fs::File::open(&to)
                .and_then(|f| f.sync_all())
                .map_err(io_err("sync", &to))?;
        }
    }
    fs::File::open(dst)
        .and_then(|f| f.sync_all())
        .map_err(io_err("sync", dst))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn targets() {
        assert_eq!(parse_target(None, None, None), Ok(RecoveryTarget::End));
        assert_eq!(
            parse_target(Some("1/A0"), None, None),
            Ok(RecoveryTarget::Lsn(Lsn((1 << 32) | 0xA0)))
        );
        assert_eq!(
            parse_target(None, Some("42"), None),
            Ok(RecoveryTarget::Xid(Xid(42)))
        );
        assert_eq!(
            parse_target(None, None, Some("2000-01-01 00:00:01.5")),
            Ok(RecoveryTarget::Time(1_500_000))
        );
        for (l, x, t) in [
            (Some("zz"), None, None),
            (Some("0/0"), None, None),
            (None, Some("-1"), None),
            (None, Some("1"), None),
            (None, None, Some("yesterday")),
            (Some("0/10"), Some("5"), None),
        ] {
            assert!(parse_target(l, x, t).is_err(), "{l:?} {x:?} {t:?}");
        }
        assert_eq!(parse_timeline(None), Ok(None));
        assert_eq!(parse_timeline(Some("latest")), Ok(None));
        assert_eq!(parse_timeline(Some("3")), Ok(Some(3)));
        assert!(parse_timeline(Some("0")).is_err());
        assert!(parse_timeline(Some("x")).is_err());
    }
}
