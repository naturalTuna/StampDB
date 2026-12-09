//! The writer lease and the fence check (DESIGN r25).
//!
//! In ha mode the writer holds a lease from the witness for an epoch. A
//! [`FencedBackend`] checks, right before every operation that changes
//! storage, that the write carries the current epoch and that the lease
//! still holds; otherwise the process aborts, since a writer that was
//! frozen and woke up after another node took over must not touch
//! storage again.
//!
//! The lease is counted from when the renewal was requested, on the
//! monotonic clock, so that it runs out here before the witness lets
//! another node lead (the witness counts from its reply and adds a
//! margin).
//!
//! What this cannot stop: a writer frozen between the check and the
//! write (the failpoint `fence-checked` reproduces it). Closing that
//! window takes fencing in the storage itself, for which the token
//! passed to every write is the hook.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use thiserror::Error;

use super::failpoint;
use crate::buffer::{BufferTag, FlushControl};
use crate::storage::backend::{FenceSource, FenceToken, FileKey, StorageBackend};
use crate::storage::page::Lsn;
use crate::storage::{Result, StorageError};

/// Why a write was fenced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum FenceError {
    #[error("the write carries epoch {token}, but the current epoch is {current}")]
    StaleEpoch { token: u64, current: u64 },

    #[error("the writer lease of epoch {epoch} has expired")]
    Expired { epoch: u64 },
}

/// This node's epoch and how long its writer lease holds.
#[derive(Debug)]
pub struct Lease {
    epoch: AtomicU64,
    /// Nanoseconds after `base` at which the lease runs out (0: none).
    expires: AtomicU64,
    base: Instant,
}

impl Lease {
    /// A node at `epoch` that holds no lease yet.
    pub fn new(epoch: u64) -> Self {
        Self {
            epoch: AtomicU64::new(epoch),
            expires: AtomicU64::new(0),
            base: Instant::now(),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// The witness granted the lease of `epoch` for `time`, answering a
    /// request sent at `requested`. A lease never gets shorter this way.
    pub fn grant(&self, epoch: u64, requested: Instant, time: Duration) {
        let until = (requested + time).saturating_duration_since(self.base);
        let nanos = u64::try_from(until.as_nanos()).unwrap_or(u64::MAX).max(1);
        if self.epoch.swap(epoch, Ordering::SeqCst) == epoch {
            self.expires.fetch_max(nanos, Ordering::SeqCst);
        } else {
            self.expires.store(nanos, Ordering::SeqCst);
        }
    }

    /// Gives the lease up: every write is fenced from now on.
    pub fn revoke(&self) {
        self.expires.store(0, Ordering::SeqCst);
    }

    /// How long the lease still holds.
    pub fn remaining(&self) -> Duration {
        let until = Duration::from_nanos(self.expires.load(Ordering::SeqCst));
        until.saturating_sub(self.base.elapsed())
    }

    /// Whether a write carrying `token` may go to storage now.
    pub fn check(&self, token: FenceToken) -> std::result::Result<(), FenceError> {
        let current = self.epoch();
        if token.epoch() != current {
            return Err(FenceError::StaleEpoch {
                token: token.epoch(),
                current,
            });
        }
        if self.remaining().is_zero() {
            return Err(FenceError::Expired { epoch: current });
        }
        Ok(())
    }
}

impl FenceSource for Lease {
    fn fence_token(&self) -> FenceToken {
        FenceToken::new(self.epoch())
    }
}

/// The flush gate of a fenced writer without readers on its storage:
/// every flush is allowed, and each write carries the lease's epoch.
#[derive(Debug)]
pub struct LeaseFlush(pub Arc<Lease>);

impl FenceSource for LeaseFlush {
    fn fence_token(&self) -> FenceToken {
        self.0.fence_token()
    }
}

impl FlushControl for LeaseFlush {
    fn may_flush(&self, _tag: BufferTag, _page_lsn: Lsn) -> bool {
        true
    }
}

/// A storage backend that lets a change through only under a valid lease
/// of the write's epoch. Reads and `sync` are not checked: they create no
/// new data.
#[derive(Debug)]
pub struct FencedBackend {
    inner: Arc<dyn StorageBackend>,
    lease: Arc<Lease>,
    abort: bool,
}

impl FencedBackend {
    /// Fenced writes abort the process (what a server uses).
    pub fn new(inner: Arc<dyn StorageBackend>, lease: Arc<Lease>) -> Self {
        Self {
            inner,
            lease,
            abort: true,
        }
    }

    /// Fenced writes fail with [`StorageError::Fenced`] instead.
    pub fn returning_errors(inner: Arc<dyn StorageBackend>, lease: Arc<Lease>) -> Self {
        Self {
            inner,
            lease,
            abort: false,
        }
    }

    pub fn lease(&self) -> &Arc<Lease> {
        &self.lease
    }

    fn check(&self, what: &'static str, file: FileKey, token: FenceToken) -> Result<()> {
        if let Err(e) = self.lease.check(token) {
            if self.abort {
                eprintln!("FATAL: fenced before {what} of {file}: {e}");
                std::process::abort();
            }
            return Err(StorageError::Fenced {
                op: what,
                file,
                reason: e.to_string(),
            });
        }
        // A writer frozen here writes after it wakes up, whatever has
        // happened to its lease meanwhile (DESIGN r25, TOCTOU).
        failpoint::hit("fence-checked");
        Ok(())
    }
}

impl StorageBackend for FencedBackend {
    fn read_at(&self, file: FileKey, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.inner.read_at(file, offset, buf)
    }

    fn write_at(&self, file: FileKey, offset: u64, buf: &[u8], fence: FenceToken) -> Result<()> {
        self.check("write", file, fence)?;
        self.inner.write_at(file, offset, buf, fence)
    }

    fn create(&self, file: FileKey, fence: FenceToken) -> Result<()> {
        self.check("create", file, fence)?;
        self.inner.create(file, fence)
    }

    fn remove(&self, file: FileKey, fence: FenceToken) -> Result<()> {
        self.check("remove", file, fence)?;
        self.inner.remove(file, fence)
    }

    fn truncate(&self, file: FileKey, len: u64, fence: FenceToken) -> Result<()> {
        self.check("truncate", file, fence)?;
        self.inner.truncate(file, len, fence)
    }

    fn file_len(&self, file: FileKey) -> Result<u64> {
        self.inner.file_len(file)
    }

    fn sync(&self, file: FileKey) -> Result<()> {
        self.inner.sync(file)
    }

    fn list(&self) -> Result<Vec<FileKey>> {
        self.inner.list()
    }

    fn forget(&self, file: FileKey) {
        self.inner.forget(file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::RelFileId;
    use crate::storage::mem::MemBackend;
    use crate::storage::{AlignedBuf, IO_ALIGN};

    const FILE: FileKey = FileKey::Relation(RelFileId(7));
    const LONG: Duration = Duration::from_secs(600);

    fn fenced(lease: &Arc<Lease>) -> FencedBackend {
        FencedBackend::returning_errors(Arc::new(MemBackend::default()), lease.clone())
    }

    fn block(byte: u8) -> AlignedBuf {
        let mut b = AlignedBuf::new(IO_ALIGN).unwrap();
        b.fill(byte);
        b
    }

    fn fenced_reason(r: Result<()>) -> String {
        match r {
            Err(StorageError::Fenced { reason, .. }) => reason,
            other => panic!("not fenced: {other:?}"),
        }
    }

    #[test]
    fn a_lease_holds_for_its_time_from_the_request() {
        let l = Lease::new(1);
        assert_eq!(l.epoch(), 1);
        assert_eq!(l.fence_token(), FenceToken::new(1));
        assert_eq!(
            l.check(FenceToken::new(1)),
            Err(FenceError::Expired { epoch: 1 }),
            "no lease yet"
        );

        l.grant(1, Instant::now(), LONG);
        assert_eq!(l.check(FenceToken::new(1)), Ok(()));
        assert!(l.remaining() > LONG - Duration::from_secs(1));
        assert_eq!(
            l.check(FenceToken::new(2)),
            Err(FenceError::StaleEpoch {
                token: 2,
                current: 1
            })
        );

        // An answer to an older request does not shorten the lease.
        l.grant(1, Instant::now() - Duration::from_secs(60), LONG);
        assert!(l.remaining() > LONG - Duration::from_secs(1));

        // Counted from the request: a reply that took the whole lease
        // time grants nothing.
        let l = Lease::new(1);
        l.grant(
            1,
            Instant::now() - Duration::from_millis(200),
            Duration::from_millis(100),
        );
        assert_eq!(
            l.check(FenceToken::new(1)),
            Err(FenceError::Expired { epoch: 1 })
        );

        // It runs out on its own, and can be given up.
        l.grant(1, Instant::now(), Duration::from_millis(50));
        assert_eq!(l.check(FenceToken::new(1)), Ok(()));
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(
            l.check(FenceToken::new(1)),
            Err(FenceError::Expired { epoch: 1 })
        );
        l.grant(1, Instant::now(), LONG);
        l.revoke();
        assert!(l.remaining().is_zero());
    }

    #[test]
    fn a_new_epoch_fences_the_old_token() {
        let l = Lease::new(1);
        l.grant(1, Instant::now(), LONG);
        // Promotion: the next epoch, with its own (shorter) lease.
        l.grant(2, Instant::now(), Duration::from_secs(10));
        assert_eq!(l.epoch(), 2);
        assert!(l.remaining() <= Duration::from_secs(10));
        assert_eq!(l.check(FenceToken::new(2)), Ok(()));
        assert_eq!(
            l.check(FenceToken::new(1)),
            Err(FenceError::StaleEpoch {
                token: 1,
                current: 2
            })
        );
    }

    #[test]
    fn every_change_is_checked_and_reads_are_not() {
        let lease = Arc::new(Lease::new(3));
        let be = fenced(&lease);
        let token = lease.fence_token();
        let data = block(0xAB);

        // Without a lease nothing changes storage.
        assert!(fenced_reason(be.create(FILE, token)).contains("has expired"));
        assert!(be.file_len(FILE).is_err(), "not created");

        lease.grant(3, Instant::now(), LONG);
        be.create(FILE, token).unwrap();
        be.write_at(FILE, 0, &data, token).unwrap();
        be.sync(FILE).unwrap();
        assert_eq!(be.file_len(FILE).unwrap(), IO_ALIGN as u64);

        // A stale epoch, on each kind of change.
        let old = FenceToken::new(2);
        let reason = fenced_reason(be.write_at(FILE, 0, &block(0xCD), old));
        assert_eq!(
            reason,
            "the write carries epoch 2, but the current epoch is 3"
        );
        fenced_reason(be.truncate(FILE, 0, old));
        fenced_reason(be.remove(FILE, old));
        fenced_reason(be.create(FileKey::Relation(RelFileId(8)), old));

        // An expired lease: the file stays as it was, and can be read.
        lease.revoke();
        fenced_reason(be.write_at(FILE, 0, &block(0xCD), token));
        fenced_reason(be.truncate(FILE, 0, token));
        fenced_reason(be.remove(FILE, token));
        let mut got = block(0);
        be.read_at(FILE, 0, &mut got).unwrap();
        assert_eq!(&got[..], &data[..]);
        be.sync(FILE).unwrap();
        assert_eq!(be.list().unwrap(), vec![FILE]);

        // Renewed: writes go through again.
        lease.grant(3, Instant::now(), LONG);
        be.write_at(FILE, 0, &block(0xCD), token).unwrap();
        be.remove(FILE, token).unwrap();
    }

    /// The window the lease cannot close (DESIGN r25): the check passed,
    /// the writer froze, the lease ran out and another node took over,
    /// and the write still lands when the writer wakes up.
    #[cfg(debug_assertions)]
    #[test]
    fn a_writer_frozen_after_the_check_still_writes() {
        use crate::cluster::failpoint::{Action, set};

        let lease = Arc::new(Lease::new(1));
        let be = Arc::new(fenced(&lease));
        let token = lease.fence_token();
        lease.grant(1, Instant::now(), LONG);
        be.create(FILE, token).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let hold = dir.path().join("hold");
        std::fs::write(&hold, b"").unwrap();
        set("fence-checked", Some(Action::Wait(hold.clone())));
        let writer = {
            let be = be.clone();
            std::thread::spawn(move || be.write_at(FILE, 0, &block(0xEE), token))
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!writer.is_finished(), "frozen after the check");
        assert_eq!(be.file_len(FILE).unwrap(), 0, "nothing written yet");

        // Meanwhile the lease is gone and the epoch has moved on.
        lease.grant(2, Instant::now(), LONG);
        set("fence-checked", None);
        std::fs::remove_file(&hold).unwrap();
        writer.join().unwrap().unwrap();
        let mut got = block(0);
        be.read_at(FILE, 0, &mut got).unwrap();
        assert_eq!(got[0], 0xEE, "the stale write landed");
        // The next write of the old epoch is caught.
        fenced_reason(be.write_at(FILE, 0, &block(0xFF), token));
    }
}
