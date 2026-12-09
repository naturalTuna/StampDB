//! Which of the writer's transactions a reader takes as running, and the
//! reader's transaction manager built on it (PostgreSQL's
//! KnownAssignedXids of a hot standby).
//!
//! The thread that follows the WAL keeps [`KnownXids`]:
//!
//! * a record of an xid at or past `next` makes every xid from `next` up
//!   to it running, before the record is applied
//!   ([`KnownXids::observe`]);
//! * a COMMIT or ABORT record ends its xid, after the commit log page
//!   was changed ([`KnownXids::finished`]);
//! * a running-transactions record ends every known xid below its
//!   `next_xid` that it does not list: finished, or lost when the writer
//!   crashed ([`KnownXids::running_xacts`]).
//!
//! The set starts at a running-transactions record. Its list was taken
//! before the record was inserted, so a listed xid may have ended before
//! it: the commit log decides. That is only exact once the reader's
//! pages are (the caller says so, see [`crate::reader::Reader::is_safe`]);
//! until then the reader has no snapshots.
//!
//! A snapshot is a copy of the set. [`ReaderTxnManager`] answers status
//! questions from the set first and then from the commit log, as the
//! writer does, and refuses everything that writes.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::buffer::BufferPool;
use crate::storage::backend::RelFileId;
use crate::txn::clog::Clog;
use crate::txn::{
    Result, RunningXacts, Snapshot, TransactionManager, TxnError, TxnId, Xid, XidStatus,
};

#[derive(Debug, Default)]
struct State {
    /// Whether the set is complete (snapshots can be taken).
    ready: bool,
    /// One past the highest xid seen. Before the set is ready: of the
    /// records read so far.
    next: Xid,
    /// Xids below `next` taken as running. Empty until ready.
    running: BTreeSet<Xid>,
    /// xmin of the snapshot each reader transaction uses.
    xmins: HashMap<TxnId, Xid>,
    /// Reader transactions whose snapshot may need tuple versions that
    /// replay has removed since it was taken.
    conflicts: HashSet<TxnId>,
}

/// Where an xid stands for a reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Known {
    /// Taken as running.
    Running,
    /// Below `next` and not running: the commit log has its outcome, or
    /// it never ended (lost in a crash of the writer).
    Finished,
    /// Not seen in the WAL yet.
    Future,
}

/// The writer's transactions as far as the reader has replayed.
#[derive(Debug, Default)]
pub struct KnownXids {
    state: Mutex<State>,
}

impl KnownXids {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether snapshots can be taken.
    pub fn is_ready(&self) -> bool {
        self.state.lock().ready
    }

    /// One past the highest xid seen in the WAL.
    pub fn next(&self) -> Xid {
        self.state.lock().next
    }

    /// A record of transaction `xid` is about to be applied.
    pub fn observe(&self, xid: Xid) {
        if !xid.is_valid() {
            return;
        }
        let mut s = self.state.lock();
        if xid < s.next {
            return;
        }
        if s.ready {
            // Every xid up to it was assigned before it; those that
            // write nothing stay until a running-transactions record
            // leaves them out.
            let mut x = s.next;
            while x <= xid {
                s.running.insert(x);
                x = x.next();
            }
        }
        s.next = xid.next();
    }

    /// The COMMIT or ABORT record of `xid` has been applied.
    pub fn finished(&self, xid: Xid) {
        self.state.lock().running.remove(&xid);
    }

    /// A running-transactions record has been read. `exact` says whether
    /// `status` (the commit log as of the records before this one) can
    /// be trusted; it is only asked while the set is not ready yet.
    pub fn running_xacts(
        &self,
        r: &RunningXacts,
        exact: bool,
        status: impl Fn(Xid) -> Result<XidStatus>,
    ) -> Result<()> {
        let (ready, seen) = {
            let s = self.state.lock();
            (s.ready, s.next)
        };
        if ready {
            let mut s = self.state.lock();
            let listed: BTreeSet<Xid> = r.xids.iter().copied().collect();
            s.running.retain(|x| *x >= r.next_xid || listed.contains(x));
            // Listed and never seen: assigned, nothing written so far.
            let unseen = s.next;
            s.running
                .extend(r.xids.iter().copied().filter(|x| *x >= unseen));
            s.next = s.next.max(r.next_xid);
            return Ok(());
        }
        if !exact {
            return Ok(());
        }
        // The listed xids, and those assigned after the list was taken
        // whose records came before this one, unless they have ended.
        // Only this thread changes the set, so the lock is not held over
        // the commit log reads.
        let mut running = BTreeSet::new();
        let mut later = r.next_xid;
        let candidates = r.xids.iter().copied().chain(std::iter::from_fn(|| {
            (later < seen).then(|| {
                let x = later;
                later = later.next();
                x
            })
        }));
        for x in candidates {
            if status(x)? == XidStatus::InProgress {
                running.insert(x);
            }
        }
        let mut s = self.state.lock();
        s.running = running;
        s.next = seen.max(r.next_xid);
        s.ready = true;
        Ok(())
    }

    /// Where `xid` stands.
    pub fn known(&self, xid: Xid) -> Known {
        let s = self.state.lock();
        if !s.ready || xid >= s.next {
            Known::Future
        } else if s.running.contains(&xid) {
            Known::Running
        } else {
            Known::Finished
        }
    }

    /// A snapshot of the set. Before it is ready, one that takes every
    /// transaction as running.
    pub fn snapshot(&self) -> Snapshot {
        Self::take(&self.state.lock())
    }

    /// A snapshot for the reader transaction `txn`, registering its xmin
    /// for the feedback to the writer.
    pub fn snapshot_for(&self, txn: TxnId) -> Snapshot {
        let mut s = self.state.lock();
        let snap = Self::take(&s);
        s.xmins.insert(txn, snap.xmin);
        s.conflicts.remove(&txn);
        snap
    }

    pub fn release_snapshot(&self, txn: TxnId) {
        let mut s = self.state.lock();
        s.xmins.remove(&txn);
        s.conflicts.remove(&txn);
    }

    /// Replay is about to remove tuple versions that were deleted by
    /// transactions up to `removed` (a PRUNE record's conflict xid). The
    /// open snapshots that may not see `removed` as finished (xmin at or
    /// below it, PostgreSQL's rule) can no longer be answered from; they
    /// are marked, and their statements fail ([`Self::has_conflict`]).
    /// Returns how many were marked now.
    ///
    /// The writer's vacuum respects the xmin this reader reports, so
    /// this happens only to a snapshot the writer has not heard of: one
    /// taken before the first report arrived, or kept over a time the
    /// reader was not connected. A snapshot taken after this call needs
    /// no mark: the set it copies already has every transaction up to
    /// `removed` finished.
    pub fn conflict(&self, removed: Xid) -> usize {
        let mut s = self.state.lock();
        let State {
            xmins, conflicts, ..
        } = &mut *s;
        let mut n = 0;
        for (txn, xmin) in xmins.iter() {
            if *xmin <= removed && conflicts.insert(*txn) {
                n += 1;
            }
        }
        n
    }

    /// Whether the snapshot of reader transaction `txn` was marked by
    /// [`Self::conflict`]. A new snapshot of the transaction clears it.
    pub fn has_conflict(&self, txn: TxnId) -> bool {
        self.state.lock().conflicts.contains(&txn)
    }

    /// The oldest xid a snapshot of this reader, open or taken now, may
    /// still see as running: what the writer's vacuum must keep for it.
    /// `None` until the set is ready.
    pub fn oldest_xmin(&self) -> Option<Xid> {
        let s = self.state.lock();
        if !s.ready {
            return None;
        }
        let mut oldest = Self::take(&s).xmin;
        if let Some(&x) = s.xmins.values().min() {
            oldest = oldest.min(x);
        }
        Some(oldest)
    }

    fn take(s: &State) -> Snapshot {
        if !s.ready {
            return Snapshot {
                xmin: Xid::FIRST,
                xmax: Xid::FIRST,
                running: Vec::new(),
            };
        }
        let running: Vec<Xid> = s.running.iter().copied().collect();
        Snapshot {
            xmin: running.first().copied().unwrap_or(s.next),
            xmax: s.next,
            running,
        }
    }
}

/// The transaction manager of a reader node: snapshots of the writer's
/// transactions, their outcomes from the commit log, and no writes.
#[derive(Debug)]
pub struct ReaderTxnManager {
    known: Arc<KnownXids>,
    clog: Clog,
    next_txn: AtomicU64,
}

impl ReaderTxnManager {
    /// Over the reader's read-only `pool` (the commit log is a relation
    /// replayed like any other).
    pub fn new(pool: Arc<BufferPool>) -> Result<Self> {
        Ok(Self {
            known: Arc::new(KnownXids::new()),
            clog: Clog::open(pool).map_err(clog_err)?,
            next_txn: AtomicU64::new(1),
        })
    }

    pub fn known(&self) -> &Arc<KnownXids> {
        &self.known
    }

    /// The commit log's word on `xid`, whatever the known set says.
    pub(super) fn clog_status(&self, xid: Xid) -> Result<XidStatus> {
        self.clog.get(xid).map_err(clog_err)
    }
}

fn clog_err(e: crate::txn::clog::ClogError) -> TxnError {
    TxnError::Clog(e.to_string())
}

impl TransactionManager for ReaderTxnManager {
    fn begin(&self) -> TxnId {
        TxnId(self.next_txn.fetch_add(1, Ordering::Relaxed))
    }

    fn assign_xid(&self) -> Result<Xid> {
        Err(TxnError::ReadOnly)
    }

    fn snapshot(&self) -> Snapshot {
        self.known.snapshot()
    }

    fn snapshot_for(&self, txn: TxnId) -> Snapshot {
        self.known.snapshot_for(txn)
    }

    fn release_snapshot(&self, txn: TxnId) {
        self.known.release_snapshot(txn)
    }

    fn oldest_xmin(&self) -> Xid {
        // Nothing on a reader removes tuples; before the set is ready
        // nothing is dead to everyone.
        self.known.oldest_xmin().unwrap_or(Xid::FIRST)
    }

    fn status(&self, xid: Xid) -> Result<XidStatus> {
        if xid == Xid::BOOTSTRAP {
            return Ok(XidStatus::Committed);
        }
        // The set first: an ending transaction's bits are replayed
        // before it leaves the set, and a transaction not seen yet has
        // none.
        match self.known.known(xid) {
            Known::Running | Known::Future => Ok(XidStatus::InProgress),
            Known::Finished => match self.clog_status(xid)? {
                // Left out by a running-transactions record without an
                // outcome: it was running when the writer crashed.
                XidStatus::InProgress => Ok(XidStatus::Aborted),
                s => Ok(s),
            },
        }
    }

    fn commit_dropping(&self, _xid: Xid, _drop: &[RelFileId]) -> Result<()> {
        Err(TxnError::ReadOnly)
    }

    fn abort_dropping(&self, _xid: Xid, _drop: &[RelFileId]) -> Result<()> {
        Err(TxnError::ReadOnly)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(next: u64, xids: &[u64]) -> RunningXacts {
        RunningXacts {
            next_xid: Xid(next),
            xids: xids.iter().map(|&x| Xid(x)).collect(),
        }
    }

    fn all_in_progress(_: Xid) -> Result<XidStatus> {
        Ok(XidStatus::InProgress)
    }

    fn running(k: &KnownXids) -> Vec<u64> {
        k.snapshot().running.iter().map(|x| x.0).collect()
    }

    #[test]
    fn not_ready_until_an_exact_list() {
        let k = KnownXids::new();
        k.observe(Xid(12));
        k.finished(Xid(12));
        assert!(!k.is_ready());
        assert_eq!(k.oldest_xmin(), None);
        // Everything is running for such a snapshot.
        let s = k.snapshot();
        assert!(s.is_running(Xid(2)) && s.is_running(Xid(12)));
        assert_eq!(k.known(Xid(5)), Known::Future);

        // A list while the commit log cannot be trusted is not used.
        k.running_xacts(&list(13, &[10]), false, |_| panic!("not asked"))
            .unwrap();
        assert!(!k.is_ready());
        assert_eq!(k.next(), Xid(13));
    }

    #[test]
    fn starts_from_a_list_and_the_commit_log() {
        let k = KnownXids::new();
        // Records of 21 and 23 came before the list's record although
        // they were assigned after the list was taken; 23 has ended.
        k.observe(Xid(21));
        k.observe(Xid(23));
        k.finished(Xid(23));
        let asked = Mutex::new(Vec::new());
        k.running_xacts(&list(20, &[10, 15]), true, |x| {
            asked.lock().push(x.0);
            Ok(match x.0 {
                // Listed, but its COMMIT came before the list's record.
                15 => XidStatus::Committed,
                23 => XidStatus::Aborted,
                _ => XidStatus::InProgress,
            })
        })
        .unwrap();
        assert_eq!(*asked.lock(), [10, 15, 20, 21, 22, 23]);
        assert!(k.is_ready());
        assert_eq!(running(&k), [10, 20, 21, 22]);
        let s = k.snapshot();
        assert_eq!((s.xmin, s.xmax), (Xid(10), Xid(24)));
        assert_eq!(k.known(Xid(10)), Known::Running);
        assert_eq!(k.known(Xid(15)), Known::Finished);
        assert_eq!(k.known(Xid(9)), Known::Finished);
        assert_eq!(k.known(Xid(24)), Known::Future);
    }

    #[test]
    fn records_add_and_outcomes_remove() {
        let k = KnownXids::new();
        k.running_xacts(&list(10, &[]), true, all_in_progress)
            .unwrap();
        assert_eq!(running(&k), [] as [u64; 0]);
        assert_eq!(k.snapshot().xmin, Xid(10));

        k.observe(Xid::INVALID);
        k.observe(Xid(12)); // 10 and 11 were assigned before it
        assert_eq!(running(&k), [10, 11, 12]);
        k.observe(Xid(11));
        k.observe(Xid(12));
        assert_eq!(running(&k), [10, 11, 12]);
        let before = k.snapshot();
        k.finished(Xid(11));
        assert_eq!(running(&k), [10, 12]);
        assert!(before.is_running(Xid(11)), "an older snapshot is unchanged");
        assert!(!k.snapshot().is_running(Xid(11)));
        assert_eq!(k.next(), Xid(13));
    }

    #[test]
    fn a_later_list_only_removes_what_it_leaves_out() {
        let k = KnownXids::new();
        k.running_xacts(&list(10, &[]), true, all_in_progress)
            .unwrap();
        k.observe(Xid(14));
        k.finished(Xid(12));
        assert_eq!(running(&k), [10, 11, 13, 14]);
        // 10 and 14 wrote nothing more and ended (or were lost in a
        // crash); 12 is listed because its COMMIT came between list and
        // record, and stays ended; 16 came after the list.
        k.observe(Xid(16));
        k.running_xacts(&list(16, &[11, 12, 13, 15]), true, |_| {
            panic!("the commit log is not asked once ready")
        })
        .unwrap();
        assert_eq!(running(&k), [11, 13, 15, 16]);
        assert_eq!(k.next(), Xid(17));

        // The writer restarted: nothing runs, xids continue further on.
        k.running_xacts(&list(20, &[]), false, all_in_progress)
            .unwrap();
        assert_eq!(running(&k), [] as [u64; 0]);
        assert_eq!(k.next(), Xid(20));
        assert_eq!(k.known(Xid(13)), Known::Finished);

        // Listed xids the reader has not seen are taken as running.
        k.running_xacts(&list(25, &[22, 24]), true, all_in_progress)
            .unwrap();
        assert_eq!(running(&k), [22, 24]);
        assert_eq!(k.next(), Xid(25));
    }

    #[test]
    fn a_removal_marks_the_snapshots_that_may_need_it() {
        let k = KnownXids::new();
        k.running_xacts(&list(10, &[7]), true, all_in_progress)
            .unwrap();
        let (old, new) = (TxnId(1), TxnId(2));
        assert_eq!(k.snapshot_for(old).xmin, Xid(7));
        k.finished(Xid(7));
        k.observe(Xid(10));
        k.finished(Xid(10));
        assert_eq!(k.snapshot_for(new).xmin, Xid(11));

        // Rows deleted by 6 are dead to both; those deleted by 7 or 10
        // are not to the snapshot that took 7 as running.
        assert_eq!(k.conflict(Xid(6)), 0);
        assert!(!k.has_conflict(old));
        assert_eq!(k.conflict(Xid(10)), 1);
        assert!(k.has_conflict(old) && !k.has_conflict(new));
        // Marked once.
        assert_eq!(k.conflict(Xid(8)), 0);
        // A new snapshot of the transaction starts clean; so does a new
        // transaction after this one ended.
        assert_eq!(k.snapshot_for(old).xmin, Xid(11));
        assert!(!k.has_conflict(old));
        assert_eq!(k.conflict(Xid(11)), 2);
        k.release_snapshot(new);
        assert!(k.has_conflict(old) && !k.has_conflict(new));
    }

    #[test]
    fn oldest_xmin_covers_open_snapshots() {
        let k = KnownXids::new();
        k.running_xacts(&list(10, &[7]), true, all_in_progress)
            .unwrap();
        assert_eq!(k.oldest_xmin(), Some(Xid(7)));
        let s = k.snapshot_for(TxnId(1));
        assert_eq!(s.xmin, Xid(7));
        k.finished(Xid(7));
        k.observe(Xid(10));
        assert_eq!(k.oldest_xmin(), Some(Xid(7)), "held by the snapshot");
        k.release_snapshot(TxnId(1));
        assert_eq!(k.oldest_xmin(), Some(Xid(10)));
        k.finished(Xid(10));
        assert_eq!(k.oldest_xmin(), Some(Xid(11)));
    }
}
