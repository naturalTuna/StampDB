//! A transaction as seen by one session: identity, lazily assigned xid,
//! snapshots per isolation level, command ids, and lock ownership.

use std::sync::Arc;

use super::{CommandId, Snapshot, TransactionManager, TxnError, TxnId, Xid};
use crate::interrupt::{Interrupt, Interrupted};
use crate::lock::{LockError, LockManager, LockMode, LockTag, WaitPolicy};
use crate::stats::{StatsCollector, XactCounts};
use crate::storage::backend::RelFileId;

/// Supported isolation levels (DESIGN: no SSI).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    /// A new snapshot per statement; concurrent updates are followed to the
    /// newest version (EvalPlanQual).
    ReadCommitted,
    /// One snapshot for the whole transaction; a concurrent committed update
    /// of a row being changed is a serialization failure (first updater
    /// wins). PostgreSQL's REPEATABLE READ.
    SnapshotIsolation,
}

/// Errors from transaction operations.
#[derive(Debug, thiserror::Error)]
pub enum TransactionError {
    #[error(transparent)]
    Txn(#[from] TxnError),

    #[error(transparent)]
    Lock(#[from] LockError),

    #[error("could not serialize access due to concurrent update")]
    SerializationFailure,

    #[error("transaction is already finished")]
    Finished,
}

/// Result alias for this module.
pub type Result<T> = std::result::Result<T, TransactionError>;

/// One transaction. Dropping it without commit or abort aborts it.
#[derive(Debug)]
pub struct Transaction {
    tm: Arc<dyn TransactionManager>,
    locks: Arc<LockManager>,
    id: TxnId,
    xid: Option<Xid>,
    cid: CommandId,
    isolation: Isolation,
    snapshot: Option<Snapshot>,
    policy: WaitPolicy,
    /// The session's statement interrupt: lock waits end when it fires.
    interrupt: Option<Interrupt>,
    finished: bool,
    /// Relation files to delete if the transaction commits (DROP).
    drop_on_commit: Vec<RelFileId>,
    /// Relation files to delete if it aborts (CREATE).
    drop_on_abort: Vec<RelFileId>,
    /// Where this transaction's table counts go when it ends.
    stats: Option<Arc<StatsCollector>>,
    counts: XactCounts,
}

impl Transaction {
    pub fn begin(
        tm: Arc<dyn TransactionManager>,
        locks: Arc<LockManager>,
        isolation: Isolation,
        policy: WaitPolicy,
    ) -> Self {
        let id = tm.begin();
        Self {
            tm,
            locks,
            id,
            xid: None,
            cid: CommandId(0),
            isolation,
            snapshot: None,
            policy,
            interrupt: None,
            finished: false,
            drop_on_commit: Vec::new(),
            drop_on_abort: Vec::new(),
            stats: None,
            counts: XactCounts::new(),
        }
    }

    /// Reports this transaction's table counts to `stats` when it ends.
    pub fn with_stats(mut self, stats: Arc<StatsCollector>) -> Self {
        self.stats = Some(stats);
        self
    }

    /// Counts a row inserted into table `oid` (for statistics).
    pub fn count_insert(&mut self, oid: u32) {
        self.counts.entry(oid).or_default().inserted += 1;
    }

    /// Counts a row of table `oid` updated (a new version written).
    pub fn count_update(&mut self, oid: u32) {
        self.counts.entry(oid).or_default().updated += 1;
    }

    /// Counts a row of table `oid` deleted.
    pub fn count_delete(&mut self, oid: u32) {
        self.counts.entry(oid).or_default().deleted += 1;
    }

    /// Changes how later lock waits of this transaction behave.
    pub fn set_policy(&mut self, policy: WaitPolicy) {
        self.policy = policy;
    }

    /// Lets `interrupt` end this transaction's lock waits.
    pub fn set_interrupt(&mut self, interrupt: Interrupt) {
        self.interrupt = Some(interrupt);
    }

    /// The statement interrupt, if any.
    pub fn interrupt(&self) -> Option<&Interrupt> {
        self.interrupt.as_ref()
    }

    /// Fails if the running statement was canceled or timed out.
    pub fn check_interrupt(&self) -> std::result::Result<(), Interrupted> {
        self.interrupt.as_ref().map_or(Ok(()), Interrupt::check)
    }

    pub fn id(&self) -> TxnId {
        self.id
    }

    pub fn isolation(&self) -> Isolation {
        self.isolation
    }

    /// Changes the isolation level; refused (`false`) once a snapshot has
    /// been taken (SET TRANSACTION must precede any query).
    pub fn set_isolation(&mut self, isolation: Isolation) -> bool {
        if self.snapshot.is_some() {
            return false;
        }
        self.isolation = isolation;
        true
    }

    pub fn tm(&self) -> &dyn TransactionManager {
        self.tm.as_ref()
    }

    /// The xid, if the transaction has written anything.
    pub fn xid(&self) -> Option<Xid> {
        self.xid
    }

    /// The xid, assigning one (and taking the transaction's own lock) on
    /// first write.
    pub fn write_xid(&mut self) -> Result<Xid> {
        if self.finished {
            return Err(TransactionError::Finished);
        }
        if let Some(x) = self.xid {
            return Ok(x);
        }
        let x = self.tm.assign_xid()?;
        // Never waits: nobody else can hold a brand-new xid's lock.
        self.locks.acquire(
            self.id,
            LockTag::Transaction(x),
            LockMode::Exclusive,
            self.policy,
        )?;
        self.xid = Some(x);
        Ok(x)
    }

    pub fn command_id(&self) -> CommandId {
        self.cid
    }

    /// Makes this statement's changes visible to the next statement.
    pub fn next_command(&mut self) {
        self.cid = CommandId(self.cid.0 + 1);
    }

    /// Snapshot for a new statement: fresh under Read Committed, the first
    /// one under Snapshot Isolation.
    pub fn statement_snapshot(&mut self) -> Snapshot {
        match (&self.snapshot, self.isolation) {
            (Some(s), Isolation::SnapshotIsolation) => s.clone(),
            _ => {
                let s = self.tm.snapshot_for(self.id);
                self.snapshot = Some(s.clone());
                s
            }
        }
    }

    /// The snapshot of the current statement (taking one if none yet).
    pub fn snapshot(&mut self) -> Snapshot {
        match &self.snapshot {
            Some(s) => s.clone(),
            None => self.statement_snapshot(),
        }
    }

    /// Waits until transaction `xid` ends (row update conflicts).
    pub fn wait_for(&self, xid: Xid) -> Result<()> {
        Ok(self
            .locks
            .wait_for_xid(self.id, xid, self.policy, self.interrupt.as_ref())?)
    }

    /// Takes a table lock until the transaction ends.
    pub fn lock_relation(&self, rel: RelFileId, mode: LockMode) -> Result<()> {
        Ok(self.locks.acquire_interruptible(
            self.id,
            LockTag::Relation(rel),
            mode,
            self.policy,
            self.interrupt.as_ref(),
        )?)
    }

    /// Locks a key value of unique index `index` until the transaction
    /// ends (foreign keys: Share on a referenced parent key, Exclusive to
    /// remove or change it).
    pub fn lock_key(&self, index: RelFileId, key: Vec<u8>, mode: LockMode) -> Result<()> {
        Ok(self.locks.acquire_interruptible(
            self.id,
            LockTag::Key { index, key },
            mode,
            self.policy,
            self.interrupt.as_ref(),
        )?)
    }

    /// Deletes `rel`'s file if this transaction aborts (it created it).
    pub fn drop_on_abort(&mut self, rel: RelFileId) {
        self.drop_on_abort.push(rel);
    }

    /// Deletes `rel`'s file once this transaction commits (it dropped it).
    pub fn drop_on_commit(&mut self, rel: RelFileId) {
        self.drop_on_commit.push(rel);
    }

    pub fn commit(mut self) -> Result<()> {
        self.finish(true)
    }

    pub fn abort(mut self) -> Result<()> {
        self.finish(false)
    }

    fn finish(&mut self, commit: bool) -> Result<()> {
        if self.finished {
            return Err(TransactionError::Finished);
        }
        self.finished = true;
        let res = match self.xid {
            Some(x) if commit => {
                self.tm
                    .commit_interruptible(x, &self.drop_on_commit, self.interrupt.as_ref())
            }
            Some(x) => self.tm.abort_dropping(x, &self.drop_on_abort),
            None => Ok(()),
        };
        if let Some(stats) = &self.stats {
            stats.apply(&self.counts, commit && res.is_ok());
        }
        // Locks go after the outcome is recorded, so waiters see it.
        self.locks.release_all(self.id);
        self.tm.release_snapshot(self.id);
        Ok(res?)
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.finish(false);
        }
    }
}
