//! Synchronous replication (DESIGN r24): commits wait for a standby's
//! WAL flush.
//!
//! A committing transaction flushes its commit record locally and then
//! calls [`SyncRep::wait`] with the record's end, before it leaves the
//! set of running transactions (PostgreSQL's SyncRepWaitForLSN). The WAL
//! senders tell this module which standbys have caught up and how far
//! each has flushed; any one of them confirming the LSN ends the wait
//! (PostgreSQL's `ANY 1 (*)`).
//!
//! In `sync` mode the wait is skipped while no standby has caught up
//! (degraded), and a commit that waits longer than `sync_timeout` drops
//! every standby from the set, so that they have to catch up again. In
//! `sync_strict` mode commits wait until a standby confirms them; only a
//! server shutdown releases them, with a warning, since the transaction
//! is already committed locally.

use crate::interrupt::{Interrupt, Interrupted};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::server::log::log;
use crate::storage::page::Lsn;

/// How often a waiting commit looks at the stop flag.
const POLL: Duration = Duration::from_millis(100);

/// The replication mode (replication_mode).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncMode {
    /// Commits do not wait for standbys.
    #[default]
    Async,
    /// Commits wait for a caught-up standby's flush; without one, or
    /// after `sync_timeout`, they do not wait.
    Sync,
    /// Commits wait for a caught-up standby's flush, however long.
    SyncStrict,
}

impl SyncMode {
    /// Parses a replication_mode value.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "async" => Some(Self::Async),
            "sync" => Some(Self::Sync),
            "sync_strict" => Some(Self::SyncStrict),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Async => "async",
            Self::Sync => "sync",
            Self::SyncStrict => "sync_strict",
        }
    }
}

/// How a commit's wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncWait {
    /// The mode is async.
    NotNeeded,
    /// A standby has flushed the commit record.
    Confirmed,
    /// Sync mode without a caught-up standby: not replicated yet.
    Degraded,
    /// The server is stopping: committed locally, maybe not replicated.
    Released,
    /// The statement was canceled or timed out: committed locally, maybe
    /// not replicated (a WARNING tells the client).
    Canceled,
}

#[derive(Debug)]
struct State {
    mode: SyncMode,
    timeout: Duration,
    /// The caught-up standbys (sender id to name).
    standbys: HashMap<u64, String>,
    /// Everything before this was flushed by a caught-up standby.
    confirmed: Lsn,
    released: bool,
    /// Set by the server when it starts to stop.
    stop: Option<&'static AtomicBool>,
    /// Counts the changes of `standbys`.
    generation: u64,
    /// The generation the witness has been told about.
    acked: u64,
    /// Whether a degraded commit waits for the witness to know that no
    /// standby is synchronous (ha mode, DESIGN r25).
    gate: bool,
}

/// The synchronous replication state of a [`super::Wal`]: async until
/// the server configures it.
#[derive(Debug)]
pub struct SyncRep {
    state: Mutex<State>,
    cv: Condvar,
}

impl Default for SyncRep {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                mode: SyncMode::Async,
                timeout: Duration::from_secs(10),
                standbys: HashMap::new(),
                confirmed: Lsn(0),
                released: false,
                stop: None,
                generation: 0,
                acked: 0,
                gate: false,
            }),
            cv: Condvar::new(),
        }
    }
}

impl SyncRep {
    /// Sets the mode and how long a commit waits in sync mode before the
    /// standbys are dropped.
    pub fn configure(&self, mode: SyncMode, timeout: Duration) {
        let mut st = self.state.lock();
        st.mode = mode;
        st.timeout = timeout;
        self.cv.notify_all();
    }

    /// Releases waiting commits once `stop` is set (server shutdown).
    pub fn release_on(&self, stop: &'static AtomicBool) {
        self.state.lock().stop = Some(stop);
    }

    /// Releases the waiting commits, and those to come.
    pub fn release(&self) {
        self.state.lock().released = true;
        self.cv.notify_all();
    }

    /// From now on a commit that finds no synchronous standby is let go
    /// only after the witness has been told so ([`SyncRep::sync_acked`]):
    /// otherwise the witness could promote a standby it still believes
    /// synchronous, without that commit (DESIGN r25).
    pub fn require_ack(&self) {
        self.state.lock().gate = true;
    }

    /// The current set of synchronous standbys with its generation, to
    /// report to the witness.
    pub fn sync_report(&self) -> (u64, Vec<String>) {
        let st = self.state.lock();
        (st.generation, names(&st))
    }

    /// The witness has acknowledged the set of `generation`.
    pub fn sync_acked(&self, generation: u64) {
        let mut st = self.state.lock();
        if generation > st.acked {
            st.acked = generation;
            self.cv.notify_all();
        }
    }

    pub fn mode(&self) -> SyncMode {
        self.state.lock().mode
    }

    /// Whether commits currently wait for standby `id`.
    pub fn is_sync(&self, id: u64) -> bool {
        let st = self.state.lock();
        st.mode != SyncMode::Async && st.standbys.contains_key(&id)
    }

    /// The names of the standbys commits currently wait for, sorted
    /// (none in async mode): what the writer reports to the witness as
    /// its synchronous standbys (DESIGN r25).
    pub fn sync_standbys(&self) -> Vec<String> {
        names(&self.state.lock())
    }

    /// Standby `id` has caught up, having flushed up to `flushed`: from
    /// now on commits wait for it.
    pub fn join(&self, id: u64, name: &str, flushed: Lsn) {
        let mut st = self.state.lock();
        let first = st.standbys.is_empty();
        let new = st.standbys.insert(id, name.to_owned()).is_none();
        if new {
            st.generation += 1;
        }
        st.confirmed = st.confirmed.max(flushed);
        if new && first && st.mode != SyncMode::Async {
            log(
                "LOG",
                None,
                &format!(
                    "standby \"{name}\" has caught up; commits wait for its flush (replication_mode = {})",
                    st.mode.as_str()
                ),
            );
        }
        self.cv.notify_all();
    }

    /// Standby `id` has flushed up to `flushed`. False if commits are not
    /// waiting for it (it has to catch up and [`SyncRep::join`] again).
    pub fn report(&self, id: u64, flushed: Lsn) -> bool {
        let mut st = self.state.lock();
        if !st.standbys.contains_key(&id) {
            return false;
        }
        if flushed > st.confirmed {
            st.confirmed = flushed;
            self.cv.notify_all();
        }
        true
    }

    /// Standby `id` is gone.
    pub fn leave(&self, id: u64) {
        let mut st = self.state.lock();
        let Some(name) = st.standbys.remove(&id) else {
            return;
        };
        st.generation += 1;
        if st.standbys.is_empty() {
            match st.mode {
                SyncMode::Async => {}
                SyncMode::Sync => log(
                    "LOG",
                    None,
                    &format!(
                        "synchronous standby \"{name}\" is gone; replication is degraded to async until a standby catches up"
                    ),
                ),
                SyncMode::SyncStrict => log(
                    "LOG",
                    None,
                    &format!(
                        "synchronous standby \"{name}\" is gone; commits wait until a standby catches up (replication_mode = sync_strict)"
                    ),
                ),
            }
        }
        self.cv.notify_all();
    }

    /// Waits until a caught-up standby has flushed up to `lsn` (the end
    /// of a commit record that is flushed locally), as the mode asks.
    pub fn wait(&self, lsn: Lsn) -> SyncWait {
        self.wait_interruptible(lsn, None)
    }

    /// Wakes waiting commits to look at their interrupts (after a cancel).
    pub fn wake(&self) {
        let _st = self.state.lock();
        self.cv.notify_all();
    }

    /// As [`SyncRep::wait`], but a cancel or statement timeout of
    /// `interrupt` stops waiting (PostgreSQL's SyncRepWaitForLSN on
    /// QueryCancelPending). The commit stays: it is in the local WAL.
    pub fn wait_interruptible(&self, lsn: Lsn, interrupt: Option<&Interrupt>) -> SyncWait {
        let mut st = self.state.lock();
        if st.mode == SyncMode::Async {
            return SyncWait::NotNeeded;
        }
        let start = Instant::now();
        loop {
            if st.confirmed >= lsn {
                return SyncWait::Confirmed;
            }
            if let Some(Err(why)) = interrupt.map(Interrupt::check) {
                let what = match why {
                    Interrupted::Cancel => "user request",
                    Interrupted::Timeout => "statement timeout",
                };
                let msg = format!(
                    "canceling wait for synchronous replication due to {what}; the transaction has already committed locally, but might not have been replicated to the standby"
                );
                log("WARNING", None, &format!("{msg} (commit at {lsn})"));
                if let Some(i) = interrupt {
                    i.consume(format!("WARNING: {msg}"));
                }
                return SyncWait::Canceled;
            }
            if st.released || st.stop.is_some_and(|s| s.load(Ordering::SeqCst)) {
                log(
                    "WARNING",
                    None,
                    &format!(
                        "canceling wait for synchronous replication at {lsn} due to shutdown; the transaction has already committed locally, but might not have been replicated to the standby"
                    ),
                );
                return SyncWait::Released;
            }
            let mut slice = POLL;
            match st.mode {
                SyncMode::Async => return SyncWait::NotNeeded,
                SyncMode::Sync => {
                    if st.standbys.is_empty() {
                        if !st.gate || st.acked == st.generation {
                            return SyncWait::Degraded;
                        }
                        // Until the witness knows that no standby is
                        // synchronous; without the witness the lease
                        // runs out first.
                    } else {
                        let left = st.timeout.saturating_sub(start.elapsed());
                        if left.is_zero() {
                            // Connected but not flushing: stop waiting
                            // for every standby until it has caught up
                            // again.
                            st.standbys.clear();
                            st.generation += 1;
                            log(
                                "LOG",
                                None,
                                &format!(
                                    "no standby flushed up to {lsn} within sync_timeout; replication is degraded to async until a standby catches up"
                                ),
                            );
                            self.cv.notify_all();
                            continue;
                        }
                        slice = slice.min(left);
                    }
                }
                SyncMode::SyncStrict => {}
            }
            self.cv.wait_for(&mut st, slice);
        }
    }
}

/// The names of the standbys commits wait for, sorted.
fn names(st: &State) -> Vec<String> {
    if st.mode == SyncMode::Async {
        return Vec::new();
    }
    let mut names: Vec<String> = st.standbys.values().cloned().collect();
    names.sort();
    names.dedup();
    names
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn rep(mode: SyncMode, timeout: Duration) -> Arc<SyncRep> {
        let r = Arc::new(SyncRep::default());
        r.configure(mode, timeout);
        r
    }

    fn waiter(r: &Arc<SyncRep>, lsn: u64) -> std::thread::JoinHandle<SyncWait> {
        let r = r.clone();
        std::thread::spawn(move || r.wait(Lsn(lsn)))
    }

    const LONG: Duration = Duration::from_secs(60);

    #[test]
    fn cancel_and_timeout_end_a_strict_wait() {
        let r = rep(SyncMode::SyncStrict, LONG);
        let i = Interrupt::new();
        i.begin();
        let w = {
            let (r, i) = (r.clone(), i.clone());
            std::thread::spawn(move || r.wait_interruptible(Lsn(100), Some(&i)))
        };
        std::thread::sleep(Duration::from_millis(50));
        assert!(!w.is_finished(), "sync_strict waits without a standby");
        assert!(i.cancel());
        r.wake();
        assert_eq!(w.join().unwrap(), SyncWait::Canceled);
        let warn = i.take_warnings();
        assert_eq!(warn.len(), 1);
        assert!(
            warn[0].starts_with(
                "WARNING: canceling wait for synchronous replication due to user request"
            ),
            "{warn:?}"
        );
        // Consumed: the statement goes on.
        assert_eq!(i.check(), Ok(()));

        i.arm(Some(Duration::from_millis(50)));
        assert_eq!(r.wait_interruptible(Lsn(100), Some(&i)), SyncWait::Canceled);
        assert!(i.take_warnings()[0].contains("due to statement timeout"));
        assert_eq!(i.check(), Ok(()));
    }

    #[test]
    fn async_and_degraded_sync_do_not_wait() {
        let r = SyncRep::default();
        assert_eq!(r.wait(Lsn(100)), SyncWait::NotNeeded);
        r.join(1, "s1", Lsn(10));
        assert!(!r.is_sync(1), "async has no sync standbys");
        assert_eq!(r.wait(Lsn(100)), SyncWait::NotNeeded);

        let r = rep(SyncMode::Sync, LONG);
        assert_eq!(r.wait(Lsn(100)), SyncWait::Degraded);
        assert!(!r.report(1, Lsn(100)), "not caught up");
    }

    #[test]
    fn sync_waits_for_a_caught_up_standbys_flush() {
        let r = rep(SyncMode::Sync, LONG);
        r.join(1, "s1", Lsn(50));
        assert!(r.is_sync(1));
        assert_eq!(r.wait(Lsn(50)), SyncWait::Confirmed);
        let w = waiter(&r, 100);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!w.is_finished());
        assert!(r.report(1, Lsn(80)));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!w.is_finished());
        // Any caught-up standby will do.
        r.join(2, "s2", Lsn(40));
        assert!(r.report(2, Lsn(100)));
        assert_eq!(w.join().unwrap(), SyncWait::Confirmed);
    }

    #[test]
    fn sync_degrades_when_the_last_standby_leaves() {
        let r = rep(SyncMode::Sync, LONG);
        r.join(1, "s1", Lsn(50));
        let w = waiter(&r, 100);
        std::thread::sleep(Duration::from_millis(50));
        r.leave(1);
        assert_eq!(w.join().unwrap(), SyncWait::Degraded);
        assert_eq!(r.wait(Lsn(200)), SyncWait::Degraded);
        // What the standby confirmed before it left stays confirmed.
        assert_eq!(r.wait(Lsn(50)), SyncWait::Confirmed);
    }

    #[test]
    fn sync_drops_standbys_that_do_not_flush_in_time() {
        let r = rep(SyncMode::Sync, Duration::from_millis(100));
        r.join(1, "s1", Lsn(50));
        let t = Instant::now();
        assert_eq!(r.wait(Lsn(100)), SyncWait::Degraded);
        assert!(t.elapsed() >= Duration::from_millis(100));
        assert!(!r.is_sync(1));
        assert!(!r.report(1, Lsn(100)), "has to catch up again");
        let t = Instant::now();
        assert_eq!(r.wait(Lsn(300)), SyncWait::Degraded);
        assert!(t.elapsed() < Duration::from_millis(100), "no wait");
        r.join(1, "s1", Lsn(300));
        assert_eq!(r.wait(Lsn(300)), SyncWait::Confirmed);
    }

    #[test]
    fn strict_waits_without_a_standby_and_past_the_timeout() {
        let r = rep(SyncMode::SyncStrict, Duration::from_millis(50));
        let w = waiter(&r, 100);
        std::thread::sleep(Duration::from_millis(200));
        assert!(!w.is_finished(), "waits without a standby");
        r.join(1, "s1", Lsn(60));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!w.is_finished(), "waits past sync_timeout");
        r.leave(1);
        std::thread::sleep(Duration::from_millis(50));
        assert!(!w.is_finished(), "waits when the standby leaves");
        r.join(2, "s2", Lsn(100));
        assert_eq!(w.join().unwrap(), SyncWait::Confirmed);
    }

    #[test]
    fn shutdown_releases_waiting_commits() {
        let r = rep(SyncMode::SyncStrict, LONG);
        let w = waiter(&r, 100);
        std::thread::sleep(Duration::from_millis(50));
        r.release();
        assert_eq!(w.join().unwrap(), SyncWait::Released);
        assert_eq!(r.wait(Lsn(200)), SyncWait::Released);

        static STOP: AtomicBool = AtomicBool::new(false);
        let r = rep(SyncMode::SyncStrict, LONG);
        r.release_on(&STOP);
        let w = waiter(&r, 100);
        std::thread::sleep(Duration::from_millis(50));
        assert!(!w.is_finished());
        STOP.store(true, Ordering::SeqCst);
        assert_eq!(w.join().unwrap(), SyncWait::Released);
    }

    #[test]
    fn with_a_witness_a_degraded_commit_waits_for_its_acknowledgement() {
        let r = rep(SyncMode::Sync, Duration::from_millis(100));
        r.require_ack();
        // Nothing has changed since the start: the witness knows that
        // there is no synchronous standby.
        assert_eq!(r.sync_report(), (0, Vec::new()));
        assert_eq!(r.wait(Lsn(10)), SyncWait::Degraded);

        r.join(1, "s1", Lsn(10));
        let (joined, names) = r.sync_report();
        assert_eq!(names, vec!["s1".to_owned()]);
        r.sync_acked(joined);

        // The standby goes away: the commit stays until the witness has
        // the empty set, not the one before it.
        let w = waiter(&r, 20);
        r.leave(1);
        std::thread::sleep(Duration::from_millis(100));
        assert!(!w.is_finished());
        r.sync_acked(joined);
        std::thread::sleep(Duration::from_millis(50));
        assert!(!w.is_finished());
        let (left, names) = r.sync_report();
        assert!(left > joined && names.is_empty());
        r.sync_acked(left);
        assert_eq!(w.join().unwrap(), SyncWait::Degraded);

        // The same after sync_timeout dropped a standby that is silent.
        r.join(2, "s2", Lsn(20));
        let w = waiter(&r, 30);
        std::thread::sleep(Duration::from_millis(300));
        assert!(!w.is_finished(), "timed out, but not acknowledged");
        let (dropped, names) = r.sync_report();
        assert!(names.is_empty());
        // A standby that catches up meanwhile confirms the commit.
        r.join(3, "s3", Lsn(30));
        assert_eq!(w.join().unwrap(), SyncWait::Confirmed);
        r.sync_acked(dropped);
        assert!(r.sync_report().0 > dropped);
    }
}
