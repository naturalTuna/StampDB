//! The readers attached to a writer on shared storage, and the flush
//! constraint they impose (DESIGN: writer/reader coordination).
//!
//! The writer writes a page to disk only if every attached reader has
//! taken the WAL in up to the page's LSN ([`ReaderSet::may_flush`]): a
//! reader then never finds a page on disk that is newer than what it
//! has replayed. The WAL senders feed the readers' replay positions.
//!
//! A write that has to happen (a buffer needed for another page, a
//! checkpoint) waits for the readers ([`ReaderSet::wait_for`]), but not
//! for long: readers still behind after `flush_wait` are excluded. An
//! excluded reader no longer holds the writer back; its sender tells it
//! and disconnects, and the reader must start over. A reader that falls
//! more than `max_lag` bytes behind the writer's flushed WAL is excluded
//! as well, before anything has to wait for it.
//!
//! The constraint covers readers while they are attached. A reader that
//! has just attached may still meet pages written before it did: it is
//! safe once it has replayed up to the writer's flushed position at that
//! time.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::server::log::log;
use crate::storage::page::Lsn;

/// Default of `flush_wait` (reader_flush_timeout).
pub const DEFAULT_FLUSH_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct Entry {
    name: String,
    replayed: Lsn,
    /// Dropped from the constraint; its sender has yet to disconnect it.
    excluded: bool,
}

#[derive(Debug)]
struct State {
    readers: HashMap<u64, Entry>,
    flush_wait: Duration,
    /// 0: no limit.
    max_lag: u64,
}

/// The attached readers of a writer.
#[derive(Debug)]
pub struct ReaderSet {
    state: Mutex<State>,
    cv: Condvar,
    /// The smallest replay position among the readers that count
    /// (`u64::MAX` without any): pages up to here may be written.
    limit: AtomicU64,
}

impl Default for ReaderSet {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                readers: HashMap::new(),
                flush_wait: DEFAULT_FLUSH_WAIT,
                max_lag: 0,
            }),
            cv: Condvar::new(),
            limit: AtomicU64::new(u64::MAX),
        }
    }
}

impl ReaderSet {
    /// Sets how long a page write waits for readers before those behind
    /// are excluded, and how many bytes of WAL a reader may be behind
    /// (0: any).
    pub fn configure(&self, flush_wait: Duration, max_lag: u64) {
        let mut st = self.state.lock();
        st.flush_wait = flush_wait;
        st.max_lag = max_lag;
    }

    fn update(&self, st: &State) {
        let limit = st
            .readers
            .values()
            .filter(|e| !e.excluded)
            .map(|e| e.replayed.0)
            .min()
            .unwrap_or(u64::MAX);
        self.limit.store(limit, Ordering::SeqCst);
        self.cv.notify_all();
    }

    /// Reader `id` has attached, having replayed up to `replayed`.
    pub fn join(&self, id: u64, name: &str, replayed: Lsn) {
        let mut st = self.state.lock();
        st.readers.insert(
            id,
            Entry {
                name: name.to_owned(),
                replayed,
                excluded: false,
            },
        );
        self.update(&st);
    }

    /// Reader `id` has replayed up to `replayed`; `flushed` is the
    /// writer's flushed position now. Returns `false` if the reader is
    /// (now) excluded: its sender must disconnect it.
    pub fn report(&self, id: u64, replayed: Lsn, flushed: Lsn) -> bool {
        let mut st = self.state.lock();
        let max_lag = st.max_lag;
        let Some(e) = st.readers.get_mut(&id) else {
            return false;
        };
        if e.excluded {
            return false;
        }
        e.replayed = e.replayed.max(replayed);
        let lag = flushed.0.saturating_sub(e.replayed.0);
        if max_lag > 0 && lag > max_lag {
            e.excluded = true;
            log(
                "WARNING",
                None,
                &format!(
                    "reader \"{}\" is {lag} bytes of WAL behind (replayed {}, flushed {flushed}), \
                     more than reader_max_lag: excluding it",
                    e.name, e.replayed
                ),
            );
        }
        let ok = !e.excluded;
        self.update(&st);
        ok
    }

    /// Reader `id` is gone.
    pub fn leave(&self, id: u64) {
        let mut st = self.state.lock();
        if st.readers.remove(&id).is_some() {
            self.update(&st);
        }
    }

    /// Whether reader `id` has been excluded.
    pub fn is_excluded(&self, id: u64) -> bool {
        self.state
            .lock()
            .readers
            .get(&id)
            .is_some_and(|e| e.excluded)
    }

    /// Number of readers that hold the writer back.
    pub fn count(&self) -> usize {
        self.state
            .lock()
            .readers
            .values()
            .filter(|e| !e.excluded)
            .count()
    }

    /// The flush constraint: whether a page with LSN `page_lsn` may be
    /// written to the shared storage now.
    pub fn may_flush(&self, page_lsn: Lsn) -> bool {
        page_lsn.0 <= self.limit.load(Ordering::SeqCst)
    }

    /// Waits until a page with LSN `lsn` may be written: until every
    /// reader has replayed up to it, or `flush_wait` has passed, after
    /// which the readers still behind are excluded. The WAL must be
    /// flushed up to `lsn`, or the readers cannot get there.
    pub fn wait_for(&self, lsn: Lsn) {
        if self.may_flush(lsn) {
            return;
        }
        let mut st = self.state.lock();
        let deadline = Instant::now() + st.flush_wait;
        loop {
            if st.readers.values().all(|e| e.excluded || e.replayed >= lsn) {
                return;
            }
            if self.cv.wait_until(&mut st, deadline).timed_out() {
                break;
            }
        }
        let waited = st.flush_wait;
        for e in st.readers.values_mut() {
            if !e.excluded && e.replayed < lsn {
                e.excluded = true;
                log(
                    "WARNING",
                    None,
                    &format!(
                        "reader \"{}\" has replayed only up to {}, a page write needs {lsn} \
                         (waited {waited:?}): excluding it",
                        e.name, e.replayed
                    ),
                );
            }
        }
        self.update(&st);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn the_slowest_reader_sets_the_limit() {
        let rs = ReaderSet::default();
        assert!(rs.may_flush(Lsn(u64::MAX)));
        rs.join(1, "r1", Lsn(100));
        rs.join(2, "r2", Lsn(300));
        assert_eq!(rs.count(), 2);
        assert!(rs.may_flush(Lsn(100)));
        assert!(!rs.may_flush(Lsn(101)));
        assert!(rs.report(1, Lsn(400), Lsn(400)));
        assert!(rs.may_flush(Lsn(300)));
        assert!(!rs.may_flush(Lsn(301)));
        // Positions never go back.
        assert!(rs.report(2, Lsn(200), Lsn(400)));
        assert!(rs.may_flush(Lsn(300)));
        rs.leave(2);
        assert!(rs.may_flush(Lsn(400)));
        rs.leave(1);
        assert!(rs.may_flush(Lsn(u64::MAX)));
        // An unknown reader is told to go.
        assert!(!rs.report(7, Lsn(1), Lsn(1)));
    }

    #[test]
    fn a_write_waits_for_the_readers() {
        let rs = Arc::new(ReaderSet::default());
        rs.join(1, "r1", Lsn(100));
        let t = {
            let rs = rs.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                rs.report(1, Lsn(500), Lsn(500));
            })
        };
        let start = Instant::now();
        rs.wait_for(Lsn(500));
        assert!(start.elapsed() >= Duration::from_millis(90));
        assert!(start.elapsed() < Duration::from_secs(4));
        assert!(rs.may_flush(Lsn(500)));
        assert!(!rs.is_excluded(1));
        t.join().unwrap();
    }

    #[test]
    fn readers_still_behind_after_the_wait_are_excluded() {
        let rs = ReaderSet::default();
        rs.configure(Duration::from_millis(100), 0);
        rs.join(1, "slow", Lsn(100));
        rs.join(2, "fast", Lsn(900));
        let start = Instant::now();
        rs.wait_for(Lsn(500));
        assert!(start.elapsed() >= Duration::from_millis(90));
        assert!(rs.is_excluded(1));
        assert!(!rs.is_excluded(2));
        assert_eq!(rs.count(), 1);
        // The slow reader no longer counts, and is told so.
        assert!(rs.may_flush(Lsn(900)));
        assert!(!rs.report(1, Lsn(950), Lsn(950)));
        assert!(rs.report(2, Lsn(950), Lsn(950)));
        // Nothing to wait for now.
        let start = Instant::now();
        rs.wait_for(Lsn(950));
        assert!(start.elapsed() < Duration::from_millis(50));
    }

    #[test]
    fn a_reader_too_far_behind_is_excluded() {
        let rs = ReaderSet::default();
        rs.configure(DEFAULT_FLUSH_WAIT, 1000);
        rs.join(1, "r1", Lsn(100));
        assert!(rs.report(1, Lsn(200), Lsn(1200)));
        assert!(!rs.report(1, Lsn(200), Lsn(1201)));
        assert!(rs.is_excluded(1));
        assert!(rs.may_flush(Lsn(u64::MAX)));
    }
}
