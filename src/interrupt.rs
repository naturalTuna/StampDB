//! Statement interrupts: cancel requests and statement_timeout.
//!
//! Each session owns one [`Interrupt`]. The session marks the span in
//! which a cancel request applies ([`Interrupt::begin`] .. [`Interrupt::end`],
//! from a query message to ReadyForQuery) and arms a deadline for each
//! statement. Code that runs for long polls [`Interrupt::check`] at safe
//! points (between rows of a scan, in lock waits), where returning an
//! error leaves no page half changed; the error then aborts the statement
//! like any other (PostgreSQL's CHECK_FOR_INTERRUPTS with QueryCancelPending
//! set by SIGINT or the statement_timeout alarm).
//!
//! Unlike PostgreSQL there is no signal and no timer: a cancel sets a flag
//! from another thread, and the deadline is compared with the clock when
//! polled. A thread blocked on a condition variable is woken by whoever
//! cancels (the lock manager's waiters by [`crate::lock::LockManager::wake_all`])
//! or bounds its wait by [`Interrupt::deadline`].

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

/// Why a statement stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Interrupted {
    #[error("canceling statement due to user request")]
    Cancel,
    #[error("canceling statement due to statement timeout")]
    Timeout,
}

/// `state` bits: the span is open, and it was canceled. The rest counts
/// spans, so that a cancel aimed at one span never lands in the next.
const ACTIVE: u64 = 1;
const CANCELED: u64 = 2;
const SPAN: u64 = 4;

#[derive(Debug, Default)]
struct Inner {
    state: AtomicU64,
    /// Nanoseconds after [`base`] plus one; 0: no deadline.
    deadline: AtomicU64,
    sleep: Mutex<()>,
    cv: Condvar,
    warnings: Mutex<Vec<String>>,
}

/// One session's interrupt flag and statement deadline. Clones share it.
#[derive(Debug, Clone, Default)]
pub struct Interrupt(Arc<Inner>);

/// The origin of deadline encodings.
fn base() -> Instant {
    static BASE: OnceLock<Instant> = OnceLock::new();
    *BASE.get_or_init(Instant::now)
}

fn encode(t: Instant) -> u64 {
    let n = t.saturating_duration_since(base()).as_nanos();
    u64::try_from(n).unwrap_or(u64::MAX - 1) + 1
}

fn decode(v: u64) -> Option<Instant> {
    (v != 0).then(|| base() + Duration::from_nanos(v - 1))
}

impl Interrupt {
    pub fn new() -> Self {
        Self::default()
    }

    /// Opens a span in which [`Interrupt::cancel`] applies (a query
    /// message arrived). A cancel that came while idle is forgotten.
    pub fn begin(&self) {
        let s = &self.0.state;
        let mut cur = s.load(Ordering::SeqCst);
        loop {
            let next = (cur & !(ACTIVE | CANCELED)).wrapping_add(SPAN) | ACTIVE;
            match s.compare_exchange(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        self.0.deadline.store(0, Ordering::SeqCst);
    }

    /// Whether a span is open.
    pub fn is_active(&self) -> bool {
        self.0.state.load(Ordering::SeqCst) & ACTIVE != 0
    }

    /// Closes the span: later cancels are ignored until the next one.
    pub fn end(&self) {
        self.0
            .state
            .fetch_and(!(ACTIVE | CANCELED), Ordering::SeqCst);
        self.0.deadline.store(0, Ordering::SeqCst);
    }

    /// Starts one statement's timeout (`None`: no timeout).
    pub fn arm(&self, timeout: Option<Duration>) {
        let v = timeout.map_or(0, |t| encode(Instant::now() + t));
        self.0.deadline.store(v, Ordering::SeqCst);
    }

    /// Stops the statement's timeout.
    pub fn disarm(&self) {
        self.0.deadline.store(0, Ordering::SeqCst);
    }

    /// Cancels the open span; false (and no effect) if there is none.
    /// The caller wakes waits that do not poll (see the module comment).
    pub fn cancel(&self) -> bool {
        let s = &self.0.state;
        let mut cur = s.load(Ordering::SeqCst);
        loop {
            if cur & ACTIVE == 0 {
                return false;
            }
            match s.compare_exchange(cur, cur | CANCELED, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        // Taking the mutex orders this after a sleeper's check, so the
        // notification cannot fall between its check and its wait.
        drop(self.0.sleep.lock());
        self.0.cv.notify_all();
        true
    }

    /// Takes a cancel or timeout as handled without failing the statement
    /// (a commit that stopped waiting for a standby): clears both and
    /// leaves `warning` for the client.
    pub fn consume(&self, warning: String) {
        self.0.state.fetch_and(!CANCELED, Ordering::SeqCst);
        self.0.deadline.store(0, Ordering::SeqCst);
        self.0.warnings.lock().push(warning);
    }

    /// Warnings left by [`Interrupt::consume`] since the last call.
    pub fn take_warnings(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.warnings.lock())
    }

    /// Fails if the span was canceled or the statement's deadline passed.
    pub fn check(&self) -> Result<(), Interrupted> {
        if self.0.state.load(Ordering::SeqCst) & CANCELED != 0 {
            return Err(Interrupted::Cancel);
        }
        if let Some(d) = self.deadline()
            && Instant::now() >= d
        {
            return Err(Interrupted::Timeout);
        }
        Ok(())
    }

    /// When the statement times out, if it can.
    pub fn deadline(&self) -> Option<Instant> {
        decode(self.0.deadline.load(Ordering::SeqCst))
    }

    /// Sleeps for `d` unless interrupted first (pg_sleep).
    pub fn sleep(&self, d: Duration) -> Result<(), Interrupted> {
        let until = Instant::now() + d;
        let mut g = self.0.sleep.lock();
        loop {
            self.check()?;
            let now = Instant::now();
            if now >= until {
                return Ok(());
            }
            let wake = self.deadline().map_or(until, |dl| dl.min(until));
            self.0.cv.wait_until(&mut g, wake.max(now));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn cancel_applies_only_inside_a_span() {
        let i = Interrupt::new();
        assert!(!i.cancel(), "idle: ignored");
        i.begin();
        assert_eq!(i.check(), Ok(()));
        assert!(i.cancel());
        assert_eq!(i.check(), Err(Interrupted::Cancel));
        i.end();
        assert_eq!(i.check(), Ok(()));
        i.begin();
        assert_eq!(i.check(), Ok(()), "a new span starts clean");
    }

    #[test]
    fn deadline_times_out() {
        let i = Interrupt::new();
        i.begin();
        i.arm(Some(Duration::ZERO));
        assert_eq!(i.check(), Err(Interrupted::Timeout));
        i.disarm();
        assert_eq!(i.check(), Ok(()));
        i.arm(Some(Duration::from_secs(3600)));
        assert_eq!(i.check(), Ok(()));
        assert!(i.deadline().is_some());
        i.end();
        assert!(i.deadline().is_none());
    }

    #[test]
    fn sleep_wakes_on_cancel_and_timeout() {
        let i = Interrupt::new();
        i.begin();
        let start = Instant::now();
        assert_eq!(i.sleep(Duration::from_millis(20)), Ok(()));
        assert!(start.elapsed() >= Duration::from_millis(20));

        let c = i.clone();
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            c.cancel()
        });
        let start = Instant::now();
        assert_eq!(i.sleep(Duration::from_secs(30)), Err(Interrupted::Cancel));
        assert!(start.elapsed() < Duration::from_secs(10));
        assert!(t.join().unwrap());

        i.begin();
        i.arm(Some(Duration::from_millis(50)));
        let start = Instant::now();
        assert_eq!(i.sleep(Duration::from_secs(30)), Err(Interrupted::Timeout));
        assert!(start.elapsed() < Duration::from_secs(10));
    }
}
