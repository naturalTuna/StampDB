//! A writer node's hold on its lease (DESIGN r25): it gets the lease
//! from the witness before it writes anything, and a thread renews it
//! every third of its time for as long as the node runs.
//!
//! Without the witness the lease runs out and the node's next write
//! aborts it ([`super::fence::FencedBackend`]). When the witness says
//! another node leads, the lease is given up at once. A clean shutdown
//! gives the lease up itself ([`Farewell`]).
//!
//! A standby tells the witness every second that it is alive and how
//! much WAL it has ([`Heartbeats`]), and learns from an answer that it
//! is to promote itself, with its first lease.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use thiserror::Error;

use super::client::{ClientError, Heartbeat, Renewal, WitnessClient};
use super::failpoint;
use super::fence::Lease;
use crate::server::log::log;
use crate::storage::page::Lsn;
use crate::wal::Wal;

/// Pause between attempts to reach a witness that does not answer.
const RETRY: Duration = Duration::from_secs(1);
/// How often a waiting thread looks at its stop flag.
const TICK: Duration = Duration::from_millis(50);

#[derive(Debug, Error)]
pub enum NodeError {
    #[error(
        "the witness says \"{leader}\" leads epoch {epoch}: this node cannot run as a primary \
         (make it a standby of \"{leader}\": tidemark make-standby after a clean shutdown, \
         otherwise a new base backup)"
    )]
    NotLeader { epoch: u64, leader: String },

    #[error("the witness refused the writer lease: {0}")]
    Refused(String),

    #[error("stopped while waiting for the writer lease")]
    Stopped,
}

/// How often a standby tells the witness that it is alive.
pub const HEARTBEAT: Duration = Duration::from_secs(1);

/// The writer's set of synchronous standbys, as reported to the witness
/// with each renewal (DESIGN r25).
pub trait SyncReport: Send + Sync {
    /// The names of the standbys commits wait for now, and a number that
    /// changes whenever that set does.
    fn current(&self) -> (u64, Vec<String>);

    /// The witness has the set that [`SyncReport::current`] returned
    /// with `generation`.
    fn acknowledged(&self, generation: u64);
}

impl SyncReport for Arc<Wal> {
    fn current(&self) -> (u64, Vec<String>) {
        self.sync_rep().sync_report()
    }

    fn acknowledged(&self, generation: u64) {
        self.sync_rep().sync_acked(generation);
    }
}

/// How long one exchange with the witness may take under a lease of
/// `time`: a renewal is due every third of it.
fn call_timeout(time: Duration) -> Duration {
    (time / 3).max(Duration::from_millis(10))
}

/// Sleeps for `pause`; false if `stop` was set meanwhile.
fn pause_unless(stop: &AtomicBool, pause: Duration) -> bool {
    let until = Instant::now() + pause;
    loop {
        if stop.load(Ordering::SeqCst) {
            return false;
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return true;
        }
        std::thread::sleep(left.min(TICK));
    }
}

/// Gets the writer lease for the node `name`, whose control file records
/// `epoch` (0: it has never led). Returns the lease, already granted for
/// the epoch the witness answered with, and the lease time.
///
/// The granted epoch differs from `epoch` when this node is the first
/// leader of the cluster: the caller records it in the control file
/// before any other write. A witness that cannot be reached is asked
/// again every second until `stop` is set; a witness that names another
/// leader or refuses ends the wait with an error.
pub fn acquire(
    client: &mut WitnessClient,
    name: &str,
    epoch: u64,
    stop: &AtomicBool,
) -> Result<(Arc<Lease>, Duration), NodeError> {
    let mut reported: Option<String> = None;
    loop {
        match client.renew(name, epoch, &[]) {
            Ok(Renewal::Granted {
                epoch: granted,
                requested,
                time,
            }) => {
                let lease = Arc::new(Lease::new(epoch));
                lease.grant(granted, requested, time);
                return Ok((lease, time));
            }
            Ok(Renewal::NotLeader { epoch, leader }) => {
                return Err(NodeError::NotLeader { epoch, leader });
            }
            Err(ClientError::Witness(message)) => return Err(NodeError::Refused(message)),
            Err(e) => {
                let text = e.to_string();
                if reported.as_ref() != Some(&text) {
                    log(
                        "LOG",
                        None,
                        &format!("waiting for the writer lease: {text}"),
                    );
                    reported = Some(text);
                }
            }
        }
        if !pause_unless(stop, RETRY) {
            return Err(NodeError::Stopped);
        }
    }
}

#[derive(Default)]
struct Shared {
    stop: AtomicBool,
    sync: Mutex<Option<Box<dyn SyncReport>>>,
}

/// The thread that keeps a writer's lease renewed.
pub struct LeaseKeeper {
    shared: Arc<Shared>,
    name: String,
    lease: Arc<Lease>,
    thread: Option<JoinHandle<WitnessClient>>,
}

impl std::fmt::Debug for LeaseKeeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseKeeper")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl LeaseKeeper {
    /// Renews `lease` (granted for `time`) for the node `name`, every
    /// third of the lease time, sooner after a failed attempt and when
    /// the set of synchronous standbys has changed.
    ///
    /// If the witness answers that this node does not lead its epoch any
    /// more, the lease is revoked, `lost` is called with the reason, and
    /// the thread ends: a server aborts there.
    pub fn start(
        mut client: WitnessClient,
        name: String,
        lease: Arc<Lease>,
        time: Duration,
        lost: impl FnOnce(String) + Send + 'static,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared::default());
        let thread = {
            let (shared, name, lease) = (shared.clone(), name.clone(), lease.clone());
            std::thread::Builder::new()
                .name("lease keeper".into())
                .spawn(move || {
                    client.set_timeout(call_timeout(time));
                    if let Some(reason) = keep(&mut client, &name, &lease, time, &shared) {
                        lease.revoke();
                        // Tests hold the process here to see what a
                        // write that had passed its check still does.
                        failpoint::hit("lease-lost");
                        lost(reason);
                    }
                    client
                })?
        };
        Ok(Self {
            shared,
            name,
            lease,
            thread: Some(thread),
        })
    }

    /// From now on each renewal reports the standbys of `source` as
    /// synchronous: the ones the witness may promote (DESIGN r25). A
    /// change of the set is reported within a moment, and acknowledged
    /// to `source` once the witness has it.
    pub fn report_sync(&self, source: Box<dyn SyncReport>) {
        *self.shared.sync.lock() = Some(source);
    }

    /// Ends the renewals; the lease runs out on its own.
    pub fn stop(mut self) {
        self.halt();
    }

    /// Ends the renewals at a clean shutdown, once nothing is written
    /// any more, keeping what the witness is to be told: call it while
    /// the standbys are still connected, and [`Farewell::resign`] after
    /// they have got the rest of the WAL.
    pub fn finish(mut self) -> Option<Farewell> {
        let sync = self
            .shared
            .sync
            .lock()
            .as_ref()
            .map_or_else(Vec::new, |s| s.current().1);
        let client = self.halt()?;
        Some(Farewell {
            client,
            name: std::mem::take(&mut self.name),
            lease: self.lease.clone(),
            sync,
        })
    }

    fn halt(&mut self) -> Option<WitnessClient> {
        self.shared.stop.store(true, Ordering::SeqCst);
        // The thread does not panic (panic = abort).
        self.thread.take().and_then(|t| t.join().ok())
    }
}

impl Drop for LeaseKeeper {
    fn drop(&mut self) {
        self.halt();
    }
}

/// What is left of a [`LeaseKeeper`] at a clean shutdown.
#[derive(Debug)]
pub struct Farewell {
    client: WitnessClient,
    name: String,
    lease: Arc<Lease>,
    sync: Vec<String>,
}

impl Farewell {
    /// Gives the lease up and tells the witness, so that it need not
    /// wait for the lease to run out before it promotes a synchronous
    /// standby that has the WAL up to `flushed`, where it ends. From
    /// here on this process cannot write.
    pub fn resign(mut self, flushed: Lsn) -> Result<(), ClientError> {
        let epoch = self.lease.epoch();
        self.lease.revoke();
        self.client.resign(&self.name, epoch, &self.sync, flushed)
    }
}

/// Waits for the next renewal: `pause`, or less when the set of
/// synchronous standbys is not the one last acknowledged (`kick`).
/// False if stopped.
fn wait_renewal(shared: &Shared, pause: Duration, acked: Option<u64>, kick: bool) -> bool {
    let until = Instant::now() + pause;
    loop {
        if shared.stop.load(Ordering::SeqCst) {
            return false;
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return true;
        }
        if kick
            && let Some(s) = shared.sync.lock().as_ref()
            && Some(s.current().0) != acked
        {
            return true;
        }
        std::thread::sleep(left.min(TICK));
    }
}

/// The renewal loop: `None` when stopped, the reason when the lease is
/// lost to another leader.
fn keep(
    client: &mut WitnessClient,
    name: &str,
    lease: &Lease,
    mut time: Duration,
    shared: &Shared,
) -> Option<String> {
    let mut failing = false;
    // The generation of the sync set the witness has.
    let mut acked = None;
    loop {
        let pause = if failing {
            (time / 10).max(Duration::from_millis(10))
        } else {
            time / 3
        };
        if !wait_renewal(shared, pause, acked, !failing) {
            return None;
        }
        let (generation, sync) = match shared.sync.lock().as_ref() {
            Some(s) => {
                let (g, names) = s.current();
                (Some(g), names)
            }
            None => (None, Vec::new()),
        };
        let epoch = lease.epoch();
        match client.renew(name, epoch, &sync) {
            Ok(Renewal::Granted {
                epoch: granted,
                requested,
                time: t,
            }) if granted == epoch => {
                lease.grant(granted, requested, t);
                if let (Some(g), Some(s)) = (generation, shared.sync.lock().as_ref()) {
                    s.acknowledged(g);
                    acked = Some(g);
                }
                if t != time {
                    time = t;
                    client.set_timeout(call_timeout(t));
                }
                if failing {
                    failing = false;
                    log("LOG", None, "the writer lease is renewed again");
                }
            }
            Ok(Renewal::Granted { epoch: granted, .. }) => {
                return Some(format!(
                    "the witness answered the renewal of epoch {epoch} with a lease of epoch {granted}"
                ));
            }
            Ok(Renewal::NotLeader { epoch, leader }) => {
                return Some(format!("\"{leader}\" leads epoch {epoch} now"));
            }
            Err(e) => {
                if !failing {
                    failing = true;
                    log(
                        "WARNING",
                        None,
                        &format!(
                            "could not renew the writer lease of epoch {epoch}: {e} \
                             (it holds for another {} ms; writes after that abort the server)",
                            lease.remaining().as_millis()
                        ),
                    );
                }
            }
        }
    }
}

/// The witness's order to a standby to promote itself: it leads `epoch`
/// and holds its lease for `time` from `requested`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Promotion {
    pub epoch: u64,
    pub requested: Instant,
    pub time: Duration,
}

#[derive(Debug, Default)]
struct BeatShared {
    stop: AtomicBool,
    promotion: Mutex<Option<Promotion>>,
}

/// A standby's heartbeats to the witness. They end with the order to
/// promote, which the standby's main loop picks up.
#[derive(Debug)]
pub struct Heartbeats {
    shared: Arc<BeatShared>,
    thread: Option<JoinHandle<WitnessClient>>,
}

impl Heartbeats {
    /// Tells the witness every `interval` that the standby `name` is
    /// alive, with the WAL position `flushed` returns.
    pub fn start(
        client: WitnessClient,
        name: String,
        interval: Duration,
        flushed: impl Fn() -> Lsn + Send + 'static,
    ) -> io::Result<Self> {
        Self::run(client, name, interval, "standby", move |c, name| {
            c.heartbeat(name, flushed())
        })
    }

    /// Tells the witness every `interval` that the reader `name` on the
    /// writer's shared storage is alive.
    pub fn start_reader(
        client: WitnessClient,
        name: String,
        interval: Duration,
    ) -> io::Result<Self> {
        Self::run(client, name, interval, "reader", |c, name| {
            c.reader_heartbeat(name)
        })
    }

    fn run(
        mut client: WitnessClient,
        name: String,
        interval: Duration,
        what: &'static str,
        beat: impl Fn(&mut WitnessClient, &str) -> Result<Heartbeat, ClientError> + Send + 'static,
    ) -> io::Result<Self> {
        let shared = Arc::new(BeatShared::default());
        let thread = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("witness heartbeat".into())
                .spawn(move || {
                    let mut failing = false;
                    while !shared.stop.load(Ordering::SeqCst) {
                        match beat(&mut client, &name) {
                            Ok(Heartbeat::Leader { .. }) => failing = false,
                            Ok(Heartbeat::Promote {
                                epoch,
                                requested,
                                time,
                            }) => {
                                *shared.promotion.lock() = Some(Promotion {
                                    epoch,
                                    requested,
                                    time,
                                });
                                break;
                            }
                            Err(e) => {
                                if !failing {
                                    failing = true;
                                    log(
                                        "LOG",
                                        None,
                                        &format!(
                                            "witness heartbeat failed: {e}; this {what} is \
                                             not promoted automatically until it succeeds"
                                        ),
                                    );
                                }
                            }
                        }
                        if !pause_unless(&shared.stop, interval) {
                            break;
                        }
                    }
                    client
                })?
        };
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    /// The order to promote, once the witness has given it.
    pub fn promotion(&self) -> Option<Promotion> {
        *self.shared.promotion.lock()
    }

    /// Ends the heartbeats and returns the connection, which a promoted
    /// node goes on to renew its lease with.
    pub fn stop(mut self) -> Option<WitnessClient> {
        self.halt()
    }

    fn halt(&mut self) -> Option<WitnessClient> {
        self.shared.stop.store(true, Ordering::SeqCst);
        // The thread does not panic (panic = abort).
        self.thread.take().and_then(|t| t.join().ok())
    }
}

impl Drop for Heartbeats {
    fn drop(&mut self) {
        self.halt();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;
    use crate::cluster::witness::{Witness, WitnessConfig};
    use crate::storage::backend::{FenceSource, FenceToken};
    use crate::storage::page::Lsn;

    const SECRET: &[u8] = b"0123456789abcdef";

    fn config(port: u16, lease_ms: u64, margin_ms: u64) -> WitnessConfig {
        WitnessConfig {
            listen_addresses: vec!["127.0.0.1".into()],
            port,
            lease_time: Duration::from_millis(lease_ms),
            lease_margin: Duration::from_millis(margin_ms),
            ..WitnessConfig::default()
        }
    }

    fn client_at(addr: &str) -> WitnessClient {
        WitnessClient::new(addr, SECRET.to_vec(), Duration::from_secs(5))
    }

    fn client(w: &Witness) -> WitnessClient {
        client_at(&w.local_addrs()[0].to_string())
    }

    fn never() -> AtomicBool {
        AtomicBool::new(false)
    }

    /// A sync set a test changes by hand, recording what was
    /// acknowledged.
    #[derive(Default)]
    struct Report {
        set: Mutex<(u64, Vec<String>)>,
        acked: Mutex<Vec<u64>>,
    }

    impl SyncReport for Arc<Report> {
        fn current(&self) -> (u64, Vec<String>) {
            self.set.lock().clone()
        }

        fn acknowledged(&self, generation: u64) {
            let mut a = self.acked.lock();
            if a.last() != Some(&generation) {
                a.push(generation);
            }
        }
    }

    #[test]
    fn the_first_writer_gets_the_lease_and_a_second_is_refused() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(0, 5000, 100), SECRET.to_vec()).unwrap();
        let (lease, time) = acquire(&mut client(&w), "a", 0, &never()).unwrap();
        assert_eq!(time, Duration::from_secs(5));
        assert_eq!(lease.epoch(), 1, "the witness's epoch, not the node's 0");
        assert_eq!(lease.fence_token(), FenceToken::new(1));
        assert_eq!(lease.check(FenceToken::new(1)), Ok(()));

        let e = acquire(&mut client(&w), "b", 0, &never()).unwrap_err();
        assert!(
            matches!(&e, NodeError::NotLeader { epoch: 1, leader } if leader == "a"),
            "{e}"
        );
        assert!(e.to_string().contains("\"a\" leads epoch 1"), "{e}");

        // The leader again, as after a restart: the same epoch.
        let (lease, _) = acquire(&mut client(&w), "a", 1, &never()).unwrap();
        assert_eq!(lease.epoch(), 1);
        // Under its name with another epoch: refused, not retried.
        let e = acquire(&mut client(&w), "a", 0, &never()).unwrap_err();
        assert!(matches!(e, NodeError::Refused(_)), "{e}");
    }

    #[test]
    fn waiting_for_an_absent_witness_ends_with_the_stop_flag() {
        // Nothing listens on this port any more.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let stop = Arc::new(AtomicBool::new(false));
        let waiter = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                acquire(&mut client_at(&format!("127.0.0.1:{port}")), "a", 0, &stop)
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(!waiter.is_finished(), "keeps asking");
        stop.store(true, Ordering::SeqCst);
        assert!(matches!(waiter.join().unwrap(), Err(NodeError::Stopped)));
    }

    #[test]
    fn the_keeper_renews_reports_sync_standbys_and_gives_up_a_lost_lease() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(0, 1000, 50), SECRET.to_vec()).unwrap();
        let (lease, time) = acquire(&mut client(&w), "a", 0, &never()).unwrap();
        let (tx, rx) = mpsc::channel();
        let keeper = LeaseKeeper::start(client(&w), "a".into(), lease.clone(), time, move |r| {
            tx.send(r).unwrap()
        })
        .unwrap();
        let report = Arc::new(Report::default());
        *report.set.lock() = (1, vec!["b".to_owned()]);
        keeper.report_sync(Box::new(report.clone()));

        // Well past the first grant: the lease holds, and the standby is
        // not promoted.
        let mut b = client(&w);
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(2500) {
            assert!(!lease.remaining().is_zero(), "renewed");
            assert_eq!(
                b.heartbeat("b", Lsn(10)).unwrap(),
                Heartbeat::Leader {
                    epoch: 1,
                    leader: "a".into()
                }
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(rx.try_recv().is_err());
        assert_eq!(*report.acked.lock(), vec![1]);

        // A change of the set is reported without waiting for the next
        // renewal (a third of the lease time).
        *report.set.lock() = (2, vec!["b".to_owned(), "c".to_owned()]);
        let changed = Instant::now();
        while *report.acked.lock() != vec![1, 2] {
            assert!(changed.elapsed() < Duration::from_secs(20), "not reported");
            std::thread::sleep(Duration::from_millis(5));
        }
        *report.set.lock() = (3, vec!["b".to_owned()]);
        while *report.acked.lock() != vec![1, 2, 3] {
            assert!(changed.elapsed() < Duration::from_secs(20), "not reported");
            std::thread::sleep(Duration::from_millis(5));
        }

        // The renewals end: the lease runs out, and b, reported as
        // synchronous, is promoted.
        keeper.stop();
        let start = Instant::now();
        loop {
            match b.heartbeat("b", Lsn(10)).unwrap() {
                Heartbeat::Leader { .. } => std::thread::sleep(Duration::from_millis(20)),
                Heartbeat::Promote { epoch, .. } => {
                    assert_eq!(epoch, 2);
                    break;
                }
            }
            assert!(start.elapsed() < Duration::from_secs(20), "no promotion");
        }
        assert!(lease.remaining().is_zero(), "ran out here first");

        // The old writer wakes up with a lease that looks valid: its
        // first renewal takes it away.
        lease.grant(1, Instant::now(), Duration::from_secs(600));
        let (tx, rx) = mpsc::channel();
        let keeper = LeaseKeeper::start(client(&w), "a".into(), lease.clone(), time, move |r| {
            tx.send(r).unwrap()
        })
        .unwrap();
        let reason = rx.recv_timeout(Duration::from_secs(20)).unwrap();
        assert_eq!(reason, "\"b\" leads epoch 2 now");
        assert!(lease.remaining().is_zero(), "revoked");
        keeper.stop();
    }

    #[test]
    fn the_lease_runs_out_without_the_witness_and_returns_with_it() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(0, 300, 50), SECRET.to_vec()).unwrap();
        let port = w.local_addrs()[0].port();
        let (lease, time) = acquire(&mut client(&w), "a", 0, &never()).unwrap();
        let keeper = LeaseKeeper::start(client(&w), "a".into(), lease.clone(), time, |r| {
            panic!("{r}")
        })
        .unwrap();
        w.stop();
        std::thread::sleep(Duration::from_millis(400));
        assert!(lease.remaining().is_zero(), "nothing renews it");

        // The witness is back with the leader on record: the next
        // attempt renews the lease of the same epoch.
        let w = Witness::start(t.path(), &config(port, 300, 50), SECRET.to_vec()).unwrap();
        let start = Instant::now();
        while lease.remaining().is_zero() {
            assert!(start.elapsed() < Duration::from_secs(20), "not renewed");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(lease.epoch(), 1);
        keeper.stop();
        drop(w);
    }

    #[test]
    fn a_clean_shutdown_hands_over_without_waiting_for_the_lease() {
        let t = tempfile::tempdir().unwrap();
        // A lease far longer than the test.
        let w = Witness::start(t.path(), &config(0, 600_000, 1000), SECRET.to_vec()).unwrap();
        let (lease, time) = acquire(&mut client(&w), "a", 0, &never()).unwrap();
        let keeper = LeaseKeeper::start(client(&w), "a".into(), lease.clone(), time, |r| {
            panic!("{r}")
        })
        .unwrap();
        let report = Arc::new(Report::default());
        *report.set.lock() = (1, vec!["b".to_owned()]);
        keeper.report_sync(Box::new(report.clone()));

        let flushed = Arc::new(std::sync::atomic::AtomicU64::new(90));
        let beats = {
            let flushed = flushed.clone();
            Heartbeats::start(
                client(&w),
                "b".into(),
                Duration::from_millis(20),
                move || Lsn(flushed.load(Ordering::SeqCst)),
            )
            .unwrap()
        };
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(beats.promotion(), None);

        // The writer shuts down with its WAL ending at 100; b still
        // lacks the end of it.
        let farewell = keeper.finish().unwrap();
        farewell.resign(Lsn(100)).unwrap();
        assert!(lease.remaining().is_zero(), "given up");
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(beats.promotion(), None);

        flushed.store(100, Ordering::SeqCst);
        let start = Instant::now();
        let p = loop {
            if let Some(p) = beats.promotion() {
                break p;
            }
            assert!(start.elapsed() < Duration::from_secs(20), "no promotion");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert_eq!((p.epoch, p.time), (2, Duration::from_secs(600)));

        // The connection of the heartbeats renews the new leader's lease.
        let mut c = beats.stop().unwrap();
        assert!(matches!(
            c.renew("b", 2, &[]).unwrap(),
            Renewal::Granted { epoch: 2, .. }
        ));
    }
    #[test]
    fn a_reader_is_ordered_to_lead_before_a_synchronous_standby() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(0, 300, 100), SECRET.to_vec()).unwrap();
        let mut a = client(&w);
        assert!(matches!(
            a.renew("a", 0, &["b".to_owned()]).unwrap(),
            Renewal::Granted { epoch: 1, .. }
        ));
        let standby = Heartbeats::start(client(&w), "b".into(), Duration::from_millis(20), || {
            Lsn(100)
        })
        .unwrap();
        let reader =
            Heartbeats::start_reader(client(&w), "r".into(), Duration::from_millis(20)).unwrap();
        // The writer stops renewing: the reader gets the order once the
        // lease and its margin have run out.
        let start = Instant::now();
        let p = loop {
            if let Some(p) = reader.promotion() {
                break p;
            }
            assert!(start.elapsed() < Duration::from_secs(20), "no promotion");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(start.elapsed() >= Duration::from_millis(300), "too early");
        assert_eq!((p.epoch, p.time), (2, Duration::from_millis(300)));
        assert_eq!(standby.promotion(), None);
        assert_eq!(w.state().leader, "r");
        // The reader's first renewal, on the heartbeats' connection.
        let mut c = reader.stop().unwrap();
        assert!(matches!(
            c.renew("r", 2, &[]).unwrap(),
            Renewal::Granted { epoch: 2, .. }
        ));
        assert_eq!(standby.promotion(), None);
    }
}
