//! A writer node's hold on its lease (DESIGN r25): it gets the lease
//! from the witness before it writes anything, and a thread renews it
//! every third of its time for as long as the node runs.
//!
//! Without the witness the lease runs out and the node's next write
//! aborts it ([`super::fence::FencedBackend`]). When the witness says
//! another node leads, the lease is given up at once.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use thiserror::Error;

use super::client::{ClientError, Renewal, WitnessClient};
use super::fence::Lease;
use crate::server::log::log;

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

/// Supplies the names of the standbys commits currently wait for.
pub type SyncSource = Box<dyn Fn() -> Vec<String> + Send + Sync>;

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
    sync: Mutex<Option<SyncSource>>,
}

/// The thread that keeps a writer's lease renewed.
pub struct LeaseKeeper {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for LeaseKeeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseKeeper").finish_non_exhaustive()
    }
}

impl LeaseKeeper {
    /// Renews `lease` (granted for `time`) for the node `name`, every
    /// third of the lease time, sooner after a failed attempt.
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
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("lease keeper".into())
                .spawn(move || {
                    client.set_timeout(call_timeout(time));
                    if let Some(reason) = keep(&mut client, &name, &lease, time, &shared) {
                        lease.revoke();
                        lost(reason);
                    }
                })?
        };
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    /// From now on each renewal reports the standbys `source` names as
    /// synchronous: the ones the witness may promote (DESIGN r25).
    pub fn report_sync(&self, source: SyncSource) {
        *self.shared.sync.lock() = Some(source);
    }

    /// Ends the renewals; the lease runs out on its own.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            // The thread does not panic (panic = abort).
            let _ = t.join();
        }
    }
}

impl Drop for LeaseKeeper {
    fn drop(&mut self) {
        self.halt();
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
    loop {
        let pause = if failing {
            (time / 10).max(Duration::from_millis(10))
        } else {
            time / 3
        };
        if !pause_unless(&shared.stop, pause) {
            return None;
        }
        let sync = shared.sync.lock().as_ref().map_or_else(Vec::new, |f| f());
        let epoch = lease.epoch();
        match client.renew(name, epoch, &sync) {
            Ok(Renewal::Granted {
                epoch: granted,
                requested,
                time: t,
            }) if granted == epoch => {
                lease.grant(granted, requested, t);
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

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;
    use crate::cluster::client::Heartbeat;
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
        let w = Witness::start(t.path(), &config(0, 300, 50), SECRET.to_vec()).unwrap();
        let (lease, time) = acquire(&mut client(&w), "a", 0, &never()).unwrap();
        let (tx, rx) = mpsc::channel();
        let keeper = LeaseKeeper::start(client(&w), "a".into(), lease.clone(), time, move |r| {
            tx.send(r).unwrap()
        })
        .unwrap();
        keeper.report_sync(Box::new(|| vec!["b".to_owned()]));

        // Well past the first grant: the lease holds, and the standby is
        // not promoted.
        let mut b = client(&w);
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(900) {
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
}
