//! The WAL receiver (DESIGN r19): a standby's thread that streams the
//! primary's WAL into the local log.
//!
//! It connects to the primary's replication port, authenticates (HMAC,
//! r16), asks to stream from where the local WAL ends on the local
//! timeline, and appends each chunk as received (the standby's WAL is a
//! byte copy), flushes it, and reports its flush and replay positions.
//! Keepalives are answered the same way. When the connection breaks or
//! the primary refuses, it tries again after a pause, like PostgreSQL's
//! walreceiver with wal_retrieve_retry_interval.
//!
//! A primary on a newer timeline answers the start request with that
//! timeline's history instead of WAL (DESIGN r22). The receiver then ends
//! and reports it ([`WalReceiver::timeline_switch`]); the standby switches
//! timelines and starts a new receiver.
//!
//! Replay is not done here: the replay loop follows the flushed position
//! of the local WAL and reports its progress with
//! [`WalReceiver::set_replayed`].

use std::io;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use thiserror::Error;

use super::auth;
use super::protocol::{Msg, ProtoError, read_msg, write_msg};
use crate::server::log::log;
use crate::storage::page::Lsn;
use crate::txn::Xid;
use crate::wal::{Wal, WalError};

/// Longest wait for a TCP connection to the primary.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Settings of the WAL receiver.
#[derive(Debug, Clone)]
pub struct ReceiverConfig {
    /// The primary's replication address (`host:port`).
    pub primary: String,
    /// The shared secret.
    pub secret: Vec<u8>,
    /// The name sent in the start request (shown on the primary).
    pub name: String,
    /// Pause before connecting again (wal_retrieve_retry_interval).
    pub retry: Duration,
    /// A primary silent for this long is given up on (zero: never).
    pub timeout: Duration,
}

#[derive(Debug, Error)]
pub(super) enum RecvError {
    #[error(transparent)]
    Proto(#[from] ProtoError),

    #[error(transparent)]
    Wal(#[from] WalError),

    #[error("{0}")]
    Other(String),
}

impl From<io::Error> for RecvError {
    fn from(e: io::Error) -> Self {
        Self::Proto(e.into())
    }
}

#[derive(Debug, Default)]
struct Shared {
    stop: AtomicBool,
    connected: AtomicBool,
    /// Which of the primary addresses the next connection tries first.
    turn: AtomicUsize,
    replayed: AtomicU64,
    /// The primary's newer timeline and its history file, once received:
    /// the receiver has ended and the standby must switch (DESIGN r22).
    switch: Mutex<Option<(u32, String)>>,
    /// The current connection, to wake a blocked read at stop.
    stream: Mutex<Option<TcpStream>>,
    /// Wakes the retry pause at stop.
    pause: Mutex<()>,
    pause_cv: Condvar,
}

/// The running WAL receiver.
#[derive(Debug)]
pub struct WalReceiver {
    shared: Arc<Shared>,
    handle: Option<JoinHandle<()>>,
}

impl WalReceiver {
    /// Starts streaming into `wal`, which must end where the local WAL
    /// ends (as found by recovery). `replayed` is the initial replay
    /// position reported to the primary.
    pub fn start(wal: Arc<Wal>, cfg: ReceiverConfig, replayed: Lsn) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            replayed: AtomicU64::new(replayed.0),
            ..Shared::default()
        });
        let handle = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("walreceiver".into())
                .spawn(move || run(&wal, &cfg, &shared))?
        };
        Ok(Self {
            shared,
            handle: Some(handle),
        })
    }

    /// Records the replay position, sent with the next feedback.
    pub fn set_replayed(&self, lsn: Lsn) {
        self.shared.replayed.fetch_max(lsn.0, Ordering::SeqCst);
    }

    /// Whether the receiver is streaming from the primary now.
    pub fn connected(&self) -> bool {
        self.shared.connected.load(Ordering::SeqCst)
    }

    /// The primary's timeline and history file, when the primary has
    /// moved to a newer timeline that this standby can follow (DESIGN
    /// r22). The receiver has ended by then: the standby switches to that
    /// timeline and starts a new receiver.
    pub fn timeline_switch(&self) -> Option<(u32, String)> {
        self.shared.switch.lock().clone()
    }

    /// Disconnects and ends the receiver.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(s) = self.shared.stream.lock().as_ref() {
            let _ = s.shutdown(Shutdown::Both);
        }
        {
            let _g = self.shared.pause.lock();
            self.shared.pause_cv.notify_all();
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for WalReceiver {
    fn drop(&mut self) {
        self.halt();
    }
}

fn run(wal: &Wal, cfg: &ReceiverConfig, shared: &Shared) {
    let mut last_error = None;
    while !shared.stop.load(Ordering::SeqCst) {
        let r = stream(wal, cfg, shared);
        // The next attempt starts with the next address.
        shared.turn.fetch_add(1, Ordering::SeqCst);
        shared.connected.store(false, Ordering::SeqCst);
        *shared.stream.lock() = None;
        if shared.stop.load(Ordering::SeqCst) || shared.switch.lock().is_some() {
            return;
        }
        // Logged once per distinct failure, not on every retry.
        let msg = match r {
            Ok(()) => "the primary closed the connection".to_owned(),
            Err(e) => e.to_string(),
        };
        if last_error.as_ref() != Some(&msg) {
            log(
                "LOG",
                None,
                &format!("WAL receiver: {msg}; retrying every {:?}", cfg.retry),
            );
            last_error = Some(msg);
        }
        let mut g = shared.pause.lock();
        if !shared.stop.load(Ordering::SeqCst) {
            shared.pause_cv.wait_for(&mut g, cfg.retry);
        }
    }
}

/// Connects to one of the addresses of `cfg.primary` (separated by
/// commas), starting with the one `turn` points at; returns the
/// connection and its address. The caller moves `turn` on when the
/// connection turns out not to be a usable primary, so that a node that
/// accepts connections without being one (frozen, or of a past epoch)
/// does not hide the others.
pub(super) fn connect(
    cfg: &ReceiverConfig,
    turn: &AtomicUsize,
) -> Result<(TcpStream, String), RecvError> {
    let hosts: Vec<&str> = cfg
        .primary
        .split(',')
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .collect();
    let first = turn.load(Ordering::SeqCst);
    let mut last = None;
    for i in 0..hosts.len() {
        let at = (first + i) % hosts.len();
        // A name that does not resolve is tried again later like a node
        // that is down.
        let addrs = match hosts[at].to_socket_addrs() {
            Ok(a) => a,
            Err(e) => {
                last = Some(e);
                continue;
            }
        };
        for a in addrs {
            match TcpStream::connect_timeout(&a, CONNECT_TIMEOUT) {
                Ok(s) => {
                    turn.store(at, Ordering::SeqCst);
                    return Ok((s, hosts[at].to_owned()));
                }
                Err(e) => last = Some(e),
            }
        }
    }
    Err(match last {
        Some(e) => RecvError::Other(format!("could not connect to {}: {e}", cfg.primary)),
        None => RecvError::Other(format!("no address for {}", cfg.primary)),
    })
}

/// One connection: streams until it breaks.
fn stream(wal: &Wal, cfg: &ReceiverConfig, shared: &Shared) -> Result<(), RecvError> {
    let (mut s, _) = connect(cfg, &shared.turn)?;
    s.set_nodelay(true)?;
    *shared.stream.lock() = Some(s.try_clone()?);
    if shared.stop.load(Ordering::SeqCst) {
        return Ok(());
    }
    s.set_read_timeout((!cfg.timeout.is_zero()).then_some(cfg.timeout))?;
    auth::connect(&mut s, &cfg.secret)?;
    let timeline = wal.config().timeline;
    let start = wal.insert_lsn();
    write_msg(
        &mut s,
        &Msg::Start {
            timeline,
            lsn: start,
            name: cfg.name.clone(),
        },
    )?;
    let mut announced = false;
    loop {
        let m = read_msg(&mut s)?;
        match m {
            Msg::Wal { start, data } => {
                if !announced {
                    announced = true;
                    shared.connected.store(true, Ordering::SeqCst);
                    log(
                        "LOG",
                        None,
                        &format!(
                            "WAL receiver streaming from {} at {start} on timeline {timeline}",
                            cfg.primary
                        ),
                    );
                }
                wal.append_raw(start, &data)?;
                wal.flush_all();
            }
            Msg::Keepalive { .. } => {
                shared.connected.store(true, Ordering::SeqCst);
            }
            Msg::History {
                timeline: new,
                content,
            } => {
                if new <= timeline {
                    return Err(RecvError::Other(format!(
                        "the primary sent the history of timeline {new}, not newer than timeline {timeline}"
                    )));
                }
                log(
                    "LOG",
                    None,
                    &format!(
                        "the primary at {} is on timeline {new}; switching from timeline {timeline}",
                        cfg.primary
                    ),
                );
                *shared.switch.lock() = Some((new, content));
                return Ok(());
            }
            Msg::Error { message } => return Err(ProtoError::Remote(message).into()),
            other => return Err(ProtoError::Unexpected(other.tag_char()).into()),
        }
        write_msg(
            &mut s,
            &Msg::Feedback {
                flushed: wal.flushed_lsn(),
                replayed: Lsn(shared.replayed.load(Ordering::SeqCst)),
                // A standby serves no queries.
                xmin: Xid::INVALID,
            },
        )?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::replication::sender::{SenderConfig, WalSenders};
    use crate::storage::backend::{FenceToken, FixedFence, RelFileId};
    use crate::storage::mem::MemBackend;
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::log::FIRST_LSN;
    use crate::wal::{Engine, StartOptions, WalConfig, initdb};
    use std::time::Instant;

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const SEG: u64 = 64 * 1024;
    const SECRET: &[u8] = b"0123456789abcdef";

    fn wal_cfg() -> WalConfig {
        WalConfig {
            timeline: 1,
            segment_size: SEG,
        }
    }

    fn primary() -> Arc<Engine> {
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), wal_cfg()).unwrap();
        let e = Engine::start_with(
            mem,
            Arc::new(SingleModeFlush::new(FENCE)),
            wal_cfg(),
            64,
            StartOptions::default(),
        )
        .unwrap();
        e.create_relation(HEAP).unwrap();
        Arc::new(e)
    }

    fn insert(e: &Engine, n: i64) {
        let desc = TupleDesc::new(vec![DataType::Int8, DataType::Text]).unwrap();
        let heap = HeapFile::open(HEAP, e.pool().clone()).unwrap();
        for i in 0..n {
            let t = form_tuple(
                &desc,
                &[Value::Int8(i), Value::Text("r".repeat(300))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            heap.insert(&t).unwrap();
        }
        e.wal().flush_all();
    }

    fn senders(e: &Arc<Engine>, port: u16) -> WalSenders {
        WalSenders::start(
            e,
            SenderConfig {
                addrs: vec![format!("127.0.0.1:{port}").parse().unwrap()],
                secret: SECRET.to_vec(),
                max_senders: 2,
                allowed: Vec::new(),
                timeout: Duration::ZERO,
                keepalive: Duration::from_millis(100),
            },
        )
        .unwrap()
    }

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// A standby's empty log: the same first bytes as a new primary log.
    fn standby_wal() -> Arc<Wal> {
        let mem = Arc::new(MemBackend::default());
        Arc::new(Wal::create(mem, Arc::new(FixedFence(FENCE)), wal_cfg()).unwrap())
    }

    fn receiver(wal: &Arc<Wal>, port: u16, secret: &[u8]) -> WalReceiver {
        WalReceiver::start(
            wal.clone(),
            ReceiverConfig {
                primary: format!("127.0.0.1:{port}"),
                secret: secret.to_vec(),
                name: "s1".into(),
                retry: Duration::from_millis(50),
                timeout: Duration::from_secs(5),
            },
            FIRST_LSN,
        )
        .unwrap()
    }

    fn bytes(wal: &Wal, upto: Lsn) -> Vec<u8> {
        let mut v = Vec::new();
        let mut at = FIRST_LSN;
        while at < upto {
            let c = wal
                .read_flushed(at, (upto.0 - at.0) as usize)
                .unwrap()
                .unwrap();
            at = Lsn(at.0 + c.len() as u64);
            v.extend(c);
        }
        v
    }

    fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !f() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The standby's log becomes a byte copy of the primary's, also across
    /// primary restarts (the receiver reconnects and continues).
    #[test]
    fn copies_the_primary_log_and_reconnects() {
        let p = primary();
        insert(&p, 30);
        let port = free_port();
        let sw = standby_wal();
        // Started before the primary listens: it keeps retrying.
        let rx = receiver(&sw, port, SECRET);
        std::thread::sleep(Duration::from_millis(150));
        assert!(!rx.connected());

        let ws = senders(&p, port);
        let end = p.wal().flushed_lsn();
        wait_until("the first copy", || sw.flushed_lsn() == end);
        assert!(rx.connected());
        assert_eq!(bytes(&sw, end), bytes(p.wal(), end));

        // Replay progress reaches the primary with the feedback.
        rx.set_replayed(Lsn(end.0 - 8));
        wait_until("feedback", || {
            ws.status()
                .first()
                .is_some_and(|s| s.flushed == end && s.replayed == Lsn(end.0 - 8))
        });

        // The primary's senders go away and come back.
        ws.stop();
        wait_until("disconnect", || !rx.connected());
        insert(&p, 200);
        p.wal().switch_segment().unwrap();
        insert(&p, 10);
        let ws = senders(&p, port);
        let end = p.wal().flushed_lsn();
        wait_until("the second copy", || sw.flushed_lsn() == end);
        assert_eq!(bytes(&sw, end), bytes(p.wal(), end));
        rx.stop();
        wait_until("the sender to end", || ws.status().is_empty());
    }

    #[test]
    fn a_wrong_secret_never_streams() {
        let p = primary();
        insert(&p, 5);
        let port = free_port();
        let _ws = senders(&p, port);
        let sw = standby_wal();
        let rx = receiver(&sw, port, b"0123456789abcdeX");
        std::thread::sleep(Duration::from_millis(300));
        assert!(!rx.connected());
        assert_eq!(sw.flushed_lsn(), FIRST_LSN);
        rx.stop();
    }
}
