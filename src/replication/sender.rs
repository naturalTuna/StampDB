//! WAL senders (DESIGN r19): the primary's side of streaming replication.
//!
//! A listener thread accepts standby connections on the replication port.
//! Each connection gets a sender thread that checks the peer's address,
//! authenticates it (HMAC, r16), takes its start request, and then streams
//! the flushed WAL as stored, chunk by chunk, sending keepalives when idle.
//! A second thread per connection reads the standby's feedback.
//!
//! While a standby is connected, the WAL segments from its last reported
//! flush position on are kept (a per-sender hold). Nothing is kept for a
//! disconnected standby: like PostgreSQL without replication slots, a
//! standby that falls too far behind catches up from the archive or needs
//! a new base backup.
//!
//! At shutdown (after the shutdown checkpoint) each sender sends the rest
//! of the WAL and waits a few seconds for the standby to report it
//! flushed, as PostgreSQL's walsender does with the shutdown checkpoint.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use thiserror::Error;

use super::auth;
use super::protocol::{MAX_WAL_CHUNK, Msg, ProtoError, read_msg, write_msg};
use crate::server::config::{Cidr, canonical};
use crate::server::log::log;
use crate::storage::page::Lsn;
use crate::wal::{Engine, SyncRep, WalError};

/// What an excluded reader is told before it is disconnected (DESIGN:
/// reader lag limit). The reader must start over: pages newer than its
/// replay position may be on disk from now on.
pub const EXCLUDED: &str = "the reader is excluded: it fell too far behind the writer";
/// End of the error sent when the WAL asked for is gone. A reader that
/// gets it cannot catch up any more and has to start over.
pub const REMOVED: &str = "has already been removed";

/// How often idle threads check for shutdown and closed connections.
const POLL: Duration = Duration::from_millis(50);
/// Longest wait for the standby's authentication and start request.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a stopping sender waits for the standby to flush the rest.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(5);

/// Settings of the WAL senders.
#[derive(Debug, Clone)]
pub struct SenderConfig {
    /// Addresses of the replication listener.
    pub addrs: Vec<SocketAddr>,
    /// The shared secret (at least [`auth::MIN_SECRET_LEN`] bytes).
    pub secret: Vec<u8>,
    /// Most standbys connected at once (max_wal_senders).
    pub max_senders: usize,
    /// Non-loopback standby addresses that may connect.
    pub allowed: Vec<Cidr>,
    /// A standby silent for this long is disconnected (zero: never).
    pub timeout: Duration,
    /// Idle time after which a keepalive is sent.
    pub keepalive: Duration,
}

/// One connected standby, as seen by its sender.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SenderStatus {
    pub id: u64,
    /// The name the standby gave in its start request.
    pub name: String,
    pub peer: SocketAddr,
    /// Everything before this was sent.
    pub sent: Lsn,
    /// The standby's last reported flush and replay positions.
    pub flushed: Lsn,
    pub replayed: Lsn,
    /// Past authentication and the start request (pg_stat_replication
    /// state 'streaming'; before that 'startup').
    pub streaming: bool,
    /// Commits wait for this standby's flush (sync_state 'sync').
    pub sync: bool,
    /// A reader node on the shared storage, not a standby: it gets no
    /// WAL bytes and is never synchronous. Its `flushed` is its replay
    /// position (it stores no WAL of its own), `sent` what it was told.
    pub reader: bool,
}

#[derive(Debug, Error)]
enum SendError {
    #[error(transparent)]
    Proto(#[from] ProtoError),

    #[error(transparent)]
    Wal(#[from] WalError),

    #[error("{0}")]
    Refused(String),
}

impl From<io::Error> for SendError {
    fn from(e: io::Error) -> Self {
        Self::Proto(e.into())
    }
}

/// A connected standby's state, shared by its two threads and the status
/// list.
#[derive(Debug)]
struct Peer {
    peer: SocketAddr,
    stream: TcpStream,
    name: Mutex<String>,
    sent: AtomicU64,
    flushed: AtomicU64,
    replayed: AtomicU64,
    last_reply: Mutex<Instant>,
    /// Set when the connection broke or the standby said goodbye.
    closed: AtomicBool,
    /// Set once the start request was accepted.
    streaming: AtomicBool,
    /// A reader node: `flushed` is the oldest position it still needs.
    reader: AtomicBool,
    sync: Mutex<SyncState>,
}

/// Where a standby stands with synchronous replication (DESIGN r24).
#[derive(Debug, Default)]
struct SyncState {
    /// The end of the flushed WAL when the sender had sent all of it;
    /// the standby has caught up once it has flushed up to here.
    target: Option<Lsn>,
    /// Caught up: commits wait for this standby.
    joined: bool,
}

/// Feeds the standby's flush position to the commits waiting for it,
/// and lets them wait for it once it has caught up (PostgreSQL's
/// walsender going from catchup to streaming). `sent_all` is the end of
/// the flushed WAL when the sender has just sent all of it.
fn sync_progress(sync: &SyncRep, id: u64, peer: &Peer, sent_all: Option<Lsn>) {
    let mut s = peer.sync.lock();
    let flushed = Lsn(peer.flushed.load(Ordering::SeqCst));
    if s.joined {
        if sync.report(id, flushed) {
            return;
        }
        // Dropped after sync_timeout: catch up again.
        *s = SyncState::default();
    }
    if s.target.is_none() {
        s.target = sent_all;
    }
    if s.target.is_some_and(|t| flushed >= t) {
        sync.join(id, &peer.name.lock(), flushed);
        s.joined = true;
    }
}

#[derive(Debug)]
struct Shared {
    engine: Arc<Engine>,
    cfg: SenderConfig,
    stop: AtomicBool,
    peers: Mutex<HashMap<u64, Arc<Peer>>>,
    /// Sender thread handles, joined at stop.
    threads: Mutex<Vec<JoinHandle<()>>>,
    /// Hold ids; 0 is the base backup's ([`crate::wal::log::BACKUP_HOLD`]).
    next_id: AtomicU64,
}

/// The replication listener and its senders.
#[derive(Debug)]
pub struct WalSenders {
    shared: Arc<Shared>,
    addrs: Vec<SocketAddr>,
    listener: Option<JoinHandle<()>>,
}

impl WalSenders {
    /// Binds the replication listener and starts accepting standbys.
    pub fn start(engine: &Arc<Engine>, cfg: SenderConfig) -> io::Result<Self> {
        if cfg.secret.len() < auth::MIN_SECRET_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "the replication secret must have at least {} bytes",
                    auth::MIN_SECRET_LEN
                ),
            ));
        }
        let mut listeners = Vec::new();
        for a in &cfg.addrs {
            match TcpListener::bind(a) {
                Ok(l) => {
                    l.set_nonblocking(true)?;
                    listeners.push(l);
                }
                Err(e) if a.is_ipv6() && !listeners.is_empty() => {
                    log("LOG", None, &format!("could not listen on {a}: {e}"));
                }
                Err(e) => {
                    return Err(io::Error::new(e.kind(), format!("could not bind {a}: {e}")));
                }
            }
        }
        if listeners.is_empty() {
            return Err(io::Error::other("no replication addresses to listen on"));
        }
        let addrs: Vec<SocketAddr> = listeners
            .iter()
            .filter_map(|l| l.local_addr().ok())
            .collect();
        let shared = Arc::new(Shared {
            engine: engine.clone(),
            cfg,
            stop: AtomicBool::new(false),
            peers: Mutex::new(HashMap::new()),
            threads: Mutex::new(Vec::new()),
            next_id: AtomicU64::new(1),
        });
        let listener = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("walsender-listener".into())
                .spawn(move || listen(&shared, &listeners))?
        };
        for a in &addrs {
            log("LOG", None, &format!("replication listening on {a}"));
        }
        Ok(Self {
            shared,
            addrs,
            listener: Some(listener),
        })
    }

    /// The bound replication addresses.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }

    /// The connected standbys, by id.
    pub fn status(&self) -> Vec<SenderStatus> {
        self.status_source().status()
    }

    /// A handle that keeps reporting [`WalSenders::status`] (for
    /// pg_stat_replication).
    pub fn status_source(&self) -> SenderStatusSource {
        SenderStatusSource(self.shared.clone())
    }

    /// Stops accepting, lets each sender send the rest of the flushed WAL
    /// (waiting a few seconds for the standby's flush), and ends them.
    /// Call after the shutdown checkpoint so that it reaches the standbys.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.listener.take() {
            let _ = h.join();
        }
        let threads = std::mem::take(&mut *self.shared.threads.lock());
        for h in threads {
            let _ = h.join();
        }
    }
}

/// The connected standbys of a [`WalSenders`], readable while it runs and
/// empty once it has stopped.
#[derive(Debug, Clone)]
pub struct SenderStatusSource(Arc<Shared>);

impl SenderStatusSource {
    /// The connected standbys, by id.
    pub fn status(&self) -> Vec<SenderStatus> {
        let mut v: Vec<SenderStatus> = self
            .0
            .peers
            .lock()
            .iter()
            .map(|(&id, p)| {
                let reader = p.reader.load(Ordering::SeqCst);
                let replayed = Lsn(p.replayed.load(Ordering::SeqCst));
                SenderStatus {
                    id,
                    name: p.name.lock().clone(),
                    peer: p.peer,
                    sent: Lsn(p.sent.load(Ordering::SeqCst)),
                    flushed: if reader {
                        replayed
                    } else {
                        Lsn(p.flushed.load(Ordering::SeqCst))
                    },
                    replayed,
                    streaming: p.streaming.load(Ordering::SeqCst),
                    sync: self.0.engine.wal().sync_rep().is_sync(id),
                    reader,
                }
            })
            .collect();
        v.sort_by_key(|s| s.id);
        v
    }
}

impl Drop for WalSenders {
    fn drop(&mut self) {
        self.halt();
    }
}

/// Whether a standby at `ip` may connect: loopback always, others when
/// listed (like allowed_clients, DESIGN r15).
fn allowed(cfg: &SenderConfig, ip: IpAddr) -> bool {
    canonical(ip).is_loopback() || cfg.allowed.iter().any(|c| c.contains(ip))
}

fn listen(shared: &Arc<Shared>, listeners: &[TcpListener]) {
    while !shared.stop.load(Ordering::SeqCst) {
        let mut accepted = false;
        for l in listeners {
            match l.accept() {
                Ok((stream, peer)) => {
                    accepted = true;
                    if let Err(e) = spawn(shared, stream, peer) {
                        log("LOG", None, &format!("could not start WAL sender: {e}"));
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => log("LOG", None, &format!("replication accept failed: {e}")),
            }
        }
        // Finished senders' handles are dropped here, not at stop.
        shared.threads.lock().retain(|h| !h.is_finished());
        if !accepted {
            std::thread::sleep(POLL);
        }
    }
}

fn refuse(mut stream: TcpStream, peer: SocketAddr, why: &str) {
    log(
        "LOG",
        None,
        &format!("replication connection from {peer} refused: {why}"),
    );
    let _ = write_msg(
        &mut stream,
        &Msg::Error {
            message: why.to_owned(),
        },
    );
}

fn spawn(shared: &Arc<Shared>, stream: TcpStream, peer: SocketAddr) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_nodelay(true)?;
    if !allowed(&shared.cfg, peer.ip()) {
        refuse(
            stream,
            peer,
            &format!("address {} is not in allowed_standbys", peer.ip()),
        );
        return Ok(());
    }
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    {
        let mut peers = shared.peers.lock();
        if peers.len() >= shared.cfg.max_senders {
            drop(peers);
            refuse(
                stream,
                peer,
                "number of standby connections exceeds max_wal_senders",
            );
            return Ok(());
        }
        peers.insert(
            id,
            Arc::new(Peer {
                peer,
                stream: stream.try_clone()?,
                name: Mutex::new(String::new()),
                sent: AtomicU64::new(0),
                flushed: AtomicU64::new(0),
                replayed: AtomicU64::new(0),
                last_reply: Mutex::new(Instant::now()),
                closed: AtomicBool::new(false),
                streaming: AtomicBool::new(false),
                reader: AtomicBool::new(false),
                sync: Mutex::new(SyncState::default()),
            }),
        );
    }
    let s = shared.clone();
    let r = std::thread::Builder::new()
        .name(format!("walsender-{id}"))
        .spawn(move || {
            if let Err(e) = serve(&s, id, stream) {
                log("LOG", None, &format!("WAL sender for {peer} ended: {e}"));
            }
            s.engine.wal().hold(id, None);
            s.engine.wal().sync_rep().leave(id);
            s.engine.wal().readers().leave(id);
            if let Some(p) = s.peers.lock().remove(&id) {
                let _ = p.stream.shutdown(Shutdown::Both);
            }
        });
    match r {
        Ok(h) => {
            shared.threads.lock().push(h);
            Ok(())
        }
        Err(e) => {
            shared.peers.lock().remove(&id);
            Err(e)
        }
    }
}

fn serve(shared: &Arc<Shared>, id: u64, mut stream: TcpStream) -> Result<(), SendError> {
    let peer = shared
        .peers
        .lock()
        .get(&id)
        .cloned()
        .ok_or_else(|| SendError::Refused("sender vanished".into()))?;
    let wal = shared.engine.wal().clone();

    stream.set_read_timeout(Some(STARTUP_TIMEOUT))?;
    auth::accept(&mut stream, &shared.cfg.secret)?;
    let (timeline, start, name) = match read_msg(&mut stream)? {
        Msg::Attach {
            timeline,
            needed,
            name,
        } => {
            stream.set_read_timeout(None)?;
            return serve_reader(shared, id, &peer, stream, timeline, needed, name);
        }
        Msg::Start {
            timeline,
            lsn,
            name,
        } => (timeline, lsn, name),
        Msg::Error { message } => return Err(ProtoError::Remote(message).into()),
        other => return Err(ProtoError::Unexpected(other.tag_char()).into()),
    };
    stream.set_read_timeout(None)?;
    *peer.name.lock() = name.clone();

    let refuse = |stream: &mut TcpStream, msg: String| -> SendError {
        let _ = write_msg(
            stream,
            &Msg::Error {
                message: msg.clone(),
            },
        );
        SendError::Refused(msg)
    };
    let ours = wal.config().timeline;
    if timeline != ours {
        // A standby on an ancestor timeline that has not passed the point
        // where this server's history left it follows (DESIGN r22): it
        // gets the history, switches, and connects again on `ours`.
        let history = wal.history();
        if !history.contains(timeline) {
            return Err(refuse(
                &mut stream,
                format!("requested timeline {timeline} is not in this server's history"),
            ));
        }
        match history.switch_point(timeline) {
            Some(sp) if start <= sp => {}
            sp => {
                let forked = sp.map_or(String::new(), |sp| {
                    format!(" (this server's history forked from timeline {timeline} at {sp})")
                });
                return Err(refuse(
                    &mut stream,
                    format!(
                        "requested starting point {start} on timeline {timeline} is not in this server's history{forked}"
                    ),
                ));
            }
        }
        write_msg(
            &mut stream,
            &Msg::History {
                timeline: ours,
                content: history.to_text(),
            },
        )?;
        log(
            "LOG",
            None,
            &format!(
                "standby \"{name}\" at {} on timeline {timeline} was sent the history of timeline {ours}",
                peer.peer
            ),
        );
        return Ok(());
    }
    // Hold first, then check, so that a checkpoint cannot remove the
    // start segment in between.
    wal.hold(id, Some(wal.segno(start)));
    let flushed = wal.flushed_lsn();
    if start > flushed {
        return Err(refuse(
            &mut stream,
            format!(
                "requested starting point {start} is ahead of the WAL flush position {flushed}"
            ),
        ));
    }
    if wal.read_flushed(start, 0)?.is_none() {
        return Err(refuse(
            &mut stream,
            format!(
                "requested WAL segment {} has already been removed",
                wal.segno(start)
            ),
        ));
    }
    peer.sent.store(start.0, Ordering::SeqCst);
    peer.flushed.store(start.0, Ordering::SeqCst);
    peer.streaming.store(true, Ordering::SeqCst);
    log(
        "LOG",
        None,
        &format!(
            "standby \"{name}\" at {} streaming from {start} on timeline {ours}",
            peer.peer
        ),
    );

    let reader = {
        let (peer, engine, mut rs) = (peer.clone(), shared.engine.clone(), stream.try_clone()?);
        std::thread::Builder::new()
            .name(format!("walsender-{id}-feedback"))
            .spawn(move || read_feedback(&mut rs, &peer, &engine, id))?
    };
    let r = stream_wal(shared, id, &peer, &mut stream);
    peer.closed.store(true, Ordering::SeqCst);
    let _ = stream.shutdown(Shutdown::Both);
    let _ = reader.join();
    r
}

/// Serves a reader node of the shared storage (DESIGN: writer/reader
/// coordination): keeps the WAL segments from the oldest position the
/// reader needs, and tells it the flushed position as it advances. The
/// reader reads the WAL from the shared storage itself; it never counts
/// as a synchronous standby.
fn serve_reader(
    shared: &Arc<Shared>,
    id: u64,
    peer: &Arc<Peer>,
    mut stream: TcpStream,
    timeline: u32,
    needed: Lsn,
    name: String,
) -> Result<(), SendError> {
    let wal = shared.engine.wal().clone();
    *peer.name.lock() = name.clone();
    peer.reader.store(true, Ordering::SeqCst);
    let refuse = |stream: &mut TcpStream, msg: String| -> SendError {
        let _ = write_msg(
            stream,
            &Msg::Error {
                message: msg.clone(),
            },
        );
        SendError::Refused(msg)
    };
    let ours = wal.config().timeline;
    if timeline != ours {
        return Err(refuse(
            &mut stream,
            format!("reader is on timeline {timeline}, this server on timeline {ours}"),
        ));
    }
    // Hold first, then check, so that a checkpoint cannot remove the
    // segment in between.
    wal.hold(id, Some(wal.segno(needed)));
    if needed <= wal.flushed_lsn() && wal.read_flushed(needed, 0)?.is_none() {
        return Err(refuse(
            &mut stream,
            format!("requested WAL segment {} {REMOVED}", wal.segno(needed)),
        ));
    }
    peer.flushed.store(needed.0, Ordering::SeqCst);
    peer.streaming.store(true, Ordering::SeqCst);
    // From here on no page newer than the reader's replay position is
    // written (DESIGN: flush constraint). It has replayed at least up to
    // where its index starts.
    wal.readers().join(id, &name, needed);
    log(
        "LOG",
        None,
        &format!(
            "reader \"{name}\" at {} attached on timeline {ours}, needs the WAL from {needed}",
            peer.peer
        ),
    );

    let feedback = {
        let (peer, engine, mut rs) = (peer.clone(), shared.engine.clone(), stream.try_clone()?);
        std::thread::Builder::new()
            .name(format!("walsender-{id}-feedback"))
            .spawn(move || read_feedback(&mut rs, &peer, &engine, id))?
    };
    let r = notify_reader(shared, id, peer, &mut stream);
    peer.closed.store(true, Ordering::SeqCst);
    let _ = stream.shutdown(Shutdown::Both);
    let _ = feedback.join();
    // Nothing holds the horizon for a reader that is away (no slot).
    shared.engine.txn().set_remote_xmin(id, None);
    r
}

/// Tells a reader the flushed position when it advances, and when idle.
fn notify_reader(
    shared: &Shared,
    id: u64,
    peer: &Peer,
    s: &mut TcpStream,
) -> Result<(), SendError> {
    let wal = shared.engine.wal();
    let cfg = &shared.cfg;
    // The lease this writer started under; a reader checks it against
    // the epochs in the WAL.
    let epoch = shared.engine.control_data().epoch;
    let mut last_send: Option<Instant> = None;
    loop {
        if peer.closed.load(Ordering::SeqCst) {
            return Ok(());
        }
        if shared.stop.load(Ordering::SeqCst) {
            write_msg(
                s,
                &Msg::Keepalive {
                    flushed: wal.flushed_lsn(),
                    epoch,
                },
            )?;
            let _ = write_msg(
                s,
                &Msg::Error {
                    message: "the primary is shutting down".into(),
                },
            );
            return Ok(());
        }
        if !cfg.timeout.is_zero() && peer.last_reply.lock().elapsed() > cfg.timeout {
            let _ = write_msg(
                s,
                &Msg::Error {
                    message: "terminating WAL sender due to replication timeout".into(),
                },
            );
            return Err(SendError::Refused("reader timed out".into()));
        }
        if wal.readers().is_excluded(id) {
            let _ = write_msg(
                s,
                &Msg::Error {
                    message: EXCLUDED.into(),
                },
            );
            return Err(SendError::Refused("reader excluded".into()));
        }
        let told = Lsn(peer.sent.load(Ordering::SeqCst));
        let flushed = wal.wait_flushed(told, POLL);
        if flushed > told || last_send.is_none_or(|t| t.elapsed() >= cfg.keepalive) {
            // Published before the write, as in the standby loop.
            peer.sent.store(flushed.0, Ordering::SeqCst);
            write_msg(s, &Msg::Keepalive { flushed, epoch })?;
            last_send = Some(Instant::now());
        }
    }
}

/// Reads the standby's feedback until the connection closes.
fn read_feedback(s: &mut TcpStream, peer: &Peer, engine: &Engine, id: u64) {
    let wal = engine.wal();
    let mut announced = false;
    loop {
        match read_msg(s) {
            Ok(Msg::Feedback {
                flushed,
                replayed,
                xmin,
            }) => {
                *peer.last_reply.lock() = Instant::now();
                let prev = peer.flushed.fetch_max(flushed.0, Ordering::SeqCst);
                peer.replayed.fetch_max(replayed.0, Ordering::SeqCst);
                if flushed.0 > prev && wal.segno(flushed) > wal.segno(Lsn(prev)) {
                    wal.hold(id, Some(wal.segno(flushed)));
                }
                if peer.reader.load(Ordering::SeqCst) {
                    // The flush constraint follows the reader's replay.
                    wal.readers().report(id, replayed, wal.flushed_lsn());
                    engine
                        .txn()
                        .set_remote_xmin(id, xmin.is_valid().then_some(xmin));
                    if !announced {
                        announced = true;
                        announce_running(engine, peer);
                    }
                } else {
                    sync_progress(wal.sync_rep(), id, peer, None);
                }
            }
            Ok(Msg::Error { message }) => {
                log(
                    "LOG",
                    None,
                    &format!("standby at {} closed replication: {message}", peer.peer),
                );
                break;
            }
            Ok(other) => {
                log(
                    "LOG",
                    None,
                    &format!(
                        "unexpected replication message '{}' from {}",
                        other.tag_char(),
                        peer.peer
                    ),
                );
                break;
            }
            Err(_) => break,
        }
    }
    peer.closed.store(true, Ordering::SeqCst);
}

/// Logs the running transactions for a reader that has just attached, so
/// that it has snapshots without waiting for the periodic record. A
/// reader reports only after it was told the flushed position that is
/// its safe point, so this record lies behind that point: the reader
/// meets it once its pages are consistent, as it must to start from it.
fn announce_running(engine: &Engine, peer: &Peer) {
    match engine.log_running_xacts() {
        Ok(end) => engine.wal().flush_to(end),
        Err(e) => log(
            "WARNING",
            None,
            &format!(
                "logging the running transactions for the reader at {} failed: {e}",
                peer.peer
            ),
        ),
    }
}

/// Sends WAL as it is flushed, keepalives when idle; at stop, the rest.
fn stream_wal(shared: &Shared, id: u64, peer: &Peer, s: &mut TcpStream) -> Result<(), SendError> {
    let wal = shared.engine.wal();
    let cfg = &shared.cfg;
    let epoch = shared.engine.control_data().epoch;
    let mut last_send = Instant::now();
    loop {
        let stopping = shared.stop.load(Ordering::SeqCst);
        if peer.closed.load(Ordering::SeqCst) {
            return Ok(());
        }
        if !cfg.timeout.is_zero() && peer.last_reply.lock().elapsed() > cfg.timeout {
            let _ = write_msg(
                s,
                &Msg::Error {
                    message: "terminating WAL sender due to replication timeout".into(),
                },
            );
            return Err(SendError::Refused("standby timed out".into()));
        }
        let mut sent = Lsn(peer.sent.load(Ordering::SeqCst));
        let flushed = if stopping {
            wal.flushed_lsn()
        } else {
            wal.wait_flushed(sent, POLL)
        };
        while sent < flushed {
            let Some(chunk) = wal.read_flushed(sent, MAX_WAL_CHUNK)? else {
                let msg = format!(
                    "requested WAL segment {} has already been removed",
                    wal.segno(sent)
                );
                let _ = write_msg(
                    s,
                    &Msg::Error {
                        message: msg.clone(),
                    },
                );
                return Err(SendError::Refused(msg));
            };
            if chunk.is_empty() {
                break;
            }
            let len = chunk.len() as u64;
            let start = sent;
            sent = Lsn(sent.0 + len);
            // Published before the write: the standby may answer (and the
            // feedback thread record its flush) before write_msg returns,
            // and the status must never show flushed beyond sent. A failed
            // write ends the connection and removes the peer.
            peer.sent.store(sent.0, Ordering::SeqCst);
            write_msg(s, &Msg::Wal { start, data: chunk })?;
            last_send = Instant::now();
        }
        if stopping {
            return finish(peer, s, sent, epoch);
        }
        if sent >= flushed && !peer.sync.lock().joined {
            sync_progress(wal.sync_rep(), id, peer, Some(sent));
        }
        if last_send.elapsed() >= cfg.keepalive {
            write_msg(s, &Msg::Keepalive { flushed, epoch })?;
            last_send = Instant::now();
        }
    }
}

/// At stop: asks for feedback and waits a few seconds for the standby to
/// report everything flushed, then says goodbye.
fn finish(peer: &Peer, s: &mut TcpStream, sent: Lsn, epoch: u64) -> Result<(), SendError> {
    write_msg(
        s,
        &Msg::Keepalive {
            flushed: sent,
            epoch,
        },
    )?;
    let deadline = Instant::now() + SHUTDOWN_WAIT;
    while peer.flushed.load(Ordering::SeqCst) < sent.0
        && !peer.closed.load(Ordering::SeqCst)
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = write_msg(
        s,
        &Msg::Error {
            message: "the primary is shutting down".into(),
        },
    );
    if peer.flushed.load(Ordering::SeqCst) < sent.0 {
        log(
            "WARNING",
            None,
            &format!(
                "standby at {} had not flushed up to {sent} at shutdown",
                peer.peer
            ),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::heap::HeapFile;
    use crate::access::tuple::{TupleDesc, form_tuple};
    use crate::buffer::SingleModeFlush;
    use crate::storage::backend::{FenceToken, FixedFence, RelFileId};
    use crate::storage::mem::MemBackend;
    use crate::txn::{CommandId, Xid};
    use crate::types::{DataType, Value};
    use crate::wal::{StartOptions, SyncMode, SyncWait, WalConfig, initdb};

    const FENCE: FenceToken = FenceToken::new(1);
    const HEAP: RelFileId = RelFileId(100);
    const SEG: u64 = 64 * 1024;
    const SECRET: &[u8] = b"0123456789abcdef";

    fn engine() -> Arc<Engine> {
        let cfg = WalConfig {
            timeline: 1,
            segment_size: SEG,
        };
        let mem = Arc::new(MemBackend::default());
        initdb(mem.clone(), Arc::new(FixedFence(FENCE)), cfg).unwrap();
        let e = Engine::start_with(
            mem,
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg,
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
                &[Value::Int8(i), Value::Text("w".repeat(300))],
                Xid(7),
                CommandId(0),
            )
            .unwrap();
            heap.insert(&t).unwrap();
        }
        e.wal().flush_all();
    }

    fn senders(e: &Arc<Engine>, max: usize, timeout: Duration) -> WalSenders {
        WalSenders::start(
            e,
            SenderConfig {
                addrs: vec!["127.0.0.1:0".parse().unwrap()],
                secret: SECRET.to_vec(),
                max_senders: max,
                allowed: Vec::new(),
                timeout,
                keepalive: Duration::from_millis(100),
            },
        )
        .unwrap()
    }

    /// A minimal standby: authenticates and asks to stream from `lsn`.
    fn connect(ws: &WalSenders, secret: &[u8], timeline: u32, lsn: Lsn) -> TcpStream {
        let mut s = TcpStream::connect(ws.local_addrs()[0]).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        auth::connect(&mut s, secret).unwrap();
        write_msg(
            &mut s,
            &Msg::Start {
                timeline,
                lsn,
                name: "s1".into(),
            },
        )
        .unwrap();
        s
    }

    /// Receives until `upto` is covered; keepalives are answered with
    /// `ack` as the flushed position (`None`: the received end).
    fn receive(s: &mut TcpStream, from: Lsn, upto: Lsn, ack: Option<Lsn>) -> Vec<u8> {
        let mut got = Vec::new();
        let mut end = from;
        while end < upto {
            match read_msg(s).unwrap() {
                Msg::Wal { start, data } => {
                    assert_eq!(start, end, "contiguous");
                    end = Lsn(end.0 + data.len() as u64);
                    got.extend_from_slice(&data);
                }
                Msg::Keepalive { .. } => {}
                other => panic!("unexpected {other:?}"),
            }
            let f = ack.unwrap_or(end);
            write_msg(
                s,
                &Msg::Feedback {
                    flushed: f,
                    replayed: f,
                    xmin: Xid::INVALID,
                },
            )
            .unwrap();
        }
        got
    }

    fn stored(e: &Engine, from: Lsn, upto: Lsn) -> Vec<u8> {
        let mut v = Vec::new();
        let mut at = from;
        while at < upto {
            let c = e
                .wal()
                .read_flushed(at, (upto.0 - at.0) as usize)
                .unwrap()
                .unwrap();
            at = Lsn(at.0 + c.len() as u64);
            v.extend(c);
        }
        v
    }

    fn remote_error(s: &mut TcpStream) -> String {
        loop {
            match read_msg(s).unwrap() {
                Msg::Error { message } => return message,
                Msg::Keepalive { .. } => {}
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn streams_the_stored_wal_and_follows_it() {
        let e = engine();
        insert(&e, 50);
        let ws = senders(&e, 2, Duration::ZERO);
        let from = Lsn(32);
        let mut s = connect(&ws, SECRET, 1, from);
        let first = e.wal().flushed_lsn();
        let got = receive(&mut s, from, first, None);
        assert_eq!(got, stored(&e, from, first));

        // New WAL, across a segment switch, keeps coming.
        insert(&e, 20);
        e.wal().switch_segment().unwrap();
        insert(&e, 300);
        let second = e.wal().flushed_lsn();
        assert!(e.wal().segno(second) > e.wal().segno(first));
        let more = receive(&mut s, first, second, None);
        assert_eq!(more, stored(&e, first, second));

        // The feedback shows up in the status.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let st = ws.status();
            assert_eq!(st.len(), 1);
            if st[0].flushed == second {
                assert_eq!((st[0].name.as_str(), st[0].sent), ("s1", second));
                break;
            }
            assert!(Instant::now() < deadline, "{st:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(s);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ws.status().is_empty() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn refusals() {
        let e = engine();
        insert(&e, 10);
        let ws = senders(&e, 1, Duration::ZERO);

        // A wrong secret.
        let mut s = TcpStream::connect(ws.local_addrs()[0]).unwrap();
        assert!(matches!(
            auth::connect(&mut s, b"0123456789abcdeX"),
            Err(ProtoError::Remote(_))
        ));

        // A different timeline, a start past the flushed end.
        let mut s = connect(&ws, SECRET, 2, Lsn(32));
        assert!(remote_error(&mut s).contains("timeline 2"));
        let ahead = Lsn(e.wal().flushed_lsn().0 + 8);
        let mut s = connect(&ws, SECRET, 1, ahead);
        assert!(remote_error(&mut s).contains("ahead of the WAL flush position"));

        // One sender at most.
        let flushed = e.wal().flushed_lsn();
        let mut a = connect(&ws, SECRET, 1, Lsn(32));
        receive(&mut a, Lsn(32), flushed, None);
        let mut b = TcpStream::connect(ws.local_addrs()[0]).unwrap();
        b.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        assert!(
            matches!(read_msg(&mut b).unwrap(), Msg::Error { message } if message.contains("max_wal_senders"))
        );
        drop(a);

        // A removed segment.
        e.wal().switch_segment().unwrap();
        insert(&e, 1);
        // Once the first sender has ended and released its hold, the
        // checkpoint removes the start segment.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ws.status().is_empty() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        e.checkpoint().unwrap();
        let mut s = connect(&ws, SECRET, 1, Lsn(32));
        assert!(remote_error(&mut s).contains("already been removed"));
    }

    #[test]
    fn addresses() {
        let cfg = SenderConfig {
            addrs: Vec::new(),
            secret: Vec::new(),
            max_senders: 1,
            allowed: vec![Cidr::parse("10.1.0.0/16").unwrap()],
            timeout: Duration::ZERO,
            keepalive: Duration::from_secs(1),
        };
        for (ip, ok) in [
            ("127.0.0.1", true),
            ("::1", true),
            ("10.1.2.3", true),
            ("::ffff:10.1.2.3", true),
            ("10.2.0.1", false),
        ] {
            assert_eq!(allowed(&cfg, ip.parse().unwrap()), ok, "{ip}");
        }
        // A short secret is refused at start.
        let e = engine();
        assert!(WalSenders::start(&e, cfg).is_err());
    }

    /// Segments the standby has not flushed stay while it is connected
    /// and go once it disconnects.
    #[test]
    fn a_connected_standby_holds_segments() {
        let e = engine();
        insert(&e, 10);
        let ws = senders(&e, 1, Duration::ZERO);
        let from = Lsn(32);
        let mut s = connect(&ws, SECRET, 1, from);
        for _ in 0..3 {
            insert(&e, 10);
            e.wal().switch_segment().unwrap();
        }
        let flushed = e.wal().flushed_lsn();
        // Everything received, but only the start reported as flushed.
        receive(&mut s, from, flushed, Some(from));
        e.checkpoint().unwrap();
        assert!(e.wal().read_flushed(from, 1).unwrap().is_some(), "kept");
        drop(s);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ws.status().is_empty() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        e.checkpoint().unwrap();
        assert!(e.wal().read_flushed(from, 1).unwrap().is_none(), "removed");
    }

    #[test]
    fn a_silent_standby_times_out() {
        let e = engine();
        let ws = senders(&e, 1, Duration::from_millis(300));
        let mut s = connect(&ws, SECRET, 1, e.wal().flushed_lsn());
        // No feedback at all.
        assert!(remote_error(&mut s).contains("replication timeout"));
    }

    /// Stop sends the rest and waits for the standby's flush.
    #[test]
    fn stop_sends_the_rest() {
        let e = engine();
        let ws = senders(&e, 1, Duration::ZERO);
        let from = e.wal().flushed_lsn();
        let mut s = connect(&ws, SECRET, 1, from);
        // Wait until the sender is streaming.
        let deadline = Instant::now() + Duration::from_secs(5);
        while ws.status().first().map(|st| st.sent) != Some(from) {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        insert(&e, 40);
        let end = e.wal().flushed_lsn();
        let t = std::thread::spawn(move || {
            let got = receive(&mut s, from, end, None);
            (got, remote_error(&mut s))
        });
        ws.stop();
        let (got, bye) = t.join().unwrap();
        assert_eq!(got, stored(&e, from, end));
        assert!(bye.contains("shutting down"));
    }

    fn wait_sync(ws: &WalSenders, want: bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let st = ws.status();
            if st.len() == 1 && st[0].sync == want {
                return;
            }
            assert!(Instant::now() < deadline, "{st:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn commits_wait_for_a_caught_up_standby() {
        let e = engine();
        insert(&e, 50);
        let sync = e.wal().sync_rep();
        sync.configure(SyncMode::Sync, Duration::from_secs(60));
        let ws = senders(&e, 2, Duration::ZERO);
        let first = e.wal().flushed_lsn();
        assert_eq!(sync.wait(first), SyncWait::Degraded, "no standby");

        // A standby that is behind does not hold commits up.
        let from = Lsn(32);
        let mut s = connect(&ws, SECRET, 1, from);
        wait_sync(&ws, false);
        assert_eq!(sync.wait(first), SyncWait::Degraded, "catching up");
        receive(&mut s, from, first, None);
        wait_sync(&ws, true);

        // Caught up: a commit waits for its flush.
        insert(&e, 20);
        let second = e.wal().flushed_lsn();
        let w = {
            let e = e.clone();
            std::thread::spawn(move || e.wal().sync_rep().wait(second))
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(!w.is_finished());
        receive(&mut s, first, second, None);
        assert_eq!(w.join().unwrap(), SyncWait::Confirmed);

        // Gone: degraded again.
        drop(s);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ws.status().is_empty() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        insert(&e, 1);
        assert_eq!(sync.wait(e.wal().flushed_lsn()), SyncWait::Degraded);
    }

    #[test]
    fn a_standby_dropped_after_sync_timeout_catches_up_again() {
        let e = engine();
        insert(&e, 10);
        let sync = e.wal().sync_rep();
        sync.configure(SyncMode::Sync, Duration::from_millis(200));
        let ws = senders(&e, 1, Duration::ZERO);
        let first = e.wal().flushed_lsn();
        let mut s = connect(&ws, SECRET, 1, first);
        wait_sync(&ws, true);

        // Connected, but it does not answer.
        insert(&e, 20);
        let second = e.wal().flushed_lsn();
        let t = Instant::now();
        assert_eq!(sync.wait(second), SyncWait::Degraded);
        assert!(t.elapsed() >= Duration::from_millis(200));
        wait_sync(&ws, false);

        // It answers again and has everything: commits wait for it.
        receive(&mut s, first, second, None);
        wait_sync(&ws, true);
        assert_eq!(sync.wait(second), SyncWait::Confirmed);
    }
}
