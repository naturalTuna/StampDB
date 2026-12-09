//! The witness (DESIGN r25): the one process that says who the writer
//! is. It grants the writer lease, and when the leader's lease has run
//! out it tells a standby to take over.
//!
//! ```text
//! writer  → witness  Renew { name, epoch, sync standbys }
//! witness → writer   Lease { epoch, time }      granted
//!                    Leader { epoch, leader }   somebody else leads
//! standby → witness  Beat { name, flushed }
//! reader  → witness  Beat { name, reader }      on the writer's storage
//! witness → standby  Leader { epoch, leader }   nothing to do
//!                    Promote { epoch, time }    take over at this epoch
//! ```
//!
//! The channel uses the replication channel's frames and HMAC
//! authentication (r16); the witness is the accepting side. Every
//! exchange is a request by the node and one answer, so a decision is
//! always made while handling a message: the witness never has to reach
//! a node on its own.
//!
//! Time: a node counts its lease from when it sent the request, the
//! witness from when it handled it, and the witness adds lease_margin
//! before it lets another node lead. So the old leader's lease has run
//! out on its own clock before a standby is told to promote. Only
//! elapsed monotonic time is used.
//!
//! [`Core`] is the decision logic with the clock passed in; [`Witness`]
//! is the listener around it.
//!
//! Compared with others: PostgreSQL has no witness of its own (Patroni
//! keeps the leader key in etcd/Consul with a TTL, which is this lease);
//! Oracle Data Guard's fast-start failover observer plays this role and,
//! like here, fails over only to a synchronized standby unless told that
//! data loss is acceptable.

use std::collections::HashMap;
use std::io::{self, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use thiserror::Error;

use crate::replication::auth;
use crate::replication::protocol::{Msg, ProtoError, read_msg, write_msg};
use crate::server::config::{self, Cidr, ConfigError, canonical};
use crate::server::log::log;
use crate::server::resolve_addrs;
use crate::storage::page::Lsn;

/// The witness's settings file in its directory.
pub const CONFIG_FILE: &str = "witness.conf";
/// The witness's state file in its directory.
pub const STATE_FILE: &str = "witness.state";
/// Longest accepted node name, in bytes.
pub const MAX_NAME_LEN: usize = 63;

/// How often the listener checks for shutdown.
const POLL: Duration = Duration::from_millis(50);
/// Longest wait for a node's authentication.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
/// Most node connections at once.
const MAX_CONNECTIONS: usize = 64;

const STATE_HEADER: &str = "tidemark witness state 1";

#[derive(Debug, Error)]
pub enum WitnessError {
    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Config(#[from] ConfigError),

    #[error("{path}: malformed witness state: {why}")]
    BadState { path: String, why: &'static str },

    #[error("the witness secret must have at least {0} bytes")]
    ShortSecret(usize),
}

pub type Result<T> = std::result::Result<T, WitnessError>;

/// Whether `name` can name a node: not empty, at most [`MAX_NAME_LEN`]
/// bytes, no whitespace or control characters (it is stored as one word
/// in the state file).
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && !name.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Settings of `tidemark witness`.
#[derive(Debug, Clone)]
pub struct WitnessConfig {
    /// Host names or addresses to listen on ("localhost" for loopback).
    pub listen_addresses: Vec<String>,
    pub port: u16,
    /// File holding the shared secret (relative paths are under the
    /// witness directory).
    pub secret_file: Option<String>,
    /// Non-loopback node addresses that may connect.
    pub allowed_nodes: Vec<Cidr>,
    /// How long a granted lease holds on the node.
    pub lease_time: Duration,
    /// Extra time the witness waits past a lease before another node
    /// may lead (clock rate differences).
    pub lease_margin: Duration,
    /// Promote a standby even if the leader did not report it as
    /// synchronous (for async setups).
    pub failover_allow_data_loss: bool,
}

impl Default for WitnessConfig {
    fn default() -> Self {
        Self {
            listen_addresses: vec!["localhost".to_owned()],
            port: 5434,
            secret_file: None,
            allowed_nodes: Vec::new(),
            lease_time: Duration::from_secs(10),
            lease_margin: Duration::from_secs(2),
            failover_allow_data_loss: false,
        }
    }
}

/// The text of a default `witness.conf`.
pub const DEFAULT_FILE: &str = "\
# tidemark witness settings (name = value).
# Nodes on loopback addresses may always connect; others need an entry
# in allowed_nodes. The secret file must not be readable by group or
# others and holds the same secret as the nodes' replication_secret_file.

#listen_addresses = 'localhost'
#port = 5434
#secret_file = ''
#allowed_nodes = ''
#lease_time = 10s                     # how long a writer lease holds
#lease_margin = 2s                    # extra wait before another node may lead
#failover_allow_data_loss = off       # promote standbys that were not synchronous
";

impl WitnessConfig {
    /// Applies the settings of a `witness.conf` text.
    pub fn apply_file(&mut self, text: &str) -> std::result::Result<(), ConfigError> {
        for (n, line) in text.lines().enumerate() {
            if let Some((name, value)) =
                config::parse_line(line).map_err(|()| ConfigError::Syntax {
                    line: n + 1,
                    text: line.to_owned(),
                })?
            {
                self.set(&name, &value)?;
            }
        }
        Ok(())
    }

    /// Applies one `-c name=value` option.
    pub fn apply_option(&mut self, opt: &str) -> std::result::Result<(), ConfigError> {
        let Some((name, value)) = opt.split_once('=') else {
            return Err(ConfigError::Syntax {
                line: 0,
                text: opt.to_owned(),
            });
        };
        let value = value.trim();
        self.set(
            name.trim(),
            config::unquote(value).as_deref().unwrap_or(value),
        )
    }

    /// Sets parameter `name` (case-insensitive) from its text value.
    pub fn set(&mut self, name: &str, value: &str) -> std::result::Result<(), ConfigError> {
        let bad = || ConfigError::InvalidValue {
            name: name.to_owned(),
            value: value.to_owned(),
        };
        let v = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "listen_addresses" => self.listen_addresses = config::list(v),
            "port" => self.port = v.parse().map_err(|_| bad())?,
            "secret_file" => self.secret_file = (!v.is_empty()).then(|| v.to_owned()),
            "allowed_nodes" => {
                self.allowed_nodes = config::list(v)
                    .iter()
                    .map(|c| Cidr::parse(c).ok_or_else(bad))
                    .collect::<std::result::Result<_, _>>()?;
            }
            "lease_time" => {
                self.lease_time = config::time(v, Duration::from_millis(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "lease_margin" => {
                self.lease_margin = config::time(v, Duration::from_millis(1)).ok_or_else(bad)?;
            }
            "failover_allow_data_loss" => {
                self.failover_allow_data_loss = config::boolean(v).ok_or_else(bad)?;
            }
            _ => return Err(ConfigError::UnknownParameter(name.to_owned())),
        }
        Ok(())
    }
}

/// What the witness keeps across restarts: the current epoch and who
/// leads it (an empty name: a new cluster without a leader).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct State {
    pub epoch: u64,
    pub leader: String,
}

/// The state file: a few lines of text, replaced atomically.
#[derive(Debug)]
pub struct StateFile {
    dir: PathBuf,
}

impl StateFile {
    pub fn new(dir: &Path) -> Self {
        Self {
            dir: dir.to_owned(),
        }
    }

    fn path(&self) -> PathBuf {
        self.dir.join(STATE_FILE)
    }

    /// The stored state; a missing file is a new cluster.
    pub fn load(&self) -> Result<State> {
        let path = self.path();
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(State::default()),
            Err(e) => return Err(e.into()),
        };
        let bad = |why| WitnessError::BadState {
            path: path.display().to_string(),
            why,
        };
        let mut lines = text.lines();
        if lines.next() != Some(STATE_HEADER) {
            return Err(bad("unknown header"));
        }
        let epoch = lines
            .next()
            .and_then(|l| l.strip_prefix("epoch "))
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| bad("no epoch"))?;
        let leader = lines
            .next()
            .and_then(|l| l.strip_prefix("leader"))
            .map(str::trim)
            .ok_or_else(|| bad("no leader line"))?;
        if !leader.is_empty() && !valid_name(leader) {
            return Err(bad("invalid leader name"));
        }
        if leader.is_empty() != (epoch == 0) {
            return Err(bad("epoch and leader do not agree"));
        }
        Ok(State {
            epoch,
            leader: leader.to_owned(),
        })
    }

    /// Stores `state` durably: written to a temporary file, fsynced,
    /// renamed over the state file, and the directory fsynced. Returns
    /// only once a restarted witness would read `state`.
    pub fn save(&self, state: &State) -> io::Result<()> {
        let tmp = self.dir.join(format!("{STATE_FILE}.tmp"));
        let text = format!(
            "{STATE_HEADER}\nepoch {}\nleader {}\n",
            state.epoch, state.leader
        );
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, self.path())?;
        std::fs::File::open(&self.dir)?.sync_all()
    }
}

/// A standby as of its last heartbeat.
#[derive(Debug)]
struct Seen {
    name: String,
    flushed: Lsn,
    at: Instant,
    /// A reader on the writer's shared storage.
    reader: bool,
}

/// The witness's decisions. Every method takes the current time, and
/// returns the answer to send.
#[derive(Debug)]
pub struct Core {
    lease_time: Duration,
    lease_margin: Duration,
    allow_data_loss: bool,
    file: StateFile,
    state: State,
    /// When the leader's lease was last granted (`None`: no leader).
    granted: Option<Instant>,
    /// The standbys the leader named as synchronous in its last renewal.
    sync: Vec<String>,
    /// Heartbeating standbys by connection.
    standbys: HashMap<u64, Seen>,
    /// Whether "not promoting" was logged since the last grant.
    warned: bool,
    /// The leader gave its lease up at a clean shutdown, with its WAL
    /// ending here: only a standby that has all of it is promoted.
    resigned: Option<Lsn>,
}

impl Core {
    /// Reads the state in `dir`. A witness that starts with a leader on
    /// record does not know when that leader's lease was last renewed,
    /// so it counts it as granted at `now`: for lease_time + lease_margin
    /// only the leader's renewals are honored.
    pub fn open(dir: &Path, cfg: &WitnessConfig, now: Instant) -> Result<Self> {
        let file = StateFile::new(dir);
        let state = file.load()?;
        let granted = (!state.leader.is_empty()).then_some(now);
        Ok(Self {
            lease_time: cfg.lease_time,
            lease_margin: cfg.lease_margin,
            allow_data_loss: cfg.failover_allow_data_loss,
            file,
            state,
            granted,
            sync: Vec::new(),
            standbys: HashMap::new(),
            warned: false,
            resigned: None,
        })
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    fn time_ms(&self) -> u64 {
        u64::try_from(self.lease_time.as_millis()).unwrap_or(u64::MAX)
    }

    fn leader_msg(&self) -> Msg {
        Msg::Leader {
            epoch: self.state.epoch,
            leader: self.state.leader.clone(),
        }
    }

    /// Whether the leader's lease has run out here, margin included.
    fn leader_expired(&self, now: Instant) -> bool {
        self.resigned.is_some()
            || self.granted.is_some_and(|t| {
                now.saturating_duration_since(t) >= self.lease_time + self.lease_margin
            })
    }

    fn eligible(&self, name: &str) -> bool {
        self.allow_data_loss || self.sync.iter().any(|s| s == name)
    }

    /// A writer asks for its lease. Granted to the leader at the current
    /// epoch, and to the first node that asks in a cluster without a
    /// leader, which then leads the epoch after its own. Any other node
    /// is told who leads.
    pub fn renew(
        &mut self,
        name: &str,
        epoch: u64,
        sync: &[String],
        now: Instant,
    ) -> io::Result<Msg> {
        if !valid_name(name) {
            return Ok(Msg::Error {
                message: format!("invalid node name \"{name}\""),
            });
        }
        if self.state.leader.is_empty() {
            let next = State {
                epoch: self.state.epoch.max(epoch).saturating_add(1),
                leader: name.to_owned(),
            };
            // Durable before the lease goes out.
            self.file.save(&next)?;
            log(
                "LOG",
                None,
                &format!("{name} is the first leader, at epoch {}", next.epoch),
            );
            self.state = next;
        } else if self.state.leader != name {
            return Ok(self.leader_msg());
        } else if epoch != self.state.epoch {
            // The leader's name with another epoch: a second node under
            // that name, or a state file that does not belong to this
            // cluster. No lease either way.
            return Ok(Msg::Error {
                message: format!(
                    "{name} leads epoch {}, but asked for a lease of epoch {epoch}",
                    self.state.epoch
                ),
            });
        }
        self.granted = Some(now);
        self.sync = sync.to_vec();
        self.warned = false;
        self.resigned = None;
        Ok(Msg::Lease {
            epoch: self.state.epoch,
            time_ms: self.time_ms(),
        })
    }

    /// The leader gives its lease up at a clean shutdown: it writes
    /// nothing any more, so there is no lease time and margin to wait
    /// for. Its WAL ends at `flushed`, and `sync` are the standbys
    /// commits waited for at the end; the one of them that has flushed
    /// all of that WAL is promoted at its next heartbeat. Nothing is
    /// written to the state file: the leader stays the leader until
    /// then, and gets its lease back if it starts again first.
    pub fn resign(&mut self, name: &str, epoch: u64, sync: &[String], flushed: Lsn) -> Msg {
        if name == self.state.leader && epoch == self.state.epoch {
            self.sync = sync.to_vec();
            self.resigned = Some(flushed);
            self.warned = false;
            log(
                "LOG",
                None,
                &format!("leader {name} of epoch {epoch} shut down, its WAL ends at {flushed}"),
            );
        }
        self.leader_msg()
    }

    /// A standby's heartbeat on connection `conn`. Once the leader's
    /// lease has run out, the standby is told to promote if the leader
    /// last reported it as synchronous (or failover_allow_data_loss is
    /// on) and no other such standby that is still heartbeating has
    /// flushed more WAL; the new epoch and leader are durable before the
    /// answer goes out.
    pub fn beat(&mut self, conn: u64, name: &str, flushed: Lsn, now: Instant) -> io::Result<Msg> {
        self.candidate(conn, name, flushed, false, now)
    }

    /// The heartbeat of a reader on the writer's shared storage (step
    /// 22). Once the leader's lease has run out the first reader to ask
    /// is told to promote: the storage it takes over has every commit of
    /// the old leader, so neither the sync list nor a WAL position
    /// matters. A standby, whose own copy may lack the last commits and
    /// which would leave the shared storage and its readers behind, is
    /// promoted only when no reader has heartbeated within a lease time.
    pub fn reader_beat(&mut self, conn: u64, name: &str, now: Instant) -> io::Result<Msg> {
        self.candidate(conn, name, Lsn::INVALID, true, now)
    }

    fn candidate(
        &mut self,
        conn: u64,
        name: &str,
        flushed: Lsn,
        reader: bool,
        now: Instant,
    ) -> io::Result<Msg> {
        if !valid_name(name) {
            return Ok(Msg::Error {
                message: format!("invalid node name \"{name}\""),
            });
        }
        self.standbys.insert(
            conn,
            Seen {
                name: name.to_owned(),
                flushed,
                at: now,
                reader,
            },
        );
        if !self.leader_expired(now) {
            return Ok(self.leader_msg());
        }
        if name == self.state.leader {
            // Told to promote earlier (or it led before) and it is a
            // standby again without anyone having taken over: the epoch
            // is already its own.
            self.granted = Some(now);
            self.standbys.remove(&conn);
            log(
                "LOG",
                None,
                &format!("telling {name} again to lead epoch {}", self.state.epoch),
            );
            return Ok(Msg::Promote {
                epoch: self.state.epoch,
                time_ms: self.time_ms(),
            });
        }
        if !reader && !self.eligible(name) {
            if !self.warned {
                self.warned = true;
                log(
                    "WARNING",
                    None,
                    &format!(
                        "the lease of leader {} has expired, but standby {name} was not \
                         synchronous at the leader's last renewal: not promoting it \
                         (failover_allow_data_loss is off)",
                        self.state.leader
                    ),
                );
            }
            return Ok(self.leader_msg());
        }
        if let Some(end) = self.resigned.filter(|&end| !reader && flushed < end) {
            // Promoting it would lose the end of the old leader's WAL,
            // and the old leader could not follow it.
            if !self.warned {
                self.warned = true;
                log(
                    "WARNING",
                    None,
                    &format!(
                        "leader {} shut down with its WAL ending at {end}, but standby {name} \
                         has flushed only up to {flushed}: not promoting it",
                        self.state.leader
                    ),
                );
            }
            return Ok(self.leader_msg());
        }
        let ahead = !reader
            && self.standbys.iter().any(|(&c, s)| {
                c != conn
                    && s.name != name
                    && now.saturating_duration_since(s.at) <= self.lease_time
                    && (s.reader || (s.flushed > flushed && self.eligible(&s.name)))
            });
        if ahead {
            // That reader or standby is promoted at its next heartbeat.
            return Ok(self.leader_msg());
        }
        let next = State {
            epoch: self.state.epoch.saturating_add(1),
            leader: name.to_owned(),
        };
        self.file.save(&next)?;
        log(
            "LOG",
            None,
            &format!(
                "the lease of leader {} has expired: promoting {} to lead epoch {}",
                self.state.leader,
                if reader {
                    format!("reader {name}")
                } else {
                    format!("{name} (flushed {flushed})")
                },
                next.epoch
            ),
        );
        self.state = next;
        self.granted = Some(now);
        if !reader {
            self.sync.clear();
        }
        // After a reader's promotion the list stays until its first
        // renewal, which it sends before it writes anything: if the
        // reader fails before that (the shared storage is what broke),
        // the old leader's synchronous standby still has every commit.
        self.warned = false;
        self.resigned = None;
        self.standbys.remove(&conn);
        Ok(Msg::Promote {
            epoch: self.state.epoch,
            time_ms: self.time_ms(),
        })
    }

    /// Connection `conn` is gone: its standby no longer counts.
    pub fn disconnect(&mut self, conn: u64) {
        self.standbys.remove(&conn);
    }
}

#[derive(Debug)]
struct Shared {
    core: Mutex<Core>,
    secret: Vec<u8>,
    allowed: Vec<Cidr>,
    /// A node silent for this long is disconnected.
    idle: Duration,
    stop: AtomicBool,
    conns: Mutex<HashMap<u64, TcpStream>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    next_id: AtomicU64,
}

/// A running witness: the listener and one thread per node connection.
#[derive(Debug)]
pub struct Witness {
    shared: Arc<Shared>,
    addrs: Vec<SocketAddr>,
    listener: Option<JoinHandle<()>>,
}

impl Witness {
    /// Reads the state in `dir`, binds the listener and starts serving
    /// nodes that know `secret`.
    pub fn start(dir: &Path, cfg: &WitnessConfig, secret: Vec<u8>) -> Result<Self> {
        if secret.len() < auth::MIN_SECRET_LEN {
            return Err(WitnessError::ShortSecret(auth::MIN_SECRET_LEN));
        }
        let core = Core::open(dir, cfg, Instant::now())?;
        let mut listeners = Vec::new();
        for a in resolve_addrs(&cfg.listen_addresses, cfg.port)? {
            match TcpListener::bind(a) {
                Ok(l) => {
                    l.set_nonblocking(true)?;
                    listeners.push(l);
                }
                Err(e) if a.is_ipv6() && !listeners.is_empty() => {
                    log("LOG", None, &format!("could not listen on {a}: {e}"));
                }
                Err(e) => {
                    return Err(io::Error::new(e.kind(), format!("could not bind {a}: {e}")).into());
                }
            }
        }
        if listeners.is_empty() {
            return Err(io::Error::other("no witness addresses to listen on").into());
        }
        let addrs: Vec<SocketAddr> = listeners
            .iter()
            .filter_map(|l| l.local_addr().ok())
            .collect();
        match core.state() {
            State { leader, .. } if leader.is_empty() => {
                log("LOG", None, "witness state: no leader yet");
            }
            State { epoch, leader } => log(
                "LOG",
                None,
                &format!(
                    "witness state: {leader} leads epoch {epoch}; only its renewals count for \
                     the next {} ms",
                    (cfg.lease_time + cfg.lease_margin).as_millis()
                ),
            ),
        }
        let shared = Arc::new(Shared {
            core: Mutex::new(core),
            secret,
            allowed: cfg.allowed_nodes.clone(),
            idle: cfg.lease_time * 2 + cfg.lease_margin,
            stop: AtomicBool::new(false),
            conns: Mutex::new(HashMap::new()),
            threads: Mutex::new(Vec::new()),
            next_id: AtomicU64::new(1),
        });
        let listener = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("witness-listener".into())
                .spawn(move || listen(&shared, &listeners))?
        };
        for a in &addrs {
            log("LOG", None, &format!("witness listening on {a}"));
        }
        Ok(Self {
            shared,
            addrs,
            listener: Some(listener),
        })
    }

    /// The bound addresses.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }

    /// The current epoch and leader.
    pub fn state(&self) -> State {
        self.shared.core.lock().state().clone()
    }

    /// Stops accepting and closes the node connections.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.listener.take() {
            let _ = h.join();
        }
        for s in self.shared.conns.lock().values() {
            let _ = s.shutdown(Shutdown::Both);
        }
        let threads = std::mem::take(&mut *self.shared.threads.lock());
        for h in threads {
            let _ = h.join();
        }
    }
}

impl Drop for Witness {
    fn drop(&mut self) {
        self.halt();
    }
}

fn allowed(shared: &Shared, ip: IpAddr) -> bool {
    canonical(ip).is_loopback() || shared.allowed.iter().any(|c| c.contains(ip))
}

fn listen(shared: &Arc<Shared>, listeners: &[TcpListener]) {
    while !shared.stop.load(Ordering::SeqCst) {
        let mut accepted = false;
        for l in listeners {
            match l.accept() {
                Ok((stream, peer)) => {
                    accepted = true;
                    if let Err(e) = spawn(shared, stream, peer) {
                        log(
                            "LOG",
                            None,
                            &format!("could not serve witness connection from {peer}: {e}"),
                        );
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => log("LOG", None, &format!("witness accept failed: {e}")),
            }
        }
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
        &format!("witness connection from {peer} refused: {why}"),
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
    if !allowed(shared, peer.ip()) {
        refuse(
            stream,
            peer,
            &format!("address {} is not in allowed_nodes", peer.ip()),
        );
        return Ok(());
    }
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    {
        let mut conns = shared.conns.lock();
        if conns.len() >= MAX_CONNECTIONS {
            drop(conns);
            refuse(stream, peer, "too many witness connections");
            return Ok(());
        }
        conns.insert(id, stream.try_clone()?);
    }
    let s = shared.clone();
    let r = std::thread::Builder::new()
        .name(format!("witness-{id}"))
        .spawn(move || {
            match serve(&s, id, stream) {
                // The node closed the connection.
                Err(ProtoError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {}
                Err(e) if !s.stop.load(Ordering::SeqCst) => {
                    log(
                        "LOG",
                        None,
                        &format!("witness connection from {peer} ended: {e}"),
                    );
                }
                _ => {}
            }
            s.core.lock().disconnect(id);
            if let Some(c) = s.conns.lock().remove(&id) {
                let _ = c.shutdown(Shutdown::Both);
            }
        });
    match r {
        Ok(h) => {
            shared.threads.lock().push(h);
            Ok(())
        }
        Err(e) => {
            shared.conns.lock().remove(&id);
            Err(e)
        }
    }
}

fn serve(shared: &Shared, id: u64, mut stream: TcpStream) -> std::result::Result<(), ProtoError> {
    stream.set_read_timeout(Some(STARTUP_TIMEOUT))?;
    stream.set_write_timeout(Some(STARTUP_TIMEOUT))?;
    auth::accept(&mut stream, &shared.secret)?;
    stream.set_read_timeout(Some(shared.idle))?;
    loop {
        let request = read_msg(&mut stream)?;
        // The time is taken under the lock, so that grants and expiry
        // checks are ordered the way they are decided.
        let answer = {
            let mut core = shared.core.lock();
            let now = Instant::now();
            match &request {
                Msg::Renew { name, epoch, sync } => core.renew(name, *epoch, sync, now),
                Msg::Beat {
                    name,
                    flushed,
                    reader: false,
                } => core.beat(id, name, *flushed, now),
                Msg::Beat {
                    name, reader: true, ..
                } => core.reader_beat(id, name, now),
                Msg::Resign {
                    name,
                    epoch,
                    sync,
                    flushed,
                } => Ok(core.resign(name, *epoch, sync, *flushed)),
                other => return Err(ProtoError::Unexpected(other.tag_char())),
            }
        };
        match answer {
            Ok(m) => {
                write_msg(&mut stream, &m)?;
                if matches!(m, Msg::Error { .. }) {
                    return Ok(());
                }
            }
            Err(e) => {
                // Without a durable state there is nothing to grant.
                log(
                    "WARNING",
                    None,
                    &format!("could not write the witness state: {e}"),
                );
                let _ = write_msg(
                    &mut stream,
                    &Msg::Error {
                        message: format!("could not write the witness state: {e}"),
                    },
                );
                return Err(e.into());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_secs(10);
    const MARGIN: Duration = Duration::from_secs(2);

    fn cfg() -> WitnessConfig {
        WitnessConfig::default()
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn lease(epoch: u64) -> Msg {
        Msg::Lease {
            epoch,
            time_ms: 10_000,
        }
    }

    fn promote(epoch: u64) -> Msg {
        Msg::Promote {
            epoch,
            time_ms: 10_000,
        }
    }

    fn leader(epoch: u64, name: &str) -> Msg {
        Msg::Leader {
            epoch,
            leader: name.into(),
        }
    }

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn config_settings() {
        let mut c = cfg();
        assert_eq!(
            (c.port, c.lease_time, c.lease_margin),
            (5434, LEASE, MARGIN)
        );
        c.apply_file(
            "port = 7000\nlease_time = 3s  # short\nlease_margin = 500\n\
             failover_allow_data_loss = on\nallowed_nodes = '10.0.0.0/8, 192.168.1.7'\n\
             secret_file = 'secret'\nlisten_addresses = '*'\n",
        )
        .unwrap();
        assert_eq!(c.port, 7000);
        assert_eq!(c.lease_time, secs(3));
        assert_eq!(c.lease_margin, Duration::from_millis(500));
        assert!(c.failover_allow_data_loss);
        assert_eq!(c.allowed_nodes.len(), 2);
        assert_eq!(c.secret_file.as_deref(), Some("secret"));
        assert_eq!(c.listen_addresses, ["*"]);
        c.apply_option("lease_time='1s'").unwrap();
        assert_eq!(c.lease_time, secs(1));
        assert!(matches!(
            c.set("lease_time", "0"),
            Err(ConfigError::InvalidValue { .. })
        ));
        assert!(matches!(
            c.set("shared_buffers", "1MB"),
            Err(ConfigError::UnknownParameter(_))
        ));
        assert!(matches!(
            c.apply_file("port 1 2\n"),
            Err(ConfigError::Syntax { line: 1, .. })
        ));
        // The default file is all comments.
        let mut d = cfg();
        d.apply_file(DEFAULT_FILE).unwrap();
        assert_eq!(d.port, 5434);
    }

    #[test]
    fn names_are_one_word() {
        for ok in ["a", "node-1", "노드", &"x".repeat(63)] {
            assert!(valid_name(ok), "{ok}");
        }
        for bad in ["", "a b", "a\nb", "a\tb", &"x".repeat(64)] {
            assert!(!valid_name(bad), "{bad:?}");
        }
    }

    #[test]
    fn state_file_roundtrip_and_errors() {
        let t = tempfile::tempdir().unwrap();
        let f = StateFile::new(t.path());
        assert_eq!(f.load().unwrap(), State::default());
        let s = State {
            epoch: 7,
            leader: "node2".into(),
        };
        f.save(&s).unwrap();
        assert_eq!(f.load().unwrap(), s);
        assert!(!t.path().join(format!("{STATE_FILE}.tmp")).exists());
        f.save(&State::default()).unwrap();
        assert_eq!(f.load().unwrap(), State::default());

        for text in [
            "",
            "something else\n",
            "tidemark witness state 1\n",
            "tidemark witness state 1\nepoch x\nleader a\n",
            "tidemark witness state 1\nepoch 1\n",
            "tidemark witness state 1\nepoch 1\nleader a b\n",
            "tidemark witness state 1\nepoch 0\nleader a\n",
            "tidemark witness state 1\nepoch 3\nleader \n",
        ] {
            std::fs::write(t.path().join(STATE_FILE), text).unwrap();
            assert!(
                matches!(f.load(), Err(WitnessError::BadState { .. })),
                "{text:?}"
            );
        }
    }

    #[test]
    fn first_writer_leads_and_others_are_told() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        assert_eq!(w.beat(1, "b", Lsn(5), t0).unwrap(), leader(0, ""));
        assert_eq!(w.renew("a", 0, &[], t0).unwrap(), lease(1));
        // Durable before the answer.
        assert_eq!(
            StateFile::new(t.path()).load().unwrap(),
            State {
                epoch: 1,
                leader: "a".into()
            }
        );
        assert_eq!(w.renew("a", 1, &[], t0 + secs(3)).unwrap(), lease(1));
        // Another writer, even long after the lease ran out: only a
        // promotion changes the leader.
        assert_eq!(w.renew("b", 0, &[], t0 + secs(4)).unwrap(), leader(1, "a"));
        assert_eq!(
            w.renew("b", 1, &[], t0 + secs(400)).unwrap(),
            leader(1, "a")
        );
        // The leader's name with another epoch gets no lease.
        for e in [0, 2] {
            assert!(matches!(
                w.renew("a", e, &[], t0 + secs(5)).unwrap(),
                Msg::Error { .. }
            ));
        }
        assert!(matches!(
            w.renew("a b", 1, &[], t0).unwrap(),
            Msg::Error { .. }
        ));
    }

    #[test]
    fn a_new_cluster_starts_after_the_first_writers_epoch() {
        // The witness directory was lost: the epoch must not go back.
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        assert_eq!(w.renew("a", 6, &[], t0).unwrap(), lease(7));
    }

    #[test]
    fn promotes_a_sync_standby_only_after_lease_and_margin() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        let last = t0 + secs(3);
        assert_eq!(w.renew("a", 1, &names(&["b"]), last).unwrap(), lease(1));

        assert_eq!(
            w.beat(1, "b", Lsn(100), last + LEASE).unwrap(),
            leader(1, "a")
        );
        let just_before = last + LEASE + MARGIN - Duration::from_millis(1);
        assert_eq!(
            w.beat(1, "b", Lsn(100), just_before).unwrap(),
            leader(1, "a")
        );
        // A renewal in time keeps the leader.
        assert_eq!(
            w.renew("a", 1, &names(&["b"]), just_before).unwrap(),
            lease(1)
        );
        let expired = just_before + LEASE + MARGIN;
        assert_eq!(w.beat(1, "b", Lsn(100), expired).unwrap(), promote(2));
        assert_eq!(
            StateFile::new(t.path()).load().unwrap(),
            State {
                epoch: 2,
                leader: "b".into()
            }
        );
        // The old leader wakes up: no lease, and it learns who leads.
        assert_eq!(w.renew("a", 1, &[], expired).unwrap(), leader(2, "b"));
        // The new leader renews at its epoch.
        assert_eq!(w.renew("b", 2, &[], expired + secs(1)).unwrap(), lease(2));
    }

    #[test]
    fn a_standby_that_was_not_sync_is_not_promoted() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        // The leader degraded to async before it died.
        w.renew("a", 1, &[], t0 + secs(1)).unwrap();
        let late = t0 + secs(60);
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), leader(1, "a"));
        assert_eq!(
            w.beat(1, "b", Lsn(100), late + secs(60)).unwrap(),
            leader(1, "a")
        );
        assert_eq!(w.state().epoch, 1);

        // With failover_allow_data_loss it is.
        let t2 = tempfile::tempdir().unwrap();
        let mut c = cfg();
        c.failover_allow_data_loss = true;
        let mut w = Core::open(t2.path(), &c, t0).unwrap();
        w.renew("a", 0, &[], t0).unwrap();
        assert_eq!(
            w.beat(1, "b", Lsn(100), t0 + secs(11)).unwrap(),
            leader(1, "a")
        );
        assert_eq!(w.beat(1, "b", Lsn(100), t0 + secs(12)).unwrap(), promote(2));
    }

    #[test]
    fn the_standby_with_the_most_wal_is_promoted() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b", "c"]), t0).unwrap();
        let late = t0 + secs(12);
        w.beat(1, "b", Lsn(100), late - secs(2)).unwrap();
        w.beat(2, "c", Lsn(200), late - secs(1)).unwrap();
        // b is behind c: it waits for c's heartbeat.
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), leader(1, "a"));
        assert_eq!(
            w.beat(2, "c", Lsn(200), late + secs(1)).unwrap(),
            promote(2)
        );
        assert_eq!(
            w.beat(1, "b", Lsn(100), late + secs(2)).unwrap(),
            leader(2, "c")
        );
    }

    #[test]
    fn a_standby_that_is_gone_or_not_sync_does_not_hold_back_the_others() {
        let t0 = Instant::now();
        let late = t0 + secs(12);

        // Disconnected.
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b", "c"]), t0).unwrap();
        w.beat(2, "c", Lsn(200), t0 + secs(1)).unwrap();
        w.disconnect(2);
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), promote(2));

        // Silent for longer than a lease (frozen with its connection up).
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b", "c"]), t0).unwrap();
        w.beat(2, "c", Lsn(200), t0 + secs(1)).unwrap();
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), promote(2));

        // Ahead, but not synchronous.
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        w.beat(2, "c", Lsn(200), late - secs(1)).unwrap();
        assert_eq!(w.beat(2, "c", Lsn(200), late).unwrap(), leader(1, "a"));
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), promote(2));
    }

    #[test]
    fn a_reader_is_promoted_before_any_standby() {
        let t0 = Instant::now();
        let late = t0 + secs(12);
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        // The reader r is not in the sync list, and never is.
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        assert_eq!(w.reader_beat(3, "r", t0 + secs(1)).unwrap(), leader(1, "a"));
        // Not before the lease and its margin have run out.
        assert_eq!(
            w.reader_beat(3, "r", late - secs(1)).unwrap(),
            leader(1, "a")
        );
        // The synchronous standby asks first, but a reader is alive.
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), leader(1, "a"));
        assert_eq!(w.reader_beat(3, "r", late).unwrap(), promote(2));
        assert_eq!(
            *w.state(),
            State {
                epoch: 2,
                leader: "r".into()
            }
        );
        // The other candidates are told who leads; the new leader renews.
        assert_eq!(w.reader_beat(4, "q", late).unwrap(), leader(2, "r"));
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), leader(2, "r"));
        assert_eq!(w.renew("r", 2, &[], late).unwrap(), lease(2));
    }

    #[test]
    fn a_standby_is_promoted_once_the_readers_are_gone() {
        let t0 = Instant::now();
        let late = t0 + secs(12);

        // The reader's connection closed (it died with the storage).
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        w.reader_beat(3, "r", late - secs(1)).unwrap();
        w.disconnect(3);
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), promote(2));

        // The reader is silent for longer than a lease.
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        w.reader_beat(3, "r", t0 + secs(1)).unwrap();
        assert_eq!(w.beat(1, "b", Lsn(100), late).unwrap(), promote(2));

        // A promoted reader that fails before its first renewal (the
        // storage is what broke): once its own lease has run out, the
        // old leader's synchronous standby follows.
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        assert_eq!(w.reader_beat(3, "r", late).unwrap(), promote(2));
        w.disconnect(3);
        assert_eq!(
            w.beat(1, "b", Lsn(100), late + secs(11)).unwrap(),
            leader(2, "r")
        );
        assert_eq!(
            w.beat(1, "b", Lsn(100), late + secs(13)).unwrap(),
            promote(3)
        );

        // A promoted reader that renewed has written on its own: the
        // standby is not synchronous to it.
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        assert_eq!(w.reader_beat(3, "r", late).unwrap(), promote(2));
        assert_eq!(w.renew("r", 2, &[], late).unwrap(), lease(2));
        w.disconnect(3);
        assert_eq!(
            w.beat(1, "b", Lsn(100), late + secs(13)).unwrap(),
            leader(2, "r")
        );
    }

    #[test]
    fn a_reader_takes_over_from_a_leader_that_shut_down() {
        let t0 = Instant::now();
        let t = tempfile::tempdir().unwrap();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &[], t0).unwrap();
        assert_eq!(w.resign("a", 1, &[], Lsn(500)), leader(1, "a"));
        // At once, and whatever the reader has read of the WAL.
        assert_eq!(w.reader_beat(3, "r", t0 + secs(1)).unwrap(), promote(2));
    }

    #[test]
    fn a_restarted_witness_waits_a_full_lease_and_forgets_the_sync_set() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b"]), t0).unwrap();
        drop(w);

        // The leader's last renewal may have been right before the
        // restart: nobody is promoted for lease_time + lease_margin.
        let t1 = t0 + secs(100);
        let mut w = Core::open(t.path(), &cfg(), t1).unwrap();
        assert_eq!(w.state().leader, "a");
        assert_eq!(
            w.beat(1, "b", Lsn(1), t1 + secs(11)).unwrap(),
            leader(1, "a")
        );
        // And then b is not known to be synchronous.
        assert_eq!(
            w.beat(1, "b", Lsn(1), t1 + secs(12)).unwrap(),
            leader(1, "a")
        );
        // The leader comes back and says so.
        assert_eq!(
            w.renew("a", 1, &names(&["b"]), t1 + secs(13)).unwrap(),
            lease(1)
        );
        assert_eq!(w.beat(1, "b", Lsn(1), t1 + secs(25)).unwrap(), promote(2));
    }

    #[test]
    fn a_promoted_standby_that_comes_back_as_a_standby_is_told_again() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        w.renew("a", 0, &names(&["b", "c"]), t0).unwrap();
        assert_eq!(w.beat(1, "b", Lsn(9), t0 + secs(12)).unwrap(), promote(2));
        // b died before it finished; it restarts as a standby. Its lease
        // from the promotion must run out first.
        assert_eq!(
            w.beat(3, "b", Lsn(9), t0 + secs(20)).unwrap(),
            leader(2, "b")
        );
        // c was synchronous with a, not with b: it is not promoted.
        assert_eq!(
            w.beat(2, "c", Lsn(9), t0 + secs(30)).unwrap(),
            leader(2, "b")
        );
        assert_eq!(w.beat(3, "b", Lsn(9), t0 + secs(30)).unwrap(), promote(2));
        assert_eq!(w.state().epoch, 2);
    }

    #[test]
    fn a_resigned_leader_is_replaced_at_once_by_a_standby_with_all_its_wal() {
        let t = tempfile::tempdir().unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(t.path(), &cfg(), t0).unwrap();
        assert_eq!(w.renew("a", 0, &names(&["b", "c"]), t0).unwrap(), lease(1));
        // Not the leader, or not its epoch: nothing changes.
        assert_eq!(w.resign("b", 1, &[], Lsn(0)), leader(1, "a"));
        assert_eq!(w.resign("a", 2, &[], Lsn(0)), leader(1, "a"));
        assert_eq!(w.beat(1, "b", Lsn(90), t0).unwrap(), leader(1, "a"));

        // The leader shuts down with its WAL ending at 100, naming only
        // b: no waiting for the lease, but b is 10 bytes short and c is
        // not synchronous any more.
        assert_eq!(w.resign("a", 1, &names(&["b"]), Lsn(100)), leader(1, "a"));
        assert_eq!(w.beat(1, "b", Lsn(90), t0).unwrap(), leader(1, "a"));
        assert_eq!(w.beat(2, "c", Lsn(100), t0).unwrap(), leader(1, "a"));
        assert_eq!(w.beat(1, "b", Lsn(100), t0).unwrap(), promote(2));
        assert_eq!(w.renew("a", 1, &[], t0).unwrap(), leader(2, "b"));

        // A leader that starts again before anyone took over leads on.
        assert_eq!(w.renew("b", 2, &names(&["a"]), t0).unwrap(), lease(2));
        assert_eq!(w.resign("b", 2, &names(&["a"]), Lsn(200)), leader(2, "b"));
        assert_eq!(w.renew("b", 2, &names(&["a"]), t0).unwrap(), lease(2));
        assert_eq!(w.beat(3, "a", Lsn(200), t0).unwrap(), leader(2, "b"));
    }

    #[test]
    fn a_failed_state_write_grants_nothing() {
        let t = tempfile::tempdir().unwrap();
        let dir = t.path().join("w");
        std::fs::create_dir(&dir).unwrap();
        let t0 = Instant::now();
        let mut w = Core::open(&dir, &cfg(), t0).unwrap();
        std::fs::remove_dir(&dir).unwrap();
        assert!(w.renew("a", 0, &[], t0).is_err());
        assert_eq!(w.state(), &State::default());
        std::fs::create_dir(&dir).unwrap();
        assert_eq!(w.renew("b", 0, &[], t0).unwrap(), lease(1));
    }
}
