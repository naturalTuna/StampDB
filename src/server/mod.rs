//! The server (DESIGN r15): settings, the PostgreSQL protocol loop of one
//! connection, and the listener with its startup and shutdown.
//!
//! One OS thread per connection. The listener polls its sockets in
//! non-blocking mode so that it notices a shutdown request; connection
//! threads block in reads and are woken at shutdown by shutting down the
//! read side of their sockets.

pub mod access;
pub mod config;
pub mod conn;
pub mod log;

use std::collections::HashMap;
use std::io;
use std::net::{
    IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::sql::Database;
use access::Access;
use config::Config;
use log::log;

/// How often the listener checks for new connections and shutdown.
const POLL: Duration = Duration::from_millis(50);
/// How long shutdown waits for connections to end.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(5);

/// State shared by the listener and connection threads.
#[derive(Debug)]
pub struct Shared {
    pub cfg: Config,
    /// Who may connect and how they authenticate.
    pub access: Access,
    /// Per-process secret behind mock SCRAM exchanges (unknown users).
    pub mock_secret: [u8; 32],
    /// Connections past startup (counted against max_connections).
    pub active: AtomicUsize,
    pub shutting_down: AtomicBool,
    /// Every open connection's socket, to wake it at shutdown.
    conns: Mutex<HashMap<u64, TcpStream>>,
    next_id: AtomicU64,
}

/// A bound server.
pub struct Server {
    /// `None` on a standby: clients are refused (no hot standby).
    db: Option<Arc<Database>>,
    shared: Arc<Shared>,
    listeners: Vec<TcpListener>,
}

impl Server {
    /// Binds the sockets of `cfg.listen_addresses` (port 0: any port);
    /// clients are admitted by `access`.
    pub fn bind(db: Arc<Database>, cfg: Config, access: Access) -> io::Result<Self> {
        Self::bind_with(Some(db), cfg, access)
    }

    /// Binds the client port of a standby, which refuses every client
    /// after its startup packet (FATAL 57P03, like PostgreSQL with
    /// hot_standby = off).
    pub fn bind_standby(cfg: Config) -> io::Result<Self> {
        Self::bind_with(None, cfg, Access::fixed(Default::default()))
    }

    fn bind_with(db: Option<Arc<Database>>, cfg: Config, access: Access) -> io::Result<Self> {
        let mut listeners = Vec::new();
        for addr in listen_socket_addrs(&cfg)? {
            match TcpListener::bind(addr) {
                Ok(l) => {
                    l.set_nonblocking(true)?;
                    listeners.push(l);
                }
                // "localhost" may have no IPv6; other failures are fatal.
                Err(e) if addr.is_ipv6() && !listeners.is_empty() => {
                    log("LOG", None, &format!("could not listen on {addr}: {e}"));
                }
                Err(e) => {
                    return Err(io::Error::new(
                        e.kind(),
                        format!("could not bind {addr}: {e}"),
                    ));
                }
            }
        }
        if listeners.is_empty() {
            return Err(io::Error::other("no addresses to listen on"));
        }
        let external = listeners
            .iter()
            .filter_map(|l| l.local_addr().ok())
            .any(|a| !a.ip().is_loopback());
        if external && db.is_some() && !access.rules().admits_remote() {
            log(
                "WARNING",
                None,
                "listening on a non-loopback address, but no access rule admits remote clients",
            );
        }
        let mut mock_secret = [0u8; 32];
        crate::auth::random_bytes(&mut mock_secret)?;
        Ok(Self {
            db,
            shared: Arc::new(Shared {
                cfg,
                access,
                mock_secret,
                active: AtomicUsize::new(0),
                shutting_down: AtomicBool::new(false),
                conns: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
            }),
            listeners,
        })
    }

    /// The bound addresses.
    pub fn local_addrs(&self) -> Vec<SocketAddr> {
        self.listeners
            .iter()
            .filter_map(|l| l.local_addr().ok())
            .collect()
    }

    /// Accepts connections until `stop` is set, then stops every
    /// connection (FATAL 57P01) and waits for them up to a few seconds.
    pub fn run(&self, stop: &AtomicBool) -> io::Result<()> {
        for a in self.local_addrs() {
            log("LOG", None, &format!("listening on {a}"));
        }
        while !stop.load(Ordering::SeqCst) {
            let mut accepted = false;
            for l in &self.listeners {
                match l.accept() {
                    Ok((stream, peer)) => {
                        accepted = true;
                        if let Err(e) = self.spawn(stream, peer) {
                            log("LOG", None, &format!("could not start connection: {e}"));
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => log("LOG", None, &format!("accept failed: {e}")),
                }
            }
            if !accepted {
                std::thread::sleep(POLL);
            }
        }
        self.shutdown();
        Ok(())
    }

    fn spawn(&self, stream: TcpStream, peer: SocketAddr) -> io::Result<()> {
        stream.set_nonblocking(false)?;
        stream.set_nodelay(true)?;
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
        self.shared.conns.lock().insert(id, stream.try_clone()?);
        let (db, shared) = (self.db.clone(), self.shared.clone());
        let r = std::thread::Builder::new()
            .name(format!("conn-{id}"))
            .spawn(move || {
                conn::serve(db.as_ref(), &shared, stream, peer);
                shared.conns.lock().remove(&id);
            });
        if r.is_err() {
            self.shared.conns.lock().remove(&id);
        }
        r.map(|_| ())
    }

    fn shutdown(&self) {
        self.shared.shutting_down.store(true, Ordering::SeqCst);
        for s in self.shared.conns.lock().values() {
            // Wakes the connection's blocked read; it then says goodbye.
            let _ = s.shutdown(Shutdown::Read);
        }
        let deadline = Instant::now() + SHUTDOWN_WAIT;
        while !self.shared.conns.lock().is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let left = self.shared.conns.lock().len();
        if left > 0 {
            log(
                "LOG",
                None,
                &format!("{left} connections still running at shutdown"),
            );
        }
    }

    /// Connections past startup.
    pub fn active_connections(&self) -> usize {
        self.shared.active.load(Ordering::SeqCst)
    }
}

/// The socket addresses for listen_addresses (`localhost`: loopback,
/// `*`: all interfaces).
fn listen_socket_addrs(cfg: &Config) -> io::Result<Vec<SocketAddr>> {
    socket_addrs(cfg, cfg.port)
}

/// The socket addresses of listen_addresses on `port` (the client port or
/// the replication port).
pub fn socket_addrs(cfg: &Config, port: u16) -> io::Result<Vec<SocketAddr>> {
    resolve_addrs(&cfg.listen_addresses, port)
}

/// The socket addresses of `addresses` on `port` (`localhost`: loopback,
/// `*`: all interfaces).
pub fn resolve_addrs(addresses: &[String], port: u16) -> io::Result<Vec<SocketAddr>> {
    let mut out = Vec::new();
    for a in addresses {
        let ips: Vec<IpAddr> = match a.as_str() {
            "localhost" => vec![Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()],
            "*" => vec![Ipv4Addr::UNSPECIFIED.into(), Ipv6Addr::UNSPECIFIED.into()],
            host => match host.parse::<IpAddr>() {
                Ok(ip) => vec![ip],
                Err(_) => (host, port).to_socket_addrs()?.map(|s| s.ip()).collect(),
            },
        };
        for ip in ips {
            let sa = SocketAddr::new(ip, port);
            if !out.contains(&sa) {
                out.push(sa);
            }
        }
    }
    // With port 0 every socket would get its own port: keep one address
    // family's first socket only.
    if port == 0 {
        out.truncate(1);
    }
    Ok(out)
}
