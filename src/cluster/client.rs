//! A node's connection to the witness (DESIGN r25): one request, one
//! answer, over a connection that is set up again after any failure.
//!
//! Each answer that carries a lease comes with the time the request was
//! sent, since the lease counts from there (see [`super::fence::Lease`]).

use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use thiserror::Error;

use crate::replication::auth;
use crate::replication::protocol::{Msg, ProtoError, read_msg, write_msg};
use crate::storage::page::Lsn;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("could not connect to the witness at {addr}: {reason}")]
    Connect { addr: String, reason: String },

    #[error("witness channel: {0}")]
    Proto(ProtoError),

    #[error("witness: {0}")]
    Witness(String),

    #[error("unexpected witness message '{0}'")]
    Unexpected(char),
}

impl From<ProtoError> for ClientError {
    fn from(e: ProtoError) -> Self {
        match e {
            // The accepting side's refusal (the wording of ProtoError
            // names the primary).
            ProtoError::Remote(m) => Self::Witness(m),
            e => Self::Proto(e),
        }
    }
}

impl From<std::io::Error> for ClientError {
    fn from(e: std::io::Error) -> Self {
        Self::Proto(e.into())
    }
}

/// The witness's answer to a writer's renewal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Renewal {
    /// The lease of `epoch` holds for `time` from `requested`.
    Granted {
        epoch: u64,
        requested: Instant,
        time: Duration,
    },
    /// Another node leads.
    NotLeader { epoch: u64, leader: String },
}

/// The witness's answer to a standby's heartbeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Heartbeat {
    /// Nothing to do; `leader` leads `epoch` (empty: nobody yet).
    Leader { epoch: u64, leader: String },
    /// Promote: this node leads `epoch`, with a lease for `time` from
    /// `requested`.
    Promote {
        epoch: u64,
        requested: Instant,
        time: Duration,
    },
}

/// A node's side of the witness channel.
#[derive(Debug)]
pub struct WitnessClient {
    addr: String,
    secret: Vec<u8>,
    timeout: Duration,
    stream: Option<TcpStream>,
}

impl WitnessClient {
    /// A client of the witness at `addr` (`host:port`). Connecting and
    /// each read or write give up after `timeout`; nothing is connected
    /// until the first request.
    pub fn new(addr: &str, secret: Vec<u8>, timeout: Duration) -> Self {
        Self {
            addr: addr.to_owned(),
            secret,
            timeout,
            stream: None,
        }
    }

    /// Changes how long connecting and each read or write may take. A
    /// node sets it below the lease time once it knows that: an answer
    /// that takes longer grants nothing.
    pub fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
        // The next request connects again, with the new timeout.
        self.stream = None;
    }

    fn connect(&self) -> Result<TcpStream, ClientError> {
        let failed = |reason: String| ClientError::Connect {
            addr: self.addr.clone(),
            reason,
        };
        let mut last = None;
        for a in self
            .addr
            .to_socket_addrs()
            .map_err(|e| failed(e.to_string()))?
        {
            match TcpStream::connect_timeout(&a, self.timeout) {
                Ok(mut s) => {
                    s.set_nodelay(true)?;
                    s.set_read_timeout(Some(self.timeout))?;
                    s.set_write_timeout(Some(self.timeout))?;
                    auth::connect(&mut s, &self.secret)?;
                    return Ok(s);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(failed(match last {
            Some(e) => e.to_string(),
            None => "no address".into(),
        }))
    }

    /// Sends `request` and returns when it was sent and the answer. Any
    /// failure drops the connection; the next request connects again.
    fn call(&mut self, request: &Msg) -> Result<(Instant, Msg), ClientError> {
        let mut stream = match self.stream.take() {
            Some(s) => s,
            None => self.connect()?,
        };
        let requested = Instant::now();
        write_msg(&mut stream, request)?;
        match read_msg(&mut stream)? {
            Msg::Error { message } => Err(ClientError::Witness(message)),
            answer => {
                self.stream = Some(stream);
                Ok((requested, answer))
            }
        }
    }

    /// Asks for the writer lease of `name` at `epoch` (0: this node has
    /// never led), reporting the standbys commits currently wait for.
    pub fn renew(
        &mut self,
        name: &str,
        epoch: u64,
        sync: &[String],
    ) -> Result<Renewal, ClientError> {
        let request = Msg::Renew {
            name: name.to_owned(),
            epoch,
            sync: sync.to_vec(),
        };
        match self.call(&request)? {
            (requested, Msg::Lease { epoch, time_ms }) => Ok(Renewal::Granted {
                epoch,
                requested,
                time: Duration::from_millis(time_ms),
            }),
            (_, Msg::Leader { epoch, leader }) => Ok(Renewal::NotLeader { epoch, leader }),
            (_, other) => {
                self.stream = None;
                Err(ClientError::Unexpected(other.tag_char()))
            }
        }
    }

    /// Gives the writer lease of `name` at `epoch` up at a clean
    /// shutdown: the WAL ends at `flushed`, and commits waited for the
    /// standbys `sync` at the end.
    pub fn resign(
        &mut self,
        name: &str,
        epoch: u64,
        sync: &[String],
        flushed: Lsn,
    ) -> Result<(), ClientError> {
        let request = Msg::Resign {
            name: name.to_owned(),
            epoch,
            sync: sync.to_vec(),
            flushed,
        };
        match self.call(&request)? {
            (_, Msg::Leader { .. }) => Ok(()),
            (_, other) => {
                self.stream = None;
                Err(ClientError::Unexpected(other.tag_char()))
            }
        }
    }

    /// A standby's heartbeat with its flushed WAL position.
    pub fn heartbeat(&mut self, name: &str, flushed: Lsn) -> Result<Heartbeat, ClientError> {
        self.beat(name, flushed, false)
    }

    /// The heartbeat of a reader on the writer's shared storage.
    pub fn reader_heartbeat(&mut self, name: &str) -> Result<Heartbeat, ClientError> {
        self.beat(name, Lsn::INVALID, true)
    }

    fn beat(&mut self, name: &str, flushed: Lsn, reader: bool) -> Result<Heartbeat, ClientError> {
        let request = Msg::Beat {
            name: name.to_owned(),
            flushed,
            reader,
        };
        match self.call(&request)? {
            (_, Msg::Leader { epoch, leader }) => Ok(Heartbeat::Leader { epoch, leader }),
            (requested, Msg::Promote { epoch, time_ms }) => Ok(Heartbeat::Promote {
                epoch,
                requested,
                time: Duration::from_millis(time_ms),
            }),
            (_, other) => {
                self.stream = None;
                Err(ClientError::Unexpected(other.tag_char()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::witness::{State, Witness, WitnessConfig};

    const SECRET: &[u8] = b"0123456789abcdef";

    fn config(lease_ms: u64, margin_ms: u64) -> WitnessConfig {
        WitnessConfig {
            listen_addresses: vec!["127.0.0.1".into()],
            port: 0,
            lease_time: Duration::from_millis(lease_ms),
            lease_margin: Duration::from_millis(margin_ms),
            ..WitnessConfig::default()
        }
    }

    fn client(w: &Witness) -> WitnessClient {
        WitnessClient::new(
            &w.local_addrs()[0].to_string(),
            SECRET.to_vec(),
            Duration::from_secs(5),
        )
    }

    #[test]
    fn lease_then_failover_over_tcp() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(300, 100), SECRET.to_vec()).unwrap();
        let mut a = client(&w);
        let mut b = client(&w);

        let before = Instant::now();
        let Renewal::Granted {
            epoch,
            requested,
            time,
        } = a.renew("a", 0, &["b".to_owned()]).unwrap()
        else {
            panic!("no lease");
        };
        assert_eq!((epoch, time), (1, Duration::from_millis(300)));
        assert!(requested >= before && requested <= Instant::now());
        assert_eq!(
            b.renew("b", 0, &[]).unwrap(),
            Renewal::NotLeader {
                epoch: 1,
                leader: "a".into()
            }
        );
        assert_eq!(
            b.heartbeat("b", Lsn(10)).unwrap(),
            Heartbeat::Leader {
                epoch: 1,
                leader: "a".into()
            }
        );

        // The leader stops renewing: after lease + margin the standby is
        // told to promote, and not before.
        let last = Instant::now();
        let promoted = loop {
            match b.heartbeat("b", Lsn(10)).unwrap() {
                Heartbeat::Leader { .. } => std::thread::sleep(Duration::from_millis(20)),
                Heartbeat::Promote { epoch, time, .. } => {
                    assert_eq!((epoch, time), (2, Duration::from_millis(300)));
                    break Instant::now();
                }
            }
            assert!(last.elapsed() < Duration::from_secs(20), "no promotion");
        };
        // `last` was taken after the grant, so the bound is exact.
        assert!(promoted.duration_since(requested) >= Duration::from_millis(400));
        assert_eq!(
            a.renew("a", 1, &[]).unwrap(),
            Renewal::NotLeader {
                epoch: 2,
                leader: "b".into()
            }
        );
        assert!(matches!(
            b.renew("b", 2, &[]).unwrap(),
            Renewal::Granted { epoch: 2, .. }
        ));
        assert_eq!(
            w.state(),
            State {
                epoch: 2,
                leader: "b".into()
            }
        );
    }

    #[test]
    fn a_closed_connection_drops_the_standby_from_the_candidates() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(200, 0), SECRET.to_vec()).unwrap();
        let mut a = client(&w);
        let sync = ["b".to_owned(), "c".to_owned()];
        a.renew("a", 0, &sync).unwrap();
        let mut b = client(&w);
        let mut c = client(&w);
        b.heartbeat("b", Lsn(10)).unwrap();
        c.heartbeat("c", Lsn(20)).unwrap();
        // c, the one ahead, goes away.
        drop(c);
        let start = Instant::now();
        loop {
            match b.heartbeat("b", Lsn(10)).unwrap() {
                Heartbeat::Promote { epoch, .. } => {
                    assert_eq!(epoch, 2);
                    break;
                }
                Heartbeat::Leader { .. } => std::thread::sleep(Duration::from_millis(20)),
            }
            assert!(start.elapsed() < Duration::from_secs(20), "no promotion");
        }
    }

    #[test]
    fn wrong_secret_and_errors_are_reported_and_the_client_reconnects() {
        let t = tempfile::tempdir().unwrap();
        let w = Witness::start(t.path(), &config(1000, 0), SECRET.to_vec()).unwrap();
        let addr = w.local_addrs()[0].to_string();

        let mut bad =
            WitnessClient::new(&addr, b"another secret!!".to_vec(), Duration::from_secs(5));
        assert!(matches!(
            bad.renew("a", 0, &[]),
            Err(ClientError::Witness(m)) if m == "authentication failed"
        ));

        let mut a = client(&w);
        // An invalid name is answered with an error, which closes the
        // connection; the next request works on a new one.
        assert!(matches!(
            a.renew("a b", 0, &[]),
            Err(ClientError::Witness(m)) if m.contains("invalid node name")
        ));
        assert!(matches!(
            a.renew("a", 0, &[]).unwrap(),
            Renewal::Granted { epoch: 1, .. }
        ));

        // The witness restarts on the same directory and port: the state
        // is kept and the client connects again.
        let port = w.local_addrs()[0].port();
        w.stop();
        assert!(a.renew("a", 1, &[]).is_err());
        let mut cfg = config(1000, 0);
        cfg.port = port;
        let w = Witness::start(t.path(), &cfg, SECRET.to_vec()).unwrap();
        assert_eq!(w.state().leader, "a");
        assert!(matches!(
            a.renew("a", 1, &[]).unwrap(),
            Renewal::Granted { epoch: 1, .. }
        ));

        // Nothing listens any more.
        w.stop();
        assert!(matches!(
            a.renew("a", 1, &[]),
            Err(ClientError::Proto(_) | ClientError::Connect { .. })
        ));
        assert!(matches!(
            a.renew("a", 1, &[]),
            Err(ClientError::Connect { .. })
        ));
    }

    #[test]
    fn a_short_secret_is_refused() {
        let t = tempfile::tempdir().unwrap();
        assert!(Witness::start(t.path(), &config(1000, 0), b"short".to_vec()).is_err());
    }
}
