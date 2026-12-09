//! The replication channel's wire format (DESIGN r19): frames of
//! `tag: u8, length: u32 (big endian), payload`, integers big endian.
//!
//! PostgreSQL streams WAL inside its client protocol (a `replication`
//! startup parameter, then CopyBoth); here the channel has its own port and
//! a small binary format, since its authentication (HMAC, r16) differs
//! from the client protocol's trust.

use std::io::{self, Read, Write};

use thiserror::Error;

use crate::storage::page::Lsn;
use crate::txn::Xid;

/// Protocol version sent in [`Msg::Hello`].
pub const VERSION: u32 = 1;
/// Largest accepted payload.
pub const MAX_PAYLOAD: usize = 2 << 20;
/// Largest WAL chunk a sender puts in one [`Msg::Wal`].
pub const MAX_WAL_CHUNK: usize = 1 << 20;
/// Length of nonces and MACs.
pub const NONCE_LEN: usize = 32;

#[derive(Debug, Error)]
pub enum ProtoError {
    #[error(transparent)]
    Io(#[from] io::Error),

    #[error("malformed replication message: {0}")]
    Malformed(&'static str),

    #[error("replication message of {0} bytes is too large")]
    TooLarge(usize),

    #[error("replication authentication failed: {0}")]
    AuthFailed(&'static str),

    #[error("unsupported replication protocol version {0}")]
    Version(u32),

    #[error("primary: {0}")]
    Remote(String),

    #[error("unexpected replication message '{0}'")]
    Unexpected(char),
}

pub type Result<T> = std::result::Result<T, ProtoError>;

/// One message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
    /// Primary → standby, first: version and the primary's challenge.
    Hello {
        version: u32,
        nonce: [u8; NONCE_LEN],
    },
    /// Standby → primary: its challenge and its answer to the primary's.
    Auth {
        nonce: [u8; NONCE_LEN],
        mac: [u8; NONCE_LEN],
    },
    /// Primary → standby: the primary's answer to the standby's challenge.
    AuthOk { mac: [u8; NONCE_LEN] },
    /// Standby → primary: stream from `lsn` on `timeline`.
    Start {
        timeline: u32,
        lsn: Lsn,
        name: String,
    },
    /// Reader → writer (shared storage, DESIGN: writer/reader
    /// coordination): the reader named `name` follows the writer's WAL
    /// in the shared storage on `timeline` and still reads records from
    /// `needed` on. No WAL is sent on this connection: the writer
    /// announces its flushed position with `Keepalive`, the reader
    /// answers with `Feedback` (`flushed`: the oldest position it still
    /// needs, `replayed`: how far it has taken the WAL in).
    Attach {
        timeline: u32,
        needed: Lsn,
        name: String,
    },
    /// Primary → standby, in answer to a start request on an ancestor of
    /// its timeline (DESIGN r22): the primary's timeline and its history
    /// file. The standby switches to that timeline and connects again.
    History { timeline: u32, content: String },
    /// Primary → standby: WAL bytes stored at `start`.
    Wal { start: Lsn, data: Vec<u8> },
    /// Primary → standby when idle: the primary's flushed position.
    /// `epoch` is the writer lease it runs under (0 without fencing): a
    /// reader on the shared storage does not follow a writer of an older
    /// epoch than the WAL already shows (step 22).
    Keepalive { flushed: Lsn, epoch: u64 },
    /// Standby → primary: how far the standby has flushed and replayed.
    /// From a reader, `xmin` is the oldest xid its snapshots may still
    /// see as running, which the writer's vacuum keeps for it
    /// (PostgreSQL's hot_standby_feedback); `Xid::INVALID` when it has
    /// none to report.
    Feedback {
        flushed: Lsn,
        replayed: Lsn,
        xmin: Xid,
    },
    /// Either side, then the connection closes.
    Error { message: String },

    // The witness channel (DESIGN r25): a node asks, the witness answers.
    /// Writer → witness: renew (or first ask for) the writer lease of
    /// `name` at `epoch`; `sync` names the standbys that commits wait
    /// for right now (DESIGN r24), the only ones an automatic failover
    /// may promote.
    Renew {
        name: String,
        epoch: u64,
        sync: Vec<String>,
    },
    /// Witness → writer: the lease of `epoch` holds for `time_ms` from
    /// when the request was sent.
    Lease { epoch: u64, time_ms: u64 },
    /// Witness → node: who leads at which epoch (an empty name: nobody
    /// yet). Refuses a renewal, and answers a standby's heartbeat.
    Leader { epoch: u64, leader: String },
    /// Standby or reader → witness: alive, with the WAL flushed up to
    /// `flushed`. A `reader` runs on the writer's shared storage, which
    /// has all of the writer's WAL whatever the reader has read of it
    /// (its `flushed` is not looked at).
    Beat {
        name: String,
        flushed: Lsn,
        reader: bool,
    },
    /// Witness → standby, in answer to a heartbeat: promote yourself;
    /// you lead `epoch` and hold its lease for `time_ms`.
    Promote { epoch: u64, time_ms: u64 },
    /// Writer → witness, at a clean shutdown: the lease of `epoch` is
    /// given up now. The WAL ends at `flushed`, and `sync` names the
    /// standbys commits waited for at the end. Answered with `Leader`.
    Resign {
        name: String,
        epoch: u64,
        sync: Vec<String>,
        flushed: Lsn,
    },
}

impl Msg {
    fn tag(&self) -> u8 {
        match self {
            Msg::Hello { .. } => b'H',
            Msg::Auth { .. } => b'A',
            Msg::AuthOk { .. } => b'O',
            Msg::Start { .. } => b'S',
            Msg::Attach { .. } => b'D',
            Msg::History { .. } => b'T',
            Msg::Wal { .. } => b'W',
            Msg::Keepalive { .. } => b'K',
            Msg::Feedback { .. } => b'F',
            Msg::Error { .. } => b'E',
            Msg::Renew { .. } => b'R',
            Msg::Lease { .. } => b'L',
            Msg::Leader { .. } => b'N',
            Msg::Beat { .. } => b'B',
            Msg::Promote { .. } => b'P',
            Msg::Resign { .. } => b'G',
        }
    }

    /// The message's tag as a character (for errors).
    pub fn tag_char(&self) -> char {
        char::from(self.tag())
    }

    fn payload(&self) -> Vec<u8> {
        let mut p = Vec::new();
        match self {
            Msg::Hello { version, nonce } => {
                p.extend_from_slice(&version.to_be_bytes());
                p.extend_from_slice(nonce);
            }
            Msg::Auth { nonce, mac } => {
                p.extend_from_slice(nonce);
                p.extend_from_slice(mac);
            }
            Msg::AuthOk { mac } => p.extend_from_slice(mac),
            Msg::Start {
                timeline,
                lsn,
                name,
            } => {
                p.extend_from_slice(&timeline.to_be_bytes());
                p.extend_from_slice(&lsn.0.to_be_bytes());
                p.extend_from_slice(name.as_bytes());
            }
            Msg::Attach {
                timeline,
                needed,
                name,
            } => {
                p.extend_from_slice(&timeline.to_be_bytes());
                p.extend_from_slice(&needed.0.to_be_bytes());
                p.extend_from_slice(name.as_bytes());
            }
            Msg::History { timeline, content } => {
                p.extend_from_slice(&timeline.to_be_bytes());
                p.extend_from_slice(content.as_bytes());
            }
            Msg::Wal { start, data } => {
                p.extend_from_slice(&start.0.to_be_bytes());
                p.extend_from_slice(data);
            }
            Msg::Keepalive { flushed, epoch } => {
                p.extend_from_slice(&flushed.0.to_be_bytes());
                p.extend_from_slice(&epoch.to_be_bytes());
            }
            Msg::Feedback {
                flushed,
                replayed,
                xmin,
            } => {
                p.extend_from_slice(&flushed.0.to_be_bytes());
                p.extend_from_slice(&replayed.0.to_be_bytes());
                p.extend_from_slice(&xmin.0.to_be_bytes());
            }
            Msg::Error { message } => p.extend_from_slice(message.as_bytes()),
            Msg::Renew { name, epoch, sync } => {
                p.extend_from_slice(&epoch.to_be_bytes());
                put_names(&mut p, name, sync);
            }
            Msg::Resign {
                name,
                epoch,
                sync,
                flushed,
            } => {
                p.extend_from_slice(&epoch.to_be_bytes());
                p.extend_from_slice(&flushed.0.to_be_bytes());
                put_names(&mut p, name, sync);
            }
            Msg::Lease { epoch, time_ms } | Msg::Promote { epoch, time_ms } => {
                p.extend_from_slice(&epoch.to_be_bytes());
                p.extend_from_slice(&time_ms.to_be_bytes());
            }
            Msg::Leader { epoch, leader } => {
                p.extend_from_slice(&epoch.to_be_bytes());
                p.extend_from_slice(leader.as_bytes());
            }
            Msg::Beat {
                name,
                flushed,
                reader,
            } => {
                p.extend_from_slice(&flushed.0.to_be_bytes());
                p.push(u8::from(*reader));
                p.extend_from_slice(name.as_bytes());
            }
        }
        p
    }

    fn decode(tag: u8, p: &[u8]) -> Result<Self> {
        let mut c = Cursor(p);
        let m = match tag {
            b'H' => Msg::Hello {
                version: c.u32()?,
                nonce: c.array()?,
            },
            b'A' => Msg::Auth {
                nonce: c.array()?,
                mac: c.array()?,
            },
            b'O' => Msg::AuthOk { mac: c.array()? },
            b'S' => Msg::Start {
                timeline: c.u32()?,
                lsn: Lsn(c.u64()?),
                name: c.rest_str()?,
            },
            b'D' => Msg::Attach {
                timeline: c.u32()?,
                needed: Lsn(c.u64()?),
                name: c.rest_str()?,
            },
            b'T' => Msg::History {
                timeline: c.u32()?,
                content: c.rest_str()?,
            },
            b'W' => Msg::Wal {
                start: Lsn(c.u64()?),
                data: c.rest().to_vec(),
            },
            b'K' => Msg::Keepalive {
                flushed: Lsn(c.u64()?),
                epoch: c.u64()?,
            },
            b'F' => Msg::Feedback {
                flushed: Lsn(c.u64()?),
                replayed: Lsn(c.u64()?),
                xmin: Xid(c.u64()?),
            },
            b'E' => Msg::Error {
                message: c.rest_str()?,
            },
            b'R' => {
                let epoch = c.u64()?;
                let (name, sync) = c.names()?;
                Msg::Renew { name, epoch, sync }
            }
            b'G' => {
                let epoch = c.u64()?;
                let flushed = Lsn(c.u64()?);
                let (name, sync) = c.names()?;
                Msg::Resign {
                    name,
                    epoch,
                    sync,
                    flushed,
                }
            }
            b'L' => Msg::Lease {
                epoch: c.u64()?,
                time_ms: c.u64()?,
            },
            b'N' => Msg::Leader {
                epoch: c.u64()?,
                leader: c.rest_str()?,
            },
            b'B' => Msg::Beat {
                flushed: Lsn(c.u64()?),
                reader: u8::from_be_bytes(c.array()?) != 0,
                name: c.rest_str()?,
            },
            b'P' => Msg::Promote {
                epoch: c.u64()?,
                time_ms: c.u64()?,
            },
            _ => return Err(ProtoError::Malformed("unknown tag")),
        };
        if !c.0.is_empty() {
            return Err(ProtoError::Malformed("trailing bytes"));
        }
        Ok(m)
    }
}

/// Appends a string with a 16-bit length (names; longer ones are cut at
/// a character boundary).
fn put_str(p: &mut Vec<u8>, s: &str) {
    let mut n = s.len().min(usize::from(u16::MAX));
    while !s.is_char_boundary(n) {
        n -= 1;
    }
    p.extend_from_slice(&(n as u16).to_be_bytes());
    p.extend_from_slice(&s.as_bytes()[..n]);
}

/// Appends a node's name and a list of names.
fn put_names(p: &mut Vec<u8>, name: &str, list: &[String]) {
    put_str(p, name);
    p.extend_from_slice(&(list.len().min(usize::from(u16::MAX)) as u16).to_be_bytes());
    for s in list.iter().take(usize::from(u16::MAX)) {
        put_str(p, s);
    }
}

struct Cursor<'a>(&'a [u8]);

impl Cursor<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        if self.0.len() < n {
            return Err(ProtoError::Malformed("short payload"));
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    /// A string written by [`put_str`].
    fn short_str(&mut self) -> Result<String> {
        let n = usize::from(self.u16()?);
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| ProtoError::Malformed("bad UTF-8"))
    }

    /// What [`put_names`] wrote.
    fn names(&mut self) -> Result<(String, Vec<String>)> {
        let name = self.short_str()?;
        let n = self.u16()?;
        let mut list = Vec::new();
        for _ in 0..n {
            list.push(self.short_str()?);
        }
        Ok((name, list))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn rest(&mut self) -> &[u8] {
        std::mem::take(&mut self.0)
    }

    fn rest_str(&mut self) -> Result<String> {
        String::from_utf8(self.rest().to_vec()).map_err(|_| ProtoError::Malformed("bad UTF-8"))
    }
}

/// Writes one message.
pub fn write_msg(w: &mut impl Write, m: &Msg) -> Result<()> {
    let p = m.payload();
    let mut frame = Vec::with_capacity(5 + p.len());
    frame.push(m.tag());
    frame.extend_from_slice(&(p.len() as u32).to_be_bytes());
    frame.extend_from_slice(&p);
    w.write_all(&frame)?;
    w.flush()?;
    Ok(())
}

/// Reads one message.
pub fn read_msg(r: &mut impl Read) -> Result<Msg> {
    let mut head = [0u8; 5];
    r.read_exact(&mut head)?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if len > MAX_PAYLOAD {
        return Err(ProtoError::TooLarge(len));
    }
    let mut p = vec![0u8; len];
    r.read_exact(&mut p)?;
    Msg::decode(head[0], &p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let msgs = [
            Msg::Hello {
                version: VERSION,
                nonce: [1; NONCE_LEN],
            },
            Msg::Auth {
                nonce: [2; NONCE_LEN],
                mac: [3; NONCE_LEN],
            },
            Msg::AuthOk {
                mac: [4; NONCE_LEN],
            },
            Msg::Start {
                timeline: 2,
                lsn: Lsn(0x1_0000_0020),
                name: "standby1".into(),
            },
            Msg::Attach {
                timeline: 2,
                needed: Lsn(0x2_0000_0040),
                name: "reader1".into(),
            },
            Msg::History {
                timeline: 3,
                content: "1\t0/18000\tpromoted\n".into(),
            },
            Msg::Wal {
                start: Lsn(99),
                data: vec![5; 1000],
            },
            Msg::Keepalive {
                flushed: Lsn(7),
                epoch: 3,
            },
            Msg::Feedback {
                flushed: Lsn(8),
                replayed: Lsn(6),
                xmin: Xid(41),
            },
            Msg::Error {
                message: "nope".into(),
            },
            Msg::Renew {
                name: "node1".into(),
                epoch: 3,
                sync: vec!["node2".into(), "".into(), "노드3".into()],
            },
            Msg::Renew {
                name: String::new(),
                epoch: 0,
                sync: Vec::new(),
            },
            Msg::Resign {
                name: "node1".into(),
                epoch: 3,
                sync: vec!["node2".into()],
                flushed: Lsn(0x1_0000_0028),
            },
            Msg::Lease {
                epoch: 3,
                time_ms: 10_000,
            },
            Msg::Leader {
                epoch: 4,
                leader: "node2".into(),
            },
            Msg::Leader {
                epoch: 0,
                leader: String::new(),
            },
            Msg::Beat {
                name: "node2".into(),
                flushed: Lsn(0x2_0000_0000),
                reader: false,
            },
            Msg::Beat {
                name: "reader1".into(),
                flushed: Lsn::INVALID,
                reader: true,
            },
            Msg::Promote {
                epoch: 4,
                time_ms: 10_000,
            },
        ];
        let mut buf = Vec::new();
        for m in &msgs {
            write_msg(&mut buf, m).unwrap();
        }
        let mut r = &buf[..];
        for m in &msgs {
            assert_eq!(&read_msg(&mut r).unwrap(), m);
        }
        assert!(matches!(read_msg(&mut r), Err(ProtoError::Io(_))));
    }

    #[test]
    fn bad_frames() {
        let frame = |tag: u8, p: &[u8]| {
            let mut f = vec![tag];
            f.extend_from_slice(&(p.len() as u32).to_be_bytes());
            f.extend_from_slice(p);
            f
        };
        for f in [
            frame(b'Z', &[]),
            frame(b'K', &[1, 2]),
            frame(b'K', &[0; 9]),
            frame(b'E', &[0xff]),
            // A renewal whose name runs past the payload, and one that
            // announces more standbys than it carries.
            frame(b'R', &[0, 0, 0, 0, 0, 0, 0, 1, 0, 9, b'a']),
            frame(
                b'R',
                &[0, 0, 0, 0, 0, 0, 0, 1, 0, 1, b'a', 0, 2, 0, 1, b'b'],
            ),
            frame(b'L', &[0; 15]),
        ] {
            assert!(
                matches!(read_msg(&mut &f[..]), Err(ProtoError::Malformed(_))),
                "{f:?}"
            );
        }
        let mut big = vec![b'W'];
        big.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(matches!(
            read_msg(&mut &big[..]),
            Err(ProtoError::TooLarge(_))
        ));
    }
}
