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
    /// Primary → standby, in answer to a start request on an ancestor of
    /// its timeline (DESIGN r22): the primary's timeline and its history
    /// file. The standby switches to that timeline and connects again.
    History { timeline: u32, content: String },
    /// Primary → standby: WAL bytes stored at `start`.
    Wal { start: Lsn, data: Vec<u8> },
    /// Primary → standby when idle: the primary's flushed position.
    Keepalive { flushed: Lsn },
    /// Standby → primary: how far the standby has flushed and replayed.
    Feedback { flushed: Lsn, replayed: Lsn },
    /// Either side, then the connection closes.
    Error { message: String },
}

impl Msg {
    fn tag(&self) -> u8 {
        match self {
            Msg::Hello { .. } => b'H',
            Msg::Auth { .. } => b'A',
            Msg::AuthOk { .. } => b'O',
            Msg::Start { .. } => b'S',
            Msg::History { .. } => b'T',
            Msg::Wal { .. } => b'W',
            Msg::Keepalive { .. } => b'K',
            Msg::Feedback { .. } => b'F',
            Msg::Error { .. } => b'E',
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
            Msg::History { timeline, content } => {
                p.extend_from_slice(&timeline.to_be_bytes());
                p.extend_from_slice(content.as_bytes());
            }
            Msg::Wal { start, data } => {
                p.extend_from_slice(&start.0.to_be_bytes());
                p.extend_from_slice(data);
            }
            Msg::Keepalive { flushed } => p.extend_from_slice(&flushed.0.to_be_bytes()),
            Msg::Feedback { flushed, replayed } => {
                p.extend_from_slice(&flushed.0.to_be_bytes());
                p.extend_from_slice(&replayed.0.to_be_bytes());
            }
            Msg::Error { message } => p.extend_from_slice(message.as_bytes()),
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
            },
            b'F' => Msg::Feedback {
                flushed: Lsn(c.u64()?),
                replayed: Lsn(c.u64()?),
            },
            b'E' => Msg::Error {
                message: c.rest_str()?,
            },
            _ => return Err(ProtoError::Malformed("unknown tag")),
        };
        if !c.0.is_empty() {
            return Err(ProtoError::Malformed("trailing bytes"));
        }
        Ok(m)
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
            Msg::History {
                timeline: 3,
                content: "1\t0/18000\tpromoted\n".into(),
            },
            Msg::Wal {
                start: Lsn(99),
                data: vec![5; 1000],
            },
            Msg::Keepalive { flushed: Lsn(7) },
            Msg::Feedback {
                flushed: Lsn(8),
                replayed: Lsn(6),
            },
            Msg::Error {
                message: "nope".into(),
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
