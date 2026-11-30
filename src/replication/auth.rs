//! Mutual authentication of the replication channel (DESIGN r16):
//! HMAC-SHA256 challenge-response with a shared secret, right after the
//! connection is set up (so TLS can be put under it later).
//!
//! ```text
//! primary → standby  Hello  { version, Np }
//! standby → primary  Auth   { Ns, HMAC(secret, "tidemark standby" | Np | Ns) }
//! primary → standby  AuthOk { HMAC(secret, "tidemark primary" | Ns | Np) }
//! ```
//!
//! Each side proves it knows the secret for a challenge the other side
//! chose, so neither a fake standby nor a fake primary gets through, and
//! a recorded exchange cannot be replayed. The traffic is not encrypted.

use std::io::{Read, Write};

use hmac::{Hmac, Mac};
use sha2::Sha256;

use super::protocol::{Msg, NONCE_LEN, ProtoError, Result, VERSION, read_msg, write_msg};

type HmacSha256 = Hmac<Sha256>;

/// Shortest accepted shared secret, in bytes.
pub const MIN_SECRET_LEN: usize = 16;

fn mac(secret: &[u8], label: &[u8], a: &[u8], b: &[u8]) -> Result<HmacSha256> {
    // HMAC accepts keys of any length; the error cannot happen.
    let mut m = <HmacSha256 as Mac>::new_from_slice(secret)
        .map_err(|_| ProtoError::AuthFailed("invalid key"))?;
    m.update(label);
    m.update(a);
    m.update(b);
    Ok(m)
}

fn tag(secret: &[u8], label: &[u8], a: &[u8], b: &[u8]) -> Result<[u8; NONCE_LEN]> {
    Ok(mac(secret, label, a, b)?.finalize().into_bytes().into())
}

fn verify(secret: &[u8], label: &[u8], a: &[u8], b: &[u8], got: &[u8]) -> Result<bool> {
    // Constant-time comparison.
    Ok(mac(secret, label, a, b)?.verify_slice(got).is_ok())
}

/// A random challenge from the kernel.
pub fn nonce() -> Result<[u8; NONCE_LEN]> {
    let mut n = [0u8; NONCE_LEN];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut n)?;
    Ok(n)
}

const STANDBY: &[u8] = b"tidemark standby";
const PRIMARY: &[u8] = b"tidemark primary";

/// The primary's side: challenges the standby, checks its answer, and
/// answers the standby's challenge. On failure the standby is told so.
pub fn accept<S: Read + Write>(s: &mut S, secret: &[u8]) -> Result<()> {
    let np = nonce()?;
    write_msg(
        s,
        &Msg::Hello {
            version: VERSION,
            nonce: np,
        },
    )?;
    let (ns, got) = match read_msg(s)? {
        Msg::Auth { nonce, mac } => (nonce, mac),
        other => return Err(ProtoError::Unexpected(other.tag_char())),
    };
    if !verify(secret, STANDBY, &np, &ns, &got)? {
        let _ = write_msg(
            s,
            &Msg::Error {
                message: "authentication failed".into(),
            },
        );
        return Err(ProtoError::AuthFailed("the standby's answer is wrong"));
    }
    write_msg(
        s,
        &Msg::AuthOk {
            mac: tag(secret, PRIMARY, &ns, &np)?,
        },
    )
}

/// The standby's side: answers the primary's challenge and checks the
/// primary's answer to its own.
pub fn connect<S: Read + Write>(s: &mut S, secret: &[u8]) -> Result<()> {
    let np = match read_msg(s)? {
        Msg::Hello { version, nonce } if version == VERSION => nonce,
        Msg::Hello { version, .. } => return Err(ProtoError::Version(version)),
        Msg::Error { message } => return Err(ProtoError::Remote(message)),
        other => return Err(ProtoError::Unexpected(other.tag_char())),
    };
    let ns = nonce()?;
    write_msg(
        s,
        &Msg::Auth {
            nonce: ns,
            mac: tag(secret, STANDBY, &np, &ns)?,
        },
    )?;
    match read_msg(s)? {
        Msg::AuthOk { mac } if verify(secret, PRIMARY, &ns, &np, &mac)? => Ok(()),
        Msg::AuthOk { .. } => Err(ProtoError::AuthFailed("the primary's answer is wrong")),
        Msg::Error { message } => Err(ProtoError::Remote(message)),
        other => Err(ProtoError::Unexpected(other.tag_char())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    fn run(
        primary_secret: &'static [u8],
        standby_secret: &'static [u8],
    ) -> (Result<()>, Result<()>) {
        let (mut a, mut b) = UnixStream::pair().unwrap();
        let t = std::thread::spawn(move || accept(&mut a, primary_secret));
        let s = connect(&mut b, standby_secret);
        (t.join().unwrap(), s)
    }

    #[test]
    fn same_secret_authenticates_both_ways() {
        let (p, s) = run(b"0123456789abcdef", b"0123456789abcdef");
        p.unwrap();
        s.unwrap();
    }

    #[test]
    fn wrong_secret_fails_on_both_sides() {
        let (p, s) = run(b"0123456789abcdef", b"0123456789abcdeX");
        assert!(matches!(p, Err(ProtoError::AuthFailed(_))));
        assert!(matches!(s, Err(ProtoError::Remote(m)) if m == "authentication failed"));
    }

    #[test]
    fn a_fake_primary_is_detected() {
        // Something that answers without knowing the secret.
        let (mut a, mut b) = UnixStream::pair().unwrap();
        let t = std::thread::spawn(move || {
            write_msg(
                &mut a,
                &Msg::Hello {
                    version: VERSION,
                    nonce: [0; NONCE_LEN],
                },
            )
            .unwrap();
            read_msg(&mut a).unwrap();
            write_msg(
                &mut a,
                &Msg::AuthOk {
                    mac: [0; NONCE_LEN],
                },
            )
            .unwrap();
        });
        assert!(matches!(
            connect(&mut b, b"0123456789abcdef"),
            Err(ProtoError::AuthFailed(_))
        ));
        t.join().unwrap();
    }

    #[test]
    fn nonces_differ() {
        assert_ne!(nonce().unwrap(), nonce().unwrap());
    }
}
