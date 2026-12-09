//! SCRAM-SHA-256 (RFC 5802, RFC 7677) as PostgreSQL clients speak it.
//!
//! ```text
//! client → server  n,,n=,r=<client nonce>                       (client-first)
//! server → client  r=<client nonce><server nonce>,s=<salt>,i=<n> (server-first)
//! client → server  c=biws,r=<nonce>,p=<proof>                   (client-final)
//! server → client  v=<server signature>                         (server-final)
//! ```
//!
//! The server stores only a verifier (StoredKey, ServerKey), in
//! PostgreSQL's text format, so a stolen catalog does not reveal the
//! password and cannot be replayed as one. There is no TLS, so channel
//! binding (SCRAM-SHA-256-PLUS, gs2 flag `p`) is not offered. Passwords are
//! not SASLprep-normalized (see docs/notes.md): ASCII passwords match
//! PostgreSQL clients exactly.

use std::fmt;

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use super::{base64, random_bytes};

type HmacSha256 = Hmac<Sha256>;

/// The SASL mechanism name.
pub const MECHANISM: &str = "SCRAM-SHA-256";
/// PBKDF2 iterations for new verifiers (PostgreSQL's default).
pub const ITERATIONS: u32 = 4096;
/// Salt length for new verifiers (PostgreSQL's default).
pub const SALT_LEN: usize = 16;
/// Random bytes in a nonce before base64 (PostgreSQL uses 18).
const NONCE_LEN: usize = 18;
const KEY_LEN: usize = 32;

type Key = [u8; KEY_LEN];

#[derive(Debug, thiserror::Error)]
pub enum ScramError {
    #[error("malformed SCRAM message: {0}")]
    Malformed(&'static str),

    #[error("channel binding is not supported")]
    ChannelBinding,

    #[error("client uses authorization identity, but it is not supported")]
    AuthorizationIdentity,

    /// Wrong password, or a mock exchange (no such user, no password).
    #[error("authentication failed")]
    Failed,

    /// The server's signature did not match (client side).
    #[error("server signature mismatch")]
    ServerMismatch,

    #[error("SCRAM message out of order")]
    OutOfOrder,

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

type Result<T> = std::result::Result<T, ScramError>;

fn mac(key: &[u8]) -> Result<HmacSha256> {
    // HMAC accepts keys of any length; the error cannot happen.
    <HmacSha256 as Mac>::new_from_slice(key).map_err(|_| ScramError::Malformed("hmac key"))
}

fn hmac(key: &[u8], data: &[u8]) -> Result<Key> {
    let mut m = mac(key)?;
    m.update(data);
    Ok(m.finalize().into_bytes().into())
}

fn sha256(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

/// PBKDF2-HMAC-SHA256 with one output block (RFC 5802's `Hi`).
fn salted_password(password: &[u8], salt: &[u8], iterations: u32) -> Result<Key> {
    let prf = mac(password)?;
    let mut m = prf.clone();
    m.update(salt);
    m.update(&1u32.to_be_bytes());
    let mut u: Key = m.finalize().into_bytes().into();
    let mut out = u;
    for _ in 1..iterations {
        let mut m = prf.clone();
        m.update(&u);
        u = m.finalize().into_bytes().into();
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    Ok(out)
}

/// Equality without an early exit.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// A base64-encoded random nonce (printable, no commas).
fn random_nonce() -> Result<String> {
    let mut n = [0u8; NONCE_LEN];
    random_bytes(&mut n)?;
    Ok(base64::encode(&n))
}

/// What the server stores for a password.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verifier {
    pub iterations: u32,
    pub salt: Vec<u8>,
    pub stored_key: Key,
    pub server_key: Key,
}

impl Verifier {
    /// A verifier for `password` with a fresh random salt.
    pub fn new(password: &str) -> Result<Self> {
        let mut salt = [0u8; SALT_LEN];
        random_bytes(&mut salt)?;
        Self::with_salt(password.as_bytes(), &salt, ITERATIONS)
    }

    pub fn with_salt(password: &[u8], salt: &[u8], iterations: u32) -> Result<Self> {
        let salted = salted_password(password, salt, iterations)?;
        Ok(Self {
            iterations,
            salt: salt.to_vec(),
            stored_key: sha256(&hmac(&salted, b"Client Key")?),
            server_key: hmac(&salted, b"Server Key")?,
        })
    }

    /// Parses PostgreSQL's format
    /// `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>`.
    pub fn parse(s: &str) -> Option<Self> {
        let rest = s.strip_prefix("SCRAM-SHA-256$")?;
        let (params, keys) = rest.split_once('$')?;
        let (iterations, salt) = params.split_once(':')?;
        let (stored, server) = keys.split_once(':')?;
        let iterations: u32 = iterations.parse().ok().filter(|&i| i > 0)?;
        let salt = base64::decode(salt).filter(|s| !s.is_empty())?;
        Some(Self {
            iterations,
            salt,
            stored_key: base64::decode(stored)?.try_into().ok()?,
            server_key: base64::decode(server)?.try_into().ok()?,
        })
    }

    /// A stand-in for a user that does not exist or has no password, so
    /// the exchange looks the same to the client (PostgreSQL's mock
    /// authentication). The salt is stable per user for one `secret`.
    pub fn mock(user: &str, secret: &[u8]) -> Self {
        let mut h = Sha256::new();
        h.update(b"tidemark scram mock");
        h.update(secret);
        h.update(user.as_bytes());
        let digest = h.finalize();
        Self {
            iterations: ITERATIONS,
            salt: digest[..SALT_LEN].to_vec(),
            stored_key: [0; KEY_LEN],
            server_key: [0; KEY_LEN],
        }
    }
}

impl fmt::Display for Verifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SCRAM-SHA-256${}:{}${}:{}",
            self.iterations,
            base64::encode(&self.salt),
            base64::encode(&self.stored_key),
            base64::encode(&self.server_key)
        )
    }
}

/// Splits `a=value` with the expected attribute letter.
fn attr(part: Option<&str>, name: char) -> Result<&str> {
    let p = part.ok_or(ScramError::Malformed("missing attribute"))?;
    let mut chars = p.chars();
    if chars.next() != Some(name) || chars.next() != Some('=') {
        return Err(ScramError::Malformed("unexpected attribute"));
    }
    Ok(&p[2..])
}

fn valid_nonce(n: &str) -> bool {
    !n.is_empty() && n.bytes().all(|b| (0x21..=0x7e).contains(&b) && b != b',')
}

enum ServerState {
    Initial,
    SentFirst {
        gs2_header: String,
        client_first_bare: String,
        server_first: String,
        nonce: String,
    },
    Done,
}

/// The server side of one exchange.
pub struct ServerExchange {
    verifier: Verifier,
    /// False for a mock exchange: it always fails at the end.
    genuine: bool,
    state: ServerState,
}

impl ServerExchange {
    /// `verifier` is the user's, or `None` for a mock exchange.
    pub fn new(verifier: Option<Verifier>, user: &str, mock_secret: &[u8]) -> Self {
        let genuine = verifier.is_some();
        Self {
            verifier: verifier.unwrap_or_else(|| Verifier::mock(user, mock_secret)),
            genuine,
            state: ServerState::Initial,
        }
    }

    /// Takes client-first, returns server-first.
    pub fn client_first(&mut self, msg: &[u8]) -> Result<String> {
        let nonce = random_nonce()?;
        self.client_first_with_nonce(msg, &nonce)
    }

    fn client_first_with_nonce(&mut self, msg: &[u8], server_nonce: &str) -> Result<String> {
        if !matches!(self.state, ServerState::Initial) {
            return Err(ScramError::OutOfOrder);
        }
        let s = std::str::from_utf8(msg).map_err(|_| ScramError::Malformed("not UTF-8"))?;
        // gs2-header: cbind-flag "," [authzid] ","
        let (flag, rest) = s
            .split_once(',')
            .ok_or(ScramError::Malformed("missing gs2 header"))?;
        match flag {
            "n" | "y" => {}
            f if f.starts_with("p=") => return Err(ScramError::ChannelBinding),
            _ => return Err(ScramError::Malformed("bad channel binding flag")),
        }
        let (authzid, bare) = rest
            .split_once(',')
            .ok_or(ScramError::Malformed("missing gs2 header"))?;
        if authzid.starts_with("a=") {
            return Err(ScramError::AuthorizationIdentity);
        }
        if !authzid.is_empty() {
            return Err(ScramError::Malformed("bad gs2 header"));
        }
        let gs2_header = s[..s.len() - bare.len()].to_owned();
        let mut parts = bare.split(',');
        let first = parts.next();
        if first.is_some_and(|p| p.starts_with("m=")) {
            return Err(ScramError::Malformed(
                "mandatory extensions are not supported",
            ));
        }
        // The user name is ignored: the startup packet's user is the one
        // authenticated (libpq sends it empty), as in PostgreSQL.
        attr(first, 'n')?;
        let client_nonce = attr(parts.next(), 'r')?;
        if !valid_nonce(client_nonce) {
            return Err(ScramError::Malformed("bad nonce"));
        }
        let nonce = format!("{client_nonce}{server_nonce}");
        let server_first = format!(
            "r={nonce},s={},i={}",
            base64::encode(&self.verifier.salt),
            self.verifier.iterations
        );
        self.state = ServerState::SentFirst {
            gs2_header,
            client_first_bare: bare.to_owned(),
            server_first: server_first.clone(),
            nonce,
        };
        Ok(server_first)
    }

    /// Takes client-final, returns server-final if the proof is right.
    pub fn client_final(&mut self, msg: &[u8]) -> Result<String> {
        let ServerState::SentFirst {
            gs2_header,
            client_first_bare,
            server_first,
            nonce,
        } = std::mem::replace(&mut self.state, ServerState::Done)
        else {
            return Err(ScramError::OutOfOrder);
        };
        let s = std::str::from_utf8(msg).map_err(|_| ScramError::Malformed("not UTF-8"))?;
        let mut parts = s.split(',');
        let binding = base64::decode(attr(parts.next(), 'c')?)
            .ok_or(ScramError::Malformed("bad channel binding"))?;
        if binding != gs2_header.as_bytes() {
            return Err(ScramError::Malformed("unexpected channel binding"));
        }
        if attr(parts.next(), 'r')? != nonce {
            return Err(ScramError::Malformed("nonce mismatch"));
        }
        let at = s
            .rfind(",p=")
            .ok_or(ScramError::Malformed("missing proof"))?;
        let proof = base64::decode(&s[at + 3..])
            .filter(|p| p.len() == KEY_LEN)
            .ok_or(ScramError::Malformed("bad proof"))?;
        let auth_message = format!("{client_first_bare},{server_first},{}", &s[..at]);
        if !self.genuine {
            return Err(ScramError::Failed);
        }
        let signature = hmac(&self.verifier.stored_key, auth_message.as_bytes())?;
        let mut client_key = [0u8; KEY_LEN];
        for (k, (p, s)) in client_key.iter_mut().zip(proof.iter().zip(signature)) {
            *k = p ^ s;
        }
        if !ct_eq(&sha256(&client_key), &self.verifier.stored_key) {
            return Err(ScramError::Failed);
        }
        let server_signature = hmac(&self.verifier.server_key, auth_message.as_bytes())?;
        Ok(format!("v={}", base64::encode(&server_signature)))
    }
}

/// The client side, for tests and tools.
pub struct Client {
    password: Vec<u8>,
    client_first_bare: String,
    nonce: String,
    server_signature: Option<Key>,
}

impl Client {
    pub fn new(password: &str) -> Result<Self> {
        Ok(Self::with_nonce("", password, &random_nonce()?))
    }

    fn with_nonce(user: &str, password: &str, nonce: &str) -> Self {
        Self {
            password: password.as_bytes().to_vec(),
            client_first_bare: format!("n={user},r={nonce}"),
            nonce: nonce.to_owned(),
            server_signature: None,
        }
    }

    pub fn client_first(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    /// Takes server-first, returns client-final.
    pub fn server_first(&mut self, msg: &str) -> Result<String> {
        let mut parts = msg.split(',');
        let nonce = attr(parts.next(), 'r')?;
        if !nonce.starts_with(&self.nonce) || nonce.len() == self.nonce.len() {
            return Err(ScramError::Malformed("nonce mismatch"));
        }
        let salt =
            base64::decode(attr(parts.next(), 's')?).ok_or(ScramError::Malformed("bad salt"))?;
        let iterations: u32 = attr(parts.next(), 'i')?
            .parse()
            .map_err(|_| ScramError::Malformed("bad iteration count"))?;
        let salted = salted_password(&self.password, &salt, iterations)?;
        let client_key = hmac(&salted, b"Client Key")?;
        let stored_key = sha256(&client_key);
        let without_proof = format!("c={},r={nonce}", base64::encode(b"n,,"));
        let auth_message = format!("{},{msg},{without_proof}", self.client_first_bare);
        let signature = hmac(&stored_key, auth_message.as_bytes())?;
        let mut proof = client_key;
        for (p, s) in proof.iter_mut().zip(signature) {
            *p ^= s;
        }
        let server_key = hmac(&salted, b"Server Key")?;
        self.server_signature = Some(hmac(&server_key, auth_message.as_bytes())?);
        Ok(format!("{without_proof},p={}", base64::encode(&proof)))
    }

    /// Checks server-final.
    pub fn server_final(&self, msg: &str) -> Result<()> {
        let expected = self.server_signature.ok_or(ScramError::OutOfOrder)?;
        let got = base64::decode(attr(Some(msg), 'v')?)
            .ok_or(ScramError::Malformed("bad server signature"))?;
        if ct_eq(&got, &expected) {
            Ok(())
        } else {
            Err(ScramError::ServerMismatch)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // RFC 7677 section 3.
    const CLIENT_NONCE: &str = "rOprNGfwEbeRWgbNEkqO";
    const SERVER_NONCE: &str = "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    const SALT: &str = "W22ZaJ0SNY7soEsUEjb6gQ==";
    const SERVER_FIRST: &str =
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
    const CLIENT_FINAL: &str = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
    const SERVER_FINAL: &str = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

    fn rfc_verifier() -> Verifier {
        Verifier::with_salt(b"pencil", &base64::decode(SALT).unwrap(), 4096).unwrap()
    }

    #[test]
    fn rfc7677_server() {
        let mut ex = ServerExchange::new(Some(rfc_verifier()), "user", b"x");
        let first = format!("n,,n=user,r={CLIENT_NONCE}");
        assert_eq!(
            ex.client_first_with_nonce(first.as_bytes(), SERVER_NONCE)
                .unwrap(),
            SERVER_FIRST
        );
        assert_eq!(
            ex.client_final(CLIENT_FINAL.as_bytes()).unwrap(),
            SERVER_FINAL
        );
        // The exchange is over.
        assert!(matches!(
            ex.client_final(CLIENT_FINAL.as_bytes()),
            Err(ScramError::OutOfOrder)
        ));
    }

    #[test]
    fn rfc7677_client() {
        let mut c = Client::with_nonce("user", "pencil", CLIENT_NONCE);
        assert_eq!(c.client_first(), format!("n,,n=user,r={CLIENT_NONCE}"));
        assert_eq!(c.server_first(SERVER_FIRST).unwrap(), CLIENT_FINAL);
        c.server_final(SERVER_FINAL).unwrap();
        assert!(matches!(
            c.server_final("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G5="),
            Err(ScramError::ServerMismatch | ScramError::Malformed(_))
        ));
    }

    /// Runs a full exchange; the result of the server's last step.
    fn exchange(stored: Option<Verifier>, password: &str) -> Result<()> {
        let mut server = ServerExchange::new(stored, "alice", b"secret");
        let mut client = Client::new(password)?;
        let first = server.client_first(client.client_first().as_bytes())?;
        let fin = client.server_first(&first)?;
        let last = server.client_final(fin.as_bytes())?;
        client.server_final(&last)
    }

    #[test]
    fn right_and_wrong_passwords() {
        let v = Verifier::new("s3cret").unwrap();
        exchange(Some(v.clone()), "s3cret").unwrap();
        assert!(matches!(
            exchange(Some(v), "s3cret!"),
            Err(ScramError::Failed)
        ));
    }

    #[test]
    fn mock_exchange_fails_and_is_stable() {
        assert!(matches!(
            exchange(None, "anything"),
            Err(ScramError::Failed)
        ));
        // The same user gets the same salt; another user a different one.
        let a = Verifier::mock("alice", b"k");
        assert_eq!(a, Verifier::mock("alice", b"k"));
        assert_ne!(a.salt, Verifier::mock("bob", b"k").salt);
        assert_ne!(a.salt, Verifier::mock("alice", b"other").salt);
    }

    #[test]
    fn matches_a_postgresql_verifier() {
        // `CREATE ROLE r PASSWORD 'pencil'` on PostgreSQL 18.
        let pg = "SCRAM-SHA-256$4096:9R63MdE1dCQ4BpDyRWTXAA==$HgYiT0bMttaR2ooSJuE6dvDVI/xnrB2z1XJbq1ZspFw=:6Ke68diMq3QwbtIQKYsP5tRXauomBFjbd+I4gvbQvrE=";
        let v = Verifier::parse(pg).unwrap();
        let ours = Verifier::with_salt(b"pencil", &v.salt, v.iterations).unwrap();
        assert_eq!(ours, v);
        assert_eq!(ours.to_string(), pg);
        exchange(Some(v), "pencil").unwrap();
    }

    #[test]
    fn verifier_text_roundtrip() {
        let v = rfc_verifier();
        let s = v.to_string();
        assert!(s.starts_with("SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$"));
        assert_eq!(Verifier::parse(&s).unwrap(), v);
        for bad in [
            "pencil",
            "md5abc",
            "SCRAM-SHA-256$0:W22ZaJ0SNY7soEsUEjb6gQ==$AAAA:AAAA",
            "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$AAAA:AAAA",
            "SCRAM-SHA-256$4096:$x:y",
        ] {
            assert!(Verifier::parse(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn rejects_unsupported_client_first() {
        let v = rfc_verifier();
        let ex = || ServerExchange::new(Some(v.clone()), "u", b"k");
        assert!(matches!(
            ex().client_first(b"p=tls-server-end-point,,n=,r=abc"),
            Err(ScramError::ChannelBinding)
        ));
        assert!(matches!(
            ex().client_first(b"n,a=bob,n=,r=abc"),
            Err(ScramError::AuthorizationIdentity)
        ));
        for bad in [
            &b"x,,n=,r=abc"[..],
            b"n,,m=ext,n=,r=abc",
            b"n,,n=,r=",
            b"n,,r=abc",
            b"n,,n=",
            b"n",
            b"\xff,,n=,r=a",
        ] {
            assert!(
                matches!(ex().client_first(bad), Err(ScramError::Malformed(_))),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
        // 'y' (client supports binding, thinks the server does not) is fine.
        assert!(ex().client_first(b"y,,n=,r=abc").is_ok());
    }

    #[test]
    fn rejects_tampered_client_final() {
        let v = rfc_verifier();
        let start = || {
            let mut ex = ServerExchange::new(Some(v.clone()), "user", b"k");
            let first = format!("n,,n=user,r={CLIENT_NONCE}");
            ex.client_first_with_nonce(first.as_bytes(), SERVER_NONCE)
                .unwrap();
            ex
        };
        // Wrong nonce, wrong binding, short proof, missing proof.
        for bad in [
            CLIENT_FINAL.replace("k0,p=", "k1,p="),
            CLIENT_FINAL.replace("c=biws", "c=eSws"),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=AAAA".to_owned(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0".to_owned(),
        ] {
            assert!(
                matches!(
                    start().client_final(bad.as_bytes()),
                    Err(ScramError::Malformed(_))
                ),
                "{bad}"
            );
        }
        // A flipped proof bit is a failed authentication.
        let flipped = CLIENT_FINAL.replace("p=dHzb", "p=dHzc");
        assert!(matches!(
            start().client_final(flipped.as_bytes()),
            Err(ScramError::Failed)
        ));
        // client-final before client-first.
        let mut ex = ServerExchange::new(Some(v.clone()), "user", b"k");
        assert!(matches!(
            ex.client_final(CLIENT_FINAL.as_bytes()),
            Err(ScramError::OutOfOrder)
        ));
    }
}
