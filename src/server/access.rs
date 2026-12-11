//! Client access rules (step 25): `<data dir>/access.conf`, one rule per
//! line, `<user|all> <address|all|loopback> <trust|scram-sha-256|reject>`.
//! The first rule matching the user and the client address decides; no
//! match refuses the connection.
//!
//! The file is re-read when its modification time or size changes, so an
//! edit takes effect for the next connection without a reload signal. A
//! new version that does not parse is logged and the previous rules stay
//! (PostgreSQL keeps the old pg_hba.conf on a failed reload too).

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use parking_lot::Mutex;

use super::config::{Cidr, canonical};
use super::log::log;

/// Name of the rules file in the data directory.
pub const ACCESS_FILE: &str = "access.conf";

/// How a matching client authenticates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// No password: the user only has to exist and be able to log in.
    Trust,
    /// SCRAM-SHA-256 password exchange.
    Scram,
    /// Refused.
    Reject,
}

impl Method {
    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "trust" => Self::Trust,
            "scram-sha-256" => Self::Scram,
            "reject" => Self::Reject,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UserMatch {
    All,
    Name(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AddrMatch {
    All,
    Loopback,
    Range(Cidr),
}

impl AddrMatch {
    fn matches(&self, ip: IpAddr) -> bool {
        match self {
            Self::All => true,
            Self::Loopback => canonical(ip).is_loopback(),
            Self::Range(c) => c.contains(ip),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Rule {
    user: UserMatch,
    addr: AddrMatch,
    method: Method,
}

/// Errors in the rules file.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AccessError {
    #[error("invalid rule in line {line}: {text} ({reason})")]
    Syntax {
        line: usize,
        text: String,
        reason: &'static str,
    },

    #[error("could not read {path}: {message}")]
    Read { path: String, message: String },
}

/// A parsed rules file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rules {
    rules: Vec<Rule>,
}

impl Rules {
    /// Parses the text of a rules file (`#` starts a comment).
    pub fn parse(text: &str) -> Result<Self, AccessError> {
        let mut rules = Vec::new();
        for (i, raw) in text.lines().enumerate() {
            let line = raw.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let bad = |reason| AccessError::Syntax {
                line: i + 1,
                text: raw.trim().to_owned(),
                reason,
            };
            let fields: Vec<&str> = line.split_whitespace().collect();
            let [user, addr, method] = fields[..] else {
                return Err(bad("expected: user address method"));
            };
            let user = match user {
                "all" => UserMatch::All,
                name => UserMatch::Name(name.to_owned()),
            };
            let addr = match addr {
                "all" => AddrMatch::All,
                "loopback" => AddrMatch::Loopback,
                a => AddrMatch::Range(Cidr::parse(a).ok_or_else(|| bad("bad address"))?),
            };
            let method = Method::parse(method).ok_or_else(|| bad("unknown method"))?;
            rules.push(Rule { user, addr, method });
        }
        Ok(Self { rules })
    }

    /// The method of the first rule matching `user` at `ip`; `None` if no
    /// rule matches.
    pub fn method(&self, user: &str, ip: IpAddr) -> Option<Method> {
        self.rules
            .iter()
            .find(|r| {
                (match &r.user {
                    UserMatch::All => true,
                    UserMatch::Name(n) => n == user,
                }) && r.addr.matches(ip)
            })
            .map(|r| r.method)
    }

    /// Whether some rule can let a non-loopback client in.
    pub fn admits_remote(&self) -> bool {
        self.rules.iter().any(|r| {
            r.method != Method::Reject && matches!(r.addr, AddrMatch::All | AddrMatch::Range(_))
        })
    }
}

/// The default rules file written by initdb: loopback clients by
/// `local_method`, every other client by password.
pub fn default_file(local_method: Method) -> String {
    let local = match local_method {
        Method::Trust => "trust",
        Method::Scram => "scram-sha-256",
        Method::Reject => "reject",
    };
    format!(
        "\
# tidemark client access rules: <user|all> <address|all|loopback> <method>
# The first rule that matches the user and the client address decides;
# a connection no rule matches is refused. Methods: trust (no password),
# scram-sha-256 (password), reject. Addresses: an IP, a CIDR range
# (10.0.0.0/8), loopback, or all. Edits apply to new connections.

all  loopback  {local}
all  all       scram-sha-256
"
    )
}

/// Where the rules come from.
#[derive(Debug)]
enum Source {
    Fixed,
    File {
        path: PathBuf,
        /// The modification time and size of the version loaded.
        stamp: Mutex<Option<(SystemTime, u64)>>,
    },
}

/// The server's current rules.
#[derive(Debug)]
pub struct Access {
    source: Source,
    rules: Mutex<Arc<Rules>>,
}

impl Access {
    /// Rules that never change (tests, and a standby, which refuses
    /// every client anyway).
    pub fn fixed(rules: Rules) -> Self {
        Self {
            source: Source::Fixed,
            rules: Mutex::new(Arc::new(rules)),
        }
    }

    /// Loads `path`; it must exist and parse.
    pub fn load(path: &Path) -> Result<Self, AccessError> {
        let (stamp, rules) = read(path)?;
        Ok(Self {
            source: Source::File {
                path: path.to_owned(),
                stamp: Mutex::new(stamp),
            },
            rules: Mutex::new(Arc::new(rules)),
        })
    }

    /// The rules to apply now: the file again if it has changed.
    pub fn rules(&self) -> Arc<Rules> {
        if let Source::File { path, stamp } = &self.source {
            let mut stamp = stamp.lock();
            let now = file_stamp(path);
            if now != *stamp {
                match read(path) {
                    Ok((s, r)) => {
                        *stamp = s;
                        *self.rules.lock() = Arc::new(r);
                        log("LOG", None, &format!("loaded {}", path.display()));
                    }
                    Err(e) => {
                        // Not again until the file changes.
                        *stamp = now;
                        log(
                            "LOG",
                            None,
                            &format!("{e}; keeping the previous access rules"),
                        );
                    }
                }
            }
        }
        self.rules.lock().clone()
    }
}

fn file_stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let m = std::fs::metadata(path).ok()?;
    Some((m.modified().ok()?, m.len()))
}

fn read(path: &Path) -> Result<(Option<(SystemTime, u64)>, Rules), AccessError> {
    // The stamp first: a change while reading is seen next time.
    let stamp = file_stamp(path);
    let text = std::fs::read_to_string(path).map_err(|e| AccessError::Read {
        path: path.display().to_string(),
        message: e.to_string(),
    })?;
    let rules = Rules::parse(&text).map_err(|e| match e {
        AccessError::Syntax { line, text, reason } => AccessError::Syntax {
            line,
            text: format!("{}: {text}", path.display()),
            reason,
        },
        other => other,
    })?;
    Ok((stamp, rules))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn first_match_wins() {
        let r = Rules::parse(
            "# comment\n\
             admin  10.0.0.0/8  reject   # trailing comment\n\
             all    loopback    trust\n\
             \n\
             all    10.0.0.0/8  scram-sha-256\n",
        )
        .unwrap();
        assert_eq!(r.method("admin", ip("10.1.2.3")), Some(Method::Reject));
        assert_eq!(r.method("bob", ip("10.1.2.3")), Some(Method::Scram));
        assert_eq!(r.method("admin", ip("127.0.0.1")), Some(Method::Trust));
        assert_eq!(r.method("bob", ip("::1")), Some(Method::Trust));
        assert_eq!(r.method("bob", ip("::ffff:127.0.0.1")), Some(Method::Trust));
        assert_eq!(r.method("bob", ip("192.168.0.1")), None);
        assert!(r.admits_remote());
    }

    #[test]
    fn default_file_parses() {
        let r = Rules::parse(&default_file(Method::Trust)).unwrap();
        assert_eq!(r.method("x", ip("127.0.0.1")), Some(Method::Trust));
        assert_eq!(r.method("x", ip("10.0.0.1")), Some(Method::Scram));
        let r = Rules::parse(&default_file(Method::Scram)).unwrap();
        assert_eq!(r.method("x", ip("127.0.0.1")), Some(Method::Scram));
    }

    #[test]
    fn bad_lines() {
        for text in [
            "all loopback",
            "all loopback trust extra",
            "all 10.0.0.0/33 trust",
            "all host.example trust",
            "all all md5",
        ] {
            assert!(
                matches!(Rules::parse(text), Err(AccessError::Syntax { line: 1, .. })),
                "{text}"
            );
        }
        let only_local = Rules::parse("all loopback trust\nall all reject").unwrap();
        assert!(!only_local.admits_remote());
    }

    #[test]
    fn reloads_on_change_and_keeps_rules_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(ACCESS_FILE);
        assert!(matches!(Access::load(&path), Err(AccessError::Read { .. })));
        std::fs::write(&path, "all all trust\n").unwrap();
        let a = Access::load(&path).unwrap();
        assert_eq!(a.rules().method("u", ip("10.0.0.1")), Some(Method::Trust));
        // A different size is a change even within the mtime granularity.
        std::fs::write(&path, "all all reject   \n").unwrap();
        assert_eq!(a.rules().method("u", ip("10.0.0.1")), Some(Method::Reject));
        std::fs::write(&path, "all all nonsense\n").unwrap();
        assert_eq!(a.rules().method("u", ip("10.0.0.1")), Some(Method::Reject));
        std::fs::remove_file(&path).unwrap();
        assert_eq!(a.rules().method("u", ip("10.0.0.1")), Some(Method::Reject));
        std::fs::write(&path, "all all scram-sha-256\n").unwrap();
        assert_eq!(a.rules().method("u", ip("10.0.0.1")), Some(Method::Scram));
    }
}
