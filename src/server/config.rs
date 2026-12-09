//! Server settings (DESIGN r15): `tidemark.conf` in the data directory, in
//! PostgreSQL's format (`name = value`, `#` comments, single-quoted
//! strings, memory and time units), overridden by `-c name=value`.

use std::net::IpAddr;
use std::time::Duration;

use crate::sql::AutovacuumConfig;
use crate::storage::page::PAGE_SIZE;
use crate::wal::SyncMode;
use crate::wal::background::BackgroundConfig;

/// Name of the settings file in the data directory.
pub const CONFIG_FILE: &str = "tidemark.conf";

/// Pins one session may hold at once (an estimate, used to size the
/// buffer pool against max_connections).
pub const PINS_PER_SESSION: usize = 16;
/// Buffer pool pages beyond the sessions' pins (background work).
pub const SPARE_PAGES: usize = 64;

/// Errors in settings.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("syntax error in configuration line {line}: {text}")]
    Syntax { line: usize, text: String },

    #[error("unrecognized configuration parameter \"{0}\"")]
    UnknownParameter(String),

    #[error("invalid value for parameter \"{name}\": \"{value}\"")]
    InvalidValue { name: String, value: String },

    #[error(
        "shared_buffers ({pages} pages) is too small for max_connections = {connections} \
         (needs at least {needed} pages)"
    )]
    TooFewBuffers {
        pages: usize,
        connections: usize,
        needed: usize,
    },

    #[error("archive_mode = on requires archive_dir")]
    ArchiveDirMissing,

    #[error("max_wal_senders > 0 requires replication_secret_file")]
    ReplicationSecretMissing,

    #[error("replication_mode = sync_strict requires max_wal_senders > 0")]
    StrictWithoutSenders,

    #[error("witness_address requires cluster_name (this node's name in the cluster)")]
    WitnessWithoutName,

    #[error(
        "cluster_name \"{0}\" cannot name a node for the witness \
         (1 to 63 bytes, no whitespace or control characters)"
    )]
    WitnessBadName(String),

    #[error("witness_address requires replication_secret_file")]
    WitnessSecretMissing,
}

/// Result alias for this module.
pub type Result<T> = std::result::Result<T, ConfigError>;

/// An address range (`10.0.0.0/8`, `::1/128`, or one address).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cidr {
    addr: IpAddr,
    prefix: u8,
}

impl Cidr {
    pub fn parse(s: &str) -> Option<Self> {
        let (a, p) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let addr: IpAddr = a.trim().parse().ok()?;
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match p {
            Some(p) => p.trim().parse::<u8>().ok().filter(|&p| p <= max)?,
            None => max,
        };
        Some(Self { addr, prefix })
    }

    /// Whether `ip` is in the range (IPv4-mapped IPv6 addresses count as
    /// IPv4).
    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = canonical(ip);
        match (self.addr, ip) {
            (IpAddr::V4(a), IpAddr::V4(b)) => prefix_eq(&a.octets(), &b.octets(), self.prefix),
            (IpAddr::V6(a), IpAddr::V6(b)) => prefix_eq(&a.octets(), &b.octets(), self.prefix),
            _ => false,
        }
    }
}

/// `::ffff:a.b.c.d` as `a.b.c.d`.
pub fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        v4 => v4,
    }
}

fn prefix_eq(a: &[u8], b: &[u8], prefix: u8) -> bool {
    let full = usize::from(prefix / 8);
    let rest = prefix % 8;
    if a[..full] != b[..full] {
        return false;
    }
    if rest == 0 {
        return true;
    }
    let mask = 0xffu8 << (8 - rest);
    a[full] & mask == b[full] & mask
}

/// All server settings.
#[derive(Debug, Clone)]
pub struct Config {
    /// Host names or addresses to listen on ("localhost" for loopback).
    pub listen_addresses: Vec<String>,
    pub port: u16,
    /// Non-loopback clients allowed to connect.
    pub allowed_clients: Vec<Cidr>,
    pub max_connections: usize,
    /// Buffer pool size in pages.
    pub shared_buffers: usize,
    /// Default lock_timeout of sessions (`None`: wait forever).
    pub lock_timeout: Option<Duration>,
    pub deadlock_timeout: Duration,
    pub max_key_locks: usize,
    pub autovacuum: bool,
    pub autovacuum_config: AutovacuumConfig,
    pub background: BackgroundConfig,
    /// Copy complete WAL segments into `archive_dir` (DESIGN r16).
    pub archive_mode: bool,
    /// Archive directory (relative paths are under the data directory).
    pub archive_dir: Option<String>,
    /// Force a segment switch after this long (zero: never).
    pub archive_timeout: Duration,
    /// Where tidemark_base_backup() writes (`None`: base backups disabled).
    pub backup_directory: Option<String>,
    /// Most standbys streaming at once (0: replication off; DESIGN r19).
    pub max_wal_senders: usize,
    /// Port of the replication listener (on listen_addresses).
    pub replication_port: u16,
    /// File holding the replication channel's shared secret.
    pub replication_secret_file: Option<String>,
    /// Non-loopback standby addresses that may connect.
    pub allowed_standbys: Vec<Cidr>,
    /// A standby silent for this long is disconnected (zero: never).
    pub wal_sender_timeout: Duration,
    /// A page write held back by a reader node waits this long before
    /// the readers still behind are excluded (DESIGN: flush constraint).
    pub reader_flush_timeout: Duration,
    /// A reader more than this many bytes of WAL behind is excluded
    /// (0: no limit).
    pub reader_max_lag: u64,
    /// Whether commits wait for a standby's flush (DESIGN r24).
    pub replication_mode: SyncMode,
    /// In sync mode, a commit waiting this long degrades it to async.
    pub sync_timeout: Duration,
    /// The primary's replication address `host:port` (standby and reader
    /// side, PostgreSQL's primary_conninfo reduced to an address), or
    /// several separated by commas: the nodes that may be the writer,
    /// tried in turn (like libpq's multiple hosts).
    pub primary_address: Option<String>,
    /// A primary silent for this long is given up on (zero: never).
    pub wal_receiver_timeout: Duration,
    /// Pause before the WAL receiver connects again.
    pub wal_retrieve_retry_interval: Duration,
    /// Name of this server (sent by a standby's WAL receiver; the node's
    /// name at the witness).
    pub cluster_name: Option<String>,
    /// The witness's address `host:port`: turns on fencing and automatic
    /// failover (ha mode, DESIGN r25). The channel's secret is read from
    /// replication_secret_file.
    pub witness_address: Option<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addresses: vec!["localhost".to_owned()],
            port: 5432,
            allowed_clients: Vec::new(),
            max_connections: 100,
            shared_buffers: (128 << 20) / PAGE_SIZE,
            lock_timeout: None,
            deadlock_timeout: Duration::from_secs(1),
            max_key_locks: crate::lock::DEFAULT_MAX_KEY_LOCKS,
            autovacuum: true,
            autovacuum_config: AutovacuumConfig::default(),
            background: BackgroundConfig::default(),
            archive_mode: false,
            archive_dir: None,
            archive_timeout: Duration::ZERO,
            backup_directory: None,
            max_wal_senders: 0,
            replication_port: 5433,
            replication_secret_file: None,
            allowed_standbys: Vec::new(),
            wal_sender_timeout: Duration::from_secs(60),
            reader_flush_timeout: crate::wal::readers::DEFAULT_FLUSH_WAIT,
            reader_max_lag: 0,
            replication_mode: SyncMode::Sync,
            sync_timeout: Duration::from_secs(10),
            primary_address: None,
            wal_receiver_timeout: Duration::from_secs(60),
            wal_retrieve_retry_interval: Duration::from_secs(5),
            cluster_name: None,
            witness_address: None,
        }
    }
}

/// The text of a default `tidemark.conf` (written by initdb).
pub const DEFAULT_FILE: &str = "\
# tidemark server settings (PostgreSQL format: name = value).
# Clients on loopback addresses are always accepted (trust authentication).
# Other clients need an entry in allowed_clients, e.g. '10.0.0.0/8, 192.168.1.7'.

#listen_addresses = 'localhost'
#port = 5432
#allowed_clients = ''
#max_connections = 100
#shared_buffers = 128MB
#lock_timeout = 0
#deadlock_timeout = 1s
#autovacuum = on
#autovacuum_naptime = 1min
#checkpoint_timeout = 5min
#max_wal_size = 256MB
#archive_mode = off
#archive_dir = ''
#archive_timeout = 0
#backup_directory = ''
# Streaming replication (primary side); the secret file must not be
# readable by group or others.
#max_wal_senders = 0
#replication_port = 5433
#replication_secret_file = ''
#allowed_standbys = ''
#wal_sender_timeout = 60s
#replication_mode = sync              # async, sync (degrades to async without a standby), sync_strict
#sync_timeout = 10s                   # sync: a commit waiting this long degrades to async
# Reader nodes on this data directory (tidemark server --role reader):
# page writes wait for the readers' replay.
#reader_flush_timeout = 5s            # a write waiting this long excludes the readers still behind
#reader_max_lag = 0                   # exclude a reader this much WAL behind (0: no limit)
# Standby side (a cluster made with tidemark restore --standby); the
# secret is read from replication_secret_file.
#primary_address = ''                 # host:port of the primary's replication port
                                      # (several, separated by commas: tried in turn)
#wal_receiver_timeout = 60s
#wal_retrieve_retry_interval = 5s
#cluster_name = ''
# Fencing and automatic failover (DESIGN r25): with a witness the node
# writes only under the writer lease it grants. Needs cluster_name (unique
# in the cluster) and replication_secret_file (the witness's secret).
#witness_address = ''                 # host:port of tidemark witness
";

impl Config {
    /// Applies the settings of a `tidemark.conf` text.
    pub fn apply_file(&mut self, text: &str) -> Result<()> {
        for (n, line) in text.lines().enumerate() {
            if let Some((name, value)) = parse_line(line).map_err(|()| ConfigError::Syntax {
                line: n + 1,
                text: line.to_owned(),
            })? {
                self.set(&name, &value)?;
            }
        }
        Ok(())
    }

    /// Applies one `-c name=value` option.
    pub fn apply_option(&mut self, opt: &str) -> Result<()> {
        let Some((name, value)) = opt.split_once('=') else {
            return Err(ConfigError::Syntax {
                line: 0,
                text: opt.to_owned(),
            });
        };
        self.set(
            name.trim(),
            unquote(value.trim()).as_deref().unwrap_or(value.trim()),
        )
    }

    /// Sets parameter `name` (case-insensitive) from its text value.
    pub fn set(&mut self, name: &str, value: &str) -> Result<()> {
        let bad = || ConfigError::InvalidValue {
            name: name.to_owned(),
            value: value.to_owned(),
        };
        let v = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "listen_addresses" => {
                self.listen_addresses = list(v);
            }
            "port" => self.port = v.parse().map_err(|_| bad())?,
            "allowed_clients" => {
                self.allowed_clients = list(v)
                    .iter()
                    .map(|c| Cidr::parse(c).ok_or_else(bad))
                    .collect::<Result<_>>()?;
            }
            "max_connections" => {
                self.max_connections = v.parse().ok().filter(|&n| n > 0).ok_or_else(bad)?;
            }
            "shared_buffers" => {
                self.shared_buffers = memory(v, PAGE_SIZE).filter(|&n| n > 0).ok_or_else(bad)?;
            }
            "max_wal_size" => {
                self.background.checkpoint_wal_bytes = memory(v, 1 << 20)
                    .and_then(|mb| u64::try_from(mb).ok())
                    .map(|mb| mb << 20)
                    .filter(|&b| b > 0)
                    .ok_or_else(bad)?;
            }
            "lock_timeout" => {
                let d = time(v, Duration::from_millis(1)).ok_or_else(bad)?;
                self.lock_timeout = (!d.is_zero()).then_some(d);
            }
            "deadlock_timeout" => {
                self.deadlock_timeout = time(v, Duration::from_millis(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "max_key_locks" => {
                self.max_key_locks = v.parse().ok().filter(|&n| n > 0).ok_or_else(bad)?;
            }
            "autovacuum" => self.autovacuum = boolean(v).ok_or_else(bad)?,
            "autovacuum_naptime" => {
                self.autovacuum_config.naptime = time(v, Duration::from_secs(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "autovacuum_vacuum_threshold" => {
                self.autovacuum_config.threshold = v.parse().map_err(|_| bad())?;
            }
            "autovacuum_vacuum_scale_factor" => {
                self.autovacuum_config.scale_factor = v
                    .parse::<f64>()
                    .ok()
                    .filter(|f| (0.0..=100.0).contains(f))
                    .ok_or_else(bad)?;
            }
            "checkpoint_timeout" => {
                self.background.checkpoint_timeout = time(v, Duration::from_secs(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "bgwriter_delay" => {
                self.background.bgwriter_delay = time(v, Duration::from_millis(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "bgwriter_lru_maxpages" => {
                self.background.bgwriter_max_pages = v.parse().map_err(|_| bad())?;
            }
            "archive_mode" => self.archive_mode = boolean(v).ok_or_else(bad)?,
            "archive_dir" => self.archive_dir = (!v.is_empty()).then(|| v.to_owned()),
            "archive_timeout" => {
                self.archive_timeout = time(v, Duration::from_secs(1)).ok_or_else(bad)?;
            }
            "backup_directory" => self.backup_directory = (!v.is_empty()).then(|| v.to_owned()),
            "max_wal_senders" => self.max_wal_senders = v.parse().map_err(|_| bad())?,
            "replication_port" => self.replication_port = v.parse().map_err(|_| bad())?,
            "replication_secret_file" => {
                self.replication_secret_file = (!v.is_empty()).then(|| v.to_owned());
            }
            "allowed_standbys" => {
                self.allowed_standbys = list(v)
                    .iter()
                    .map(|c| Cidr::parse(c).ok_or_else(bad))
                    .collect::<Result<_>>()?;
            }
            "wal_sender_timeout" => {
                self.wal_sender_timeout = time(v, Duration::from_millis(1)).ok_or_else(bad)?;
            }
            "reader_flush_timeout" => {
                self.reader_flush_timeout = time(v, Duration::from_millis(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "reader_max_lag" => {
                self.reader_max_lag = memory(v, 1 << 20)
                    .and_then(|mb| u64::try_from(mb).ok())
                    .and_then(|mb| mb.checked_mul(1 << 20))
                    .ok_or_else(bad)?;
            }
            "replication_mode" => {
                self.replication_mode = SyncMode::parse(v).ok_or_else(bad)?;
            }
            "sync_timeout" => {
                let t = time(v, Duration::from_millis(1)).ok_or_else(bad)?;
                if t.is_zero() {
                    return Err(bad());
                }
                self.sync_timeout = t;
            }
            "primary_address" => self.primary_address = addresses(v).ok_or_else(bad)?,
            "witness_address" => self.witness_address = address(v).ok_or_else(bad)?,
            "wal_receiver_timeout" => {
                self.wal_receiver_timeout = time(v, Duration::from_millis(1)).ok_or_else(bad)?;
            }
            "wal_retrieve_retry_interval" => {
                self.wal_retrieve_retry_interval = time(v, Duration::from_millis(1))
                    .filter(|d| !d.is_zero())
                    .ok_or_else(bad)?;
            }
            "cluster_name" => self.cluster_name = (!v.is_empty()).then(|| v.to_owned()),
            _ => return Err(ConfigError::UnknownParameter(name.to_owned())),
        }
        Ok(())
    }

    /// Checks settings that depend on each other.
    pub fn validate(&self) -> Result<()> {
        let needed = self.max_connections * PINS_PER_SESSION + SPARE_PAGES;
        if self.shared_buffers < needed {
            return Err(ConfigError::TooFewBuffers {
                pages: self.shared_buffers,
                connections: self.max_connections,
                needed,
            });
        }
        if self.archive_mode && self.archive_dir.is_none() {
            return Err(ConfigError::ArchiveDirMissing);
        }
        if self.max_wal_senders > 0 && self.replication_secret_file.is_none() {
            return Err(ConfigError::ReplicationSecretMissing);
        }
        if self.replication_mode == SyncMode::SyncStrict && self.max_wal_senders == 0 {
            return Err(ConfigError::StrictWithoutSenders);
        }
        if self.witness_address.is_some() {
            match &self.cluster_name {
                None => return Err(ConfigError::WitnessWithoutName),
                Some(n) if !crate::cluster::witness::valid_name(n) => {
                    return Err(ConfigError::WitnessBadName(n.clone()));
                }
                Some(_) => {}
            }
            if self.replication_secret_file.is_none() {
                return Err(ConfigError::WitnessSecretMissing);
            }
        }
        Ok(())
    }

    /// Whether a client at `ip` may connect.
    pub fn allows(&self, ip: IpAddr) -> bool {
        canonical(ip).is_loopback() || self.allowed_clients.iter().any(|c| c.contains(ip))
    }
}

/// An optional `host:port` with a numeric port (`[v6]:port` included);
/// the outer `None` is a malformed value.
fn address(v: &str) -> Option<Option<String>> {
    if v.is_empty() {
        return Some(None);
    }
    v.rsplit_once(':')
        .is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok())
        .then(|| Some(v.to_owned()))
}

/// A comma-separated list of `host:port` addresses, stored with single
/// commas (empty: none).
fn addresses(v: &str) -> Option<Option<String>> {
    let all = list(v);
    if all.is_empty() {
        return Some(None);
    }
    all.iter()
        .all(|a| matches!(address(a), Some(Some(_))))
        .then(|| Some(all.join(",")))
}

/// One line of a settings file: `None` for blank and comment lines.
pub(crate) fn parse_line(line: &str) -> std::result::Result<Option<(String, String)>, ()> {
    let line = strip_comment(line);
    let line = line.trim();
    if line.is_empty() {
        return Ok(None);
    }
    let end = line
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .unwrap_or(line.len());
    if end == 0 {
        return Err(());
    }
    let name = &line[..end];
    let mut rest = line[end..].trim_start();
    if let Some(r) = rest.strip_prefix('=') {
        rest = r.trim_start();
    }
    let value = if rest.starts_with('\'') {
        unquote(rest).ok_or(())?
    } else if rest.is_empty() || rest.contains(char::is_whitespace) {
        return Err(());
    } else {
        rest.to_owned()
    };
    Ok(Some((name.to_owned(), value)))
}

/// The line without a trailing `#` comment (outside quotes).
fn strip_comment(line: &str) -> &str {
    let mut quoted = false;
    for (i, c) in line.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            '#' if !quoted => return &line[..i],
            _ => {}
        }
    }
    line
}

/// A whole single-quoted string (`''` for a quote), unquoted.
pub(crate) fn unquote(s: &str) -> Option<String> {
    let inner = s.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut out = String::new();
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' && chars.next() != Some('\'') {
            return None;
        }
        out.push(c);
    }
    Some(out)
}

pub(crate) fn list(v: &str) -> Vec<String> {
    v.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

pub(crate) fn boolean(v: &str) -> Option<bool> {
    match v.to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

/// Splits `128MB` into (128, "MB").
fn number_unit(v: &str) -> Option<(u64, &str)> {
    let end = v.find(|c: char| !c.is_ascii_digit()).unwrap_or(v.len());
    let n = v[..end].parse().ok()?;
    Some((n, v[end..].trim()))
}

/// A memory size in units of `unit` bytes (a bare number is already in
/// those units).
fn memory(v: &str, unit: usize) -> Option<usize> {
    let (n, u) = number_unit(v)?;
    let bytes: u64 = match u {
        "" => return usize::try_from(n).ok(),
        "B" => n,
        "kB" => n.checked_mul(1 << 10)?,
        "MB" => n.checked_mul(1 << 20)?,
        "GB" => n.checked_mul(1 << 30)?,
        "TB" => n.checked_mul(1 << 40)?,
        _ => return None,
    };
    usize::try_from(bytes / unit as u64).ok()
}

/// A duration (a bare number is in units of `unit`).
pub(crate) fn time(v: &str, unit: Duration) -> Option<Duration> {
    let (n, u) = number_unit(v)?;
    let n32 = u32::try_from(n).ok()?;
    Some(match u {
        "" => unit.checked_mul(n32)?,
        "us" => Duration::from_micros(n),
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "min" => Duration::from_secs(n.checked_mul(60)?),
        "h" => Duration::from_secs(n.checked_mul(3600)?),
        "d" => Duration::from_secs(n.checked_mul(86_400)?),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_the_default_file_changes_nothing() {
        let mut c = Config::default();
        c.validate().unwrap();
        c.apply_file(DEFAULT_FILE).unwrap();
        assert_eq!(c.shared_buffers, 16384);
        assert_eq!(c.listen_addresses, ["localhost"]);
    }

    #[test]
    fn file_syntax_and_units() {
        let mut c = Config::default();
        c.apply_file(
            "  port = 6543   # comment\n\
             listen_addresses='localhost, 10.0.0.1'\n\
             shared_buffers 64MB\n\
             LOCK_TIMEOUT = 1500\n\
             autovacuum_naptime = 2min\n\
             autovacuum = off\n\
             allowed_clients = '10.1.0.0/16,  192.168.1.7, ::1/128'\n\
             max_wal_size = 1GB\n\
             checkpoint_timeout = 30\n\
             autovacuum_vacuum_scale_factor = 0.05\n\
             \n# only a comment\n",
        )
        .unwrap();
        assert_eq!(c.port, 6543);
        assert_eq!(c.listen_addresses, ["localhost", "10.0.0.1"]);
        assert_eq!(c.shared_buffers, 8192);
        assert_eq!(c.lock_timeout, Some(Duration::from_millis(1500)));
        assert_eq!(c.autovacuum_config.naptime, Duration::from_secs(120));
        assert!(!c.autovacuum);
        assert_eq!(c.allowed_clients.len(), 3);
        assert_eq!(c.background.checkpoint_wal_bytes, 1 << 30);
        assert_eq!(c.background.checkpoint_timeout, Duration::from_secs(30));
        assert_eq!(c.autovacuum_config.scale_factor, 0.05);
        c.apply_option("lock_timeout=0").unwrap();
        assert_eq!(c.lock_timeout, None);
        c.apply_option("listen_addresses='*'").unwrap();
        assert_eq!(c.listen_addresses, ["*"]);
    }

    #[test]
    fn errors() {
        let mut c = Config::default();
        assert_eq!(
            c.apply_file("port = 1\nbogus = 3\n"),
            Err(ConfigError::UnknownParameter("bogus".into()))
        );
        assert!(matches!(
            c.apply_file("port = \n"),
            Err(ConfigError::Syntax { line: 1, .. })
        ));
        assert!(matches!(
            c.apply_file("x = 'unterminated\n"),
            Err(ConfigError::Syntax { line: 1, .. })
        ));
        for (n, v) in [
            ("port", "70000"),
            ("shared_buffers", "12XB"),
            ("lock_timeout", "-1"),
            ("autovacuum", "maybe"),
            ("allowed_clients", "10.0.0.0/33"),
            ("max_connections", "0"),
        ] {
            assert!(
                matches!(c.set(n, v), Err(ConfigError::InvalidValue { .. })),
                "{n} = {v}"
            );
        }
        let mut c = Config::default();
        c.apply_option("max_connections=2000").unwrap();
        assert!(matches!(
            c.validate(),
            Err(ConfigError::TooFewBuffers { needed: 32064, .. })
        ));
    }

    #[test]
    fn archive_settings() {
        let mut c = Config::default();
        assert!(!c.archive_mode && c.backup_directory.is_none());
        c.apply_file("archive_mode = on\narchive_timeout = 1min\n")
            .unwrap();
        assert_eq!(c.validate(), Err(ConfigError::ArchiveDirMissing));
        c.apply_option("archive_dir='/srv/arch'").unwrap();
        c.apply_option("backup_directory=backups").unwrap();
        c.validate().unwrap();
        assert_eq!(c.archive_dir.as_deref(), Some("/srv/arch"));
        assert_eq!(c.archive_timeout, Duration::from_secs(60));
        assert_eq!(c.backup_directory.as_deref(), Some("backups"));
        c.apply_option("backup_directory=''").unwrap();
        assert_eq!(c.backup_directory, None);
    }

    #[test]
    fn replication_settings() {
        let mut c = Config::default();
        assert_eq!(c.max_wal_senders, 0);
        c.apply_file("max_wal_senders = 2\nwal_sender_timeout = 30s\n")
            .unwrap();
        assert_eq!(c.validate(), Err(ConfigError::ReplicationSecretMissing));
        c.apply_option("replication_secret_file=repl.secret")
            .unwrap();
        c.apply_option("allowed_standbys='10.0.0.0/8, 192.168.1.7'")
            .unwrap();
        c.apply_option("replication_port=6000").unwrap();
        c.validate().unwrap();
        assert_eq!(c.replication_secret_file.as_deref(), Some("repl.secret"));
        assert_eq!(c.allowed_standbys.len(), 2);
        assert_eq!(c.replication_port, 6000);
        assert_eq!(c.wal_sender_timeout, Duration::from_secs(30));
        c.apply_option("wal_sender_timeout=0").unwrap();
        assert!(c.wal_sender_timeout.is_zero());
        assert!(c.apply_option("allowed_standbys=nope").is_err());
        assert!(c.apply_option("max_wal_senders=-1").is_err());

        // Replication mode (DESIGN r24): sync unless set otherwise.
        assert_eq!(c.replication_mode, SyncMode::Sync);
        assert_eq!(c.sync_timeout, Duration::from_secs(10));
        c.apply_file("replication_mode = sync_strict\nsync_timeout = 500ms\n")
            .unwrap();
        assert_eq!(c.replication_mode, SyncMode::SyncStrict);
        assert_eq!(c.sync_timeout, Duration::from_millis(500));
        assert_eq!(c.validate(), Ok(()));
        assert!(c.apply_option("replication_mode=quorum").is_err());
        assert!(c.apply_option("sync_timeout=0").is_err());
        c.apply_option("max_wal_senders=0").unwrap();
        assert_eq!(c.validate(), Err(ConfigError::StrictWithoutSenders));

        // Reader nodes (flush constraint).
        assert_eq!(c.reader_flush_timeout, Duration::from_secs(5));
        assert_eq!(c.reader_max_lag, 0);
        c.apply_file("reader_flush_timeout = 500ms\nreader_max_lag = 64MB\n")
            .unwrap();
        assert_eq!(c.reader_flush_timeout, Duration::from_millis(500));
        assert_eq!(c.reader_max_lag, 64 << 20);
        c.apply_option("reader_max_lag=2").unwrap();
        assert_eq!(c.reader_max_lag, 2 << 20);
        assert!(c.apply_option("reader_flush_timeout=0").is_err());
        assert!(c.apply_option("reader_max_lag=lots").is_err());
        c.apply_option("replication_mode=async").unwrap();
        assert_eq!(c.validate(), Ok(()));
    }

    #[test]
    fn standby_settings() {
        let mut c = Config::default();
        assert_eq!(c.primary_address, None);
        assert_eq!(c.wal_retrieve_retry_interval, Duration::from_secs(5));
        c.apply_file(
            "primary_address = 'db1.example:5433'\n\
             wal_receiver_timeout = 0\n\
             wal_retrieve_retry_interval = 200ms\n\
             cluster_name = 'replica1'\n",
        )
        .unwrap();
        c.validate().unwrap();
        assert_eq!(c.primary_address.as_deref(), Some("db1.example:5433"));
        assert!(c.wal_receiver_timeout.is_zero());
        assert_eq!(c.wal_retrieve_retry_interval, Duration::from_millis(200));
        assert_eq!(c.cluster_name.as_deref(), Some("replica1"));
        c.apply_option("primary_address=[::1]:6000").unwrap();
        c.apply_option("primary_address='a:1, b:2 ,[::1]:3'")
            .unwrap();
        assert_eq!(c.primary_address.as_deref(), Some("a:1,b:2,[::1]:3"));
        assert!(c.set("primary_address", "a:1,b").is_err());
        c.apply_option("primary_address=''").unwrap();
        assert_eq!(c.primary_address, None);
        for v in ["db1", "db1:x", ":5433", "db1:70000"] {
            assert!(c.set("primary_address", v).is_err(), "{v}");
        }
        assert!(c.set("wal_retrieve_retry_interval", "0").is_err());
    }

    #[test]
    fn witness_settings() {
        let mut c = Config::default();
        assert_eq!(c.witness_address, None);
        c.apply_file("witness_address = 'w.example:5434'\n")
            .unwrap();
        assert_eq!(c.witness_address.as_deref(), Some("w.example:5434"));
        assert_eq!(c.validate(), Err(ConfigError::WitnessWithoutName));
        c.apply_option("cluster_name=node one").unwrap();
        assert_eq!(
            c.validate(),
            Err(ConfigError::WitnessBadName("node one".into()))
        );
        c.apply_option("cluster_name=node1").unwrap();
        assert_eq!(c.validate(), Err(ConfigError::WitnessSecretMissing));
        c.apply_option("replication_secret_file=repl.secret")
            .unwrap();
        assert_eq!(c.validate(), Ok(()));
        assert!(c.set("witness_address", "w.example").is_err());
        c.apply_option("witness_address=''").unwrap();
        assert_eq!(c.witness_address, None);
    }

    #[test]
    fn client_addresses() {
        let mut c = Config::default();
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert!(c.allows(ip("127.0.0.1")) && c.allows(ip("::1")));
        assert!(c.allows(ip("::ffff:127.0.0.1")));
        assert!(!c.allows(ip("10.1.2.3")));
        c.set("allowed_clients", "10.1.0.0/16, 192.168.1.7, fe80::/10")
            .unwrap();
        assert!(c.allows(ip("10.1.255.3")) && !c.allows(ip("10.2.0.1")));
        assert!(c.allows(ip("192.168.1.7")) && !c.allows(ip("192.168.1.8")));
        assert!(c.allows(ip("::ffff:10.1.0.9")));
        assert!(c.allows(ip("fe80::1")) && !c.allows(ip("fec0::1")));
        let odd = Cidr::parse("10.128.0.0/9").unwrap();
        assert!(odd.contains(ip("10.200.0.1")) && !odd.contains(ip("10.100.0.1")));
    }
}
