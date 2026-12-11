//! Session settings for SET / SHOW / RESET (DESIGN r15): a fixed list of
//! PostgreSQL parameters. Settings take effect immediately and are not
//! undone by ROLLBACK (unlike PostgreSQL).

use std::time::Duration;

use super::error::{Result, SqlError, code};
use crate::txn::Isolation;

/// What the server reports as its version.
pub const SERVER_VERSION: &str = "18.0";

/// `version()`.
pub fn version_string() -> String {
    format!(
        "PostgreSQL {SERVER_VERSION} (tidemark {})",
        env!("CARGO_PKG_VERSION")
    )
}

/// One session's settings.
#[derive(Debug, Clone, PartialEq)]
pub struct Settings {
    pub application_name: String,
    /// `None`: wait forever.
    pub lock_timeout: Option<Duration>,
    pub deadlock_timeout: Duration,
    /// `None`: no timeout.
    pub statement_timeout: Option<Duration>,
    pub default_isolation: Isolation,
    pub extra_float_digits: i32,
    pub search_path: String,
    /// The second half of DateStyle (MDY, DMY, YMD); output is always ISO.
    pub date_order: String,
}

impl Settings {
    pub fn new(lock_timeout: Option<Duration>, deadlock_timeout: Duration) -> Self {
        Self {
            application_name: String::new(),
            lock_timeout,
            deadlock_timeout,
            statement_timeout: None,
            default_isolation: Isolation::ReadCommitted,
            extra_float_digits: 1,
            search_path: "\"$user\", public".to_owned(),
            date_order: "MDY".to_owned(),
        }
    }
}

/// A parameter whose change is reported to the client (ParameterStatus,
/// PostgreSQL's GUC_REPORT).
pub fn is_reported(name: &str) -> bool {
    matches!(
        name,
        "application_name" | "client_encoding" | "DateStyle" | "TimeZone"
    )
}

/// The canonical spelling of parameter `name` (case-insensitive), or
/// 42704.
pub fn canonical_name(name: &str) -> Result<&'static str> {
    const NAMES: &[&str] = &[
        "application_name",
        "client_encoding",
        "DateStyle",
        "deadlock_timeout",
        "default_transaction_isolation",
        "extra_float_digits",
        "integer_datetimes",
        "IntervalStyle",
        "is_superuser",
        "lock_timeout",
        "max_connections",
        "search_path",
        "server_encoding",
        "server_version",
        "standard_conforming_strings",
        "statement_timeout",
        "TimeZone",
        "transaction_isolation",
    ];
    NAMES
        .iter()
        .find(|n| n.eq_ignore_ascii_case(name))
        .copied()
        .ok_or_else(|| {
            SqlError::new(
                code::UNDEFINED_OBJECT,
                format!("unrecognized configuration parameter \"{name}\""),
            )
        })
}

fn invalid(name: &str, value: &str) -> SqlError {
    SqlError::new(
        code::INVALID_PARAMETER_VALUE,
        format!("invalid value for parameter \"{name}\": \"{value}\""),
    )
}

fn cannot_change(name: &str) -> SqlError {
    SqlError::new(
        code::CANT_CHANGE_RUNTIME_PARAM,
        format!("parameter \"{name}\" cannot be changed now"),
    )
}

/// Parses an isolation level name as SET default_transaction_isolation
/// takes it.
pub fn parse_isolation(v: &str) -> Option<Isolation> {
    match v.to_ascii_lowercase().as_str() {
        "read committed" | "read uncommitted" => Some(Isolation::ReadCommitted),
        "repeatable read" => Some(Isolation::SnapshotIsolation),
        _ => None,
    }
}

pub fn isolation_name(i: Isolation) -> &'static str {
    match i {
        Isolation::ReadCommitted => "read committed",
        Isolation::SnapshotIsolation => "repeatable read",
    }
}

/// A duration as PostgreSQL shows it: the largest unit that divides it.
pub fn format_ms(d: Option<Duration>) -> String {
    let Some(d) = d else {
        return "0".to_owned();
    };
    let ms = d.as_millis();
    for (unit, n) in [
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("min", 60_000),
        ("s", 1000),
    ] {
        if ms % n == 0 {
            return format!("{}{unit}", ms / n);
        }
    }
    format!("{ms}ms")
}

/// A time setting: a bare number is milliseconds.
fn parse_ms(name: &str, v: &str) -> Result<Duration> {
    let v = v.trim();
    let end = v.find(|c: char| !c.is_ascii_digit()).unwrap_or(v.len());
    let n: u64 = v[..end].parse().map_err(|_| invalid(name, v))?;
    let ms = match v[end..].trim() {
        "" | "ms" => Some(n),
        "s" => n.checked_mul(1000),
        "min" => n.checked_mul(60_000),
        "h" => n.checked_mul(3_600_000),
        "d" => n.checked_mul(86_400_000),
        _ => None,
    };
    ms.map(Duration::from_millis)
        .ok_or_else(|| invalid(name, v))
}

impl Settings {
    /// SET `name` = `value` (`None`: DEFAULT / RESET to `defaults`).
    /// Returns the parameter's canonical name.
    pub fn set(
        &mut self,
        name: &str,
        value: Option<&str>,
        defaults: &Settings,
    ) -> Result<&'static str> {
        let name = canonical_name(name)?;
        let Some(v) = value else {
            match name {
                "application_name" => self.application_name = defaults.application_name.clone(),
                "lock_timeout" => self.lock_timeout = defaults.lock_timeout,
                "default_transaction_isolation" => {
                    self.default_isolation = defaults.default_isolation;
                }
                "extra_float_digits" => self.extra_float_digits = defaults.extra_float_digits,
                "search_path" => self.search_path = defaults.search_path.clone(),
                "DateStyle" => self.date_order = defaults.date_order.clone(),
                "statement_timeout" => self.statement_timeout = defaults.statement_timeout,
                "client_encoding" | "TimeZone" | "IntervalStyle" => {}
                _ => return Err(cannot_change(name)),
            }
            return Ok(name);
        };
        match name {
            "application_name" => self.application_name = v.to_owned(),
            "lock_timeout" => {
                let d = parse_ms(name, v)?;
                self.lock_timeout = (!d.is_zero()).then_some(d);
            }
            "statement_timeout" => {
                let d = parse_ms(name, v)?;
                self.statement_timeout = (!d.is_zero()).then_some(d);
            }
            "default_transaction_isolation" => {
                self.default_isolation = parse_isolation(v).ok_or_else(|| invalid(name, v))?;
            }
            "extra_float_digits" => {
                self.extra_float_digits = v
                    .trim()
                    .parse()
                    .ok()
                    .filter(|d| (-15..=3).contains(d))
                    .ok_or_else(|| invalid(name, v))?;
            }
            "search_path" => self.search_path = v.to_owned(),
            "client_encoding" => {
                let norm = v.replace(['-', '_'], "").to_ascii_lowercase();
                if norm != "utf8" && norm != "unicode" {
                    return Err(invalid(name, v));
                }
            }
            "TimeZone" => {
                let ok = matches!(
                    v.to_ascii_lowercase().as_str(),
                    "utc" | "gmt" | "etc/utc" | "etc/gmt" | "z" | "zulu" | "uct" | "0" | "+00"
                );
                if !ok {
                    return Err(invalid(name, v));
                }
            }
            "DateStyle" => {
                let mut order = None;
                for part in v.split(',').map(|p| p.trim().to_ascii_uppercase()) {
                    match part.as_str() {
                        "ISO" => {}
                        "MDY" | "DMY" | "YMD" => order = Some(part),
                        "US" | "NONEURO" | "NONEUROPEAN" => order = Some("MDY".to_owned()),
                        "EURO" | "EUROPEAN" => order = Some("DMY".to_owned()),
                        _ => return Err(invalid(name, v)),
                    }
                }
                if let Some(o) = order {
                    self.date_order = o;
                }
            }
            "IntervalStyle" => {
                if !v.eq_ignore_ascii_case("postgres") {
                    return Err(invalid(name, v));
                }
            }
            _ => return Err(cannot_change(name)),
        }
        Ok(name)
    }

    /// SHOW `name` (`current_isolation` is that of the open transaction,
    /// if any). Returns the canonical name and the value.
    pub fn show(
        &self,
        name: &str,
        current_isolation: Option<Isolation>,
        max_connections: usize,
    ) -> Result<(&'static str, String)> {
        let name = canonical_name(name)?;
        let v = match name {
            "application_name" => self.application_name.clone(),
            "client_encoding" | "server_encoding" => "UTF8".to_owned(),
            "DateStyle" => format!("ISO, {}", self.date_order),
            "deadlock_timeout" => format_ms(Some(self.deadlock_timeout)),
            "default_transaction_isolation" => isolation_name(self.default_isolation).to_owned(),
            "extra_float_digits" => self.extra_float_digits.to_string(),
            "integer_datetimes" | "is_superuser" | "standard_conforming_strings" => "on".to_owned(),
            "IntervalStyle" => "postgres".to_owned(),
            "lock_timeout" => format_ms(self.lock_timeout),
            "max_connections" => max_connections.to_string(),
            "search_path" => self.search_path.clone(),
            "server_version" => SERVER_VERSION.to_owned(),
            "statement_timeout" => format_ms(self.statement_timeout),
            "TimeZone" => "UTC".to_owned(),
            "transaction_isolation" => {
                isolation_name(current_isolation.unwrap_or(self.default_isolation)).to_owned()
            }
            _ => return Err(SqlError::internal("parameter without a value")),
        };
        Ok((name, v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_show_reset() {
        let d = Settings::new(None, Duration::from_secs(1));
        let mut s = d.clone();
        assert_eq!(
            s.set("LOCK_TIMEOUT", Some("1500"), &d).unwrap(),
            "lock_timeout"
        );
        assert_eq!(s.show("lock_timeout", None, 100).unwrap().1, "1500ms");
        s.set("lock_timeout", Some("2min"), &d).unwrap();
        assert_eq!(s.show("lock_timeout", None, 100).unwrap().1, "2min");
        s.set("lock_timeout", None, &d).unwrap();
        assert_eq!(s.show("lock_timeout", None, 100).unwrap().1, "0");
        s.set("datestyle", Some("ISO, DMY"), &d).unwrap();
        assert_eq!(
            s.show("DateStyle", None, 100).unwrap(),
            ("DateStyle", "ISO, DMY".into())
        );
        s.set("client_encoding", Some("utf-8"), &d).unwrap();
        s.set("timezone", Some("Etc/UTC"), &d).unwrap();
        s.set("default_transaction_isolation", Some("repeatable read"), &d)
            .unwrap();
        assert_eq!(
            s.show("transaction_isolation", None, 100).unwrap().1,
            "repeatable read"
        );
        assert_eq!(
            s.show("transaction_isolation", Some(Isolation::ReadCommitted), 100)
                .unwrap()
                .1,
            "read committed"
        );
        s.set("statement_timeout", Some("30s"), &d).unwrap();
        assert_eq!(s.statement_timeout, Some(Duration::from_secs(30)));
        assert_eq!(s.show("statement_timeout", None, 100).unwrap().1, "30s");
        s.set("statement_timeout", Some("0"), &d).unwrap();
        assert_eq!(s.statement_timeout, None);
        assert_eq!(format_ms(Some(Duration::from_secs(1))), "1s");
    }

    #[test]
    fn errors() {
        let d = Settings::new(None, Duration::from_secs(1));
        let mut s = d.clone();
        let c = |r: Result<&str>| r.unwrap_err().code;
        assert_eq!(c(s.set("nope", Some("1"), &d)), code::UNDEFINED_OBJECT);
        assert_eq!(
            c(s.set("client_encoding", Some("LATIN1"), &d)),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            c(s.set("TimeZone", Some("Asia/Seoul"), &d)),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            c(s.set("lock_timeout", Some("-1"), &d)),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            c(s.set("server_version", Some("1"), &d)),
            code::CANT_CHANGE_RUNTIME_PARAM
        );
        assert_eq!(
            c(s.set("deadlock_timeout", Some("5s"), &d)),
            code::CANT_CHANGE_RUNTIME_PARAM
        );
        assert_eq!(
            c(s.set("statement_timeout", Some("5x"), &d)),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            c(s.set("extra_float_digits", Some("4"), &d)),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(s, d);
    }
}
