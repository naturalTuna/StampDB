//! Server log (DESIGN r15): one line per event on stderr,
//! `<timestamp> UTC <LEVEL> [<pid>] <message>`.

use std::io::Write;

use crate::sql::datum::format_timestamp;
use crate::stats::now_micros;

/// Writes one log line (`pid`: the session, if any).
pub fn log(level: &str, pid: Option<u32>, msg: &str) {
    let now = now_micros();
    let ts = format!(
        "{}.{:03}",
        format_timestamp(now - now.rem_euclid(1_000_000)),
        now.rem_euclid(1_000_000) / 1000
    );
    let who = pid.map_or_else(String::new, |p| format!(" [{p}]"));
    // A failed write to stderr has nowhere to be reported.
    let _ = writeln!(std::io::stderr().lock(), "{ts} UTC {level}{who} {msg}");
}
