//! Failpoints (DESIGN r25): named places where a test makes the process
//! stop, pause or wait, such as right after the fence check and before
//! the write.
//!
//! They are set from outside the process with the environment variable
//! `TIDEMARK_FAILPOINTS=name=action;name=action`, since integration tests
//! run the server as a separate process, or with [`set`] inside a test.
//! Actions: `abort`, `sleep:<ms>`, `wait:<path>` (blocks while that file
//! exists). Debug builds only: a release build has none of this code.

#[cfg(debug_assertions)]
mod imp {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::OnceLock;
    use std::time::Duration;

    use parking_lot::Mutex;

    /// What a failpoint does when it is reached.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Action {
        /// Ends the process as a crash would.
        Abort,
        /// Pauses the thread.
        Sleep(Duration),
        /// Blocks the thread while the file exists.
        Wait(PathBuf),
    }

    impl Action {
        /// Parses `abort`, `sleep:<ms>` or `wait:<path>`.
        pub fn parse(s: &str) -> Option<Self> {
            if s == "abort" {
                return Some(Self::Abort);
            }
            let (kind, arg) = s.split_once(':')?;
            match kind {
                "sleep" => Some(Self::Sleep(Duration::from_millis(arg.parse().ok()?))),
                "wait" if !arg.is_empty() => Some(Self::Wait(PathBuf::from(arg))),
                _ => None,
            }
        }
    }

    fn points() -> &'static Mutex<HashMap<String, Action>> {
        static POINTS: OnceLock<Mutex<HashMap<String, Action>>> = OnceLock::new();
        POINTS.get_or_init(|| {
            let mut m = HashMap::new();
            if let Ok(v) = std::env::var("TIDEMARK_FAILPOINTS") {
                for item in v.split(';').filter(|i| !i.trim().is_empty()) {
                    match item
                        .split_once('=')
                        .and_then(|(n, a)| Some((n.trim(), Action::parse(a.trim())?)))
                    {
                        Some((name, action)) => {
                            m.insert(name.to_owned(), action);
                        }
                        None => eprintln!("ignoring failpoint setting \"{item}\""),
                    }
                }
            }
            Mutex::new(m)
        })
    }

    /// Sets (or with `None` clears) the failpoint `name`.
    pub fn set(name: &str, action: Option<Action>) {
        let mut p = points().lock();
        match action {
            Some(a) => {
                p.insert(name.to_owned(), a);
            }
            None => {
                p.remove(name);
            }
        }
    }

    /// Does what the failpoint `name` is set to, if anything.
    pub fn hit(name: &str) {
        let Some(action) = points().lock().get(name).cloned() else {
            return;
        };
        match action {
            Action::Abort => {
                eprintln!("FATAL: failpoint {name}: abort");
                std::process::abort()
            }
            Action::Sleep(d) => std::thread::sleep(d),
            Action::Wait(path) => {
                while path.exists() {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }
}

#[cfg(debug_assertions)]
pub use imp::{Action, hit, set};

/// Does what the failpoint `name` is set to: nothing in a release build.
#[cfg(not(debug_assertions))]
#[inline(always)]
pub fn hit(_name: &str) {}

#[cfg(all(test, debug_assertions))]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn actions_parse() {
        assert_eq!(Action::parse("abort"), Some(Action::Abort));
        assert_eq!(
            Action::parse("sleep:250"),
            Some(Action::Sleep(Duration::from_millis(250)))
        );
        assert_eq!(
            Action::parse("wait:/tmp/x:y"),
            Some(Action::Wait("/tmp/x:y".into()))
        );
        for bad in ["", "sleep", "sleep:x", "wait:", "stop:1"] {
            assert_eq!(Action::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_failpoint_pauses_and_waits_for_a_file() {
        hit("failpoint-test-unset");

        set(
            "failpoint-test-sleep",
            Some(Action::Sleep(Duration::from_millis(50))),
        );
        let t = Instant::now();
        hit("failpoint-test-sleep");
        assert!(t.elapsed() >= Duration::from_millis(50));
        set("failpoint-test-sleep", None);
        let t = Instant::now();
        hit("failpoint-test-sleep");
        assert!(t.elapsed() < Duration::from_millis(50));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("hold");
        std::fs::write(&file, b"").unwrap();
        set("failpoint-test-wait", Some(Action::Wait(file.clone())));
        let h = std::thread::spawn(|| hit("failpoint-test-wait"));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!h.is_finished(), "blocked while the file exists");
        std::fs::remove_file(&file).unwrap();
        h.join().unwrap();
        set("failpoint-test-wait", None);
    }
}
