//! `tidemark witness` as a process (DESIGN r25): it grants the first
//! writer its lease, keeps epoch and leader across a restart, and after
//! a restart honors only the leader's renewals for a lease and margin.
//! The nodes' side is the library's `WitnessClient`.
//!
//! Uses Cargo's target tmpdir rather than /tmp, which may be tmpfs.

use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use tidemark::cluster::{Heartbeat, Renewal, WitnessClient};
use tidemark::storage::page::Lsn;

const BIN: &str = env!("CARGO_BIN_EXE_tidemark");
const SECRET: &str = "witness-test-secret-0123456789";

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Proc {
    child: Child,
    log: PathBuf,
}

impl Proc {
    fn spawn(dir: &Path, port: u16, opts: &[&str]) -> Self {
        let log = dir.with_extension("log");
        let mut cmd = Command::new(BIN);
        cmd.args(["witness", "-D", dir.to_str().unwrap()])
            .args(["-c", &format!("port={port}")])
            .args(["-c", "listen_addresses=127.0.0.1"]);
        for o in opts {
            cmd.args(["-c", o]);
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let child = cmd.stderr(file).spawn().unwrap();
        let mut p = Self { child, log };
        let deadline = Instant::now() + Duration::from_secs(30);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            if let Some(status) = p.child.try_wait().unwrap() {
                panic!("witness exited with {status}: {}", p.log_text());
            }
            assert!(Instant::now() < deadline, "witness did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        p
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn terminate(mut self) {
        // SAFETY: kill(2) on our own child's pid.
        unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        let status = self.child.wait().unwrap();
        assert!(status.success(), "{status}: {}", self.log_text());
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn witness_process_grants_keeps_state_and_fails_over() {
    let dir = fresh_dir("witness_process");
    let _ = std::fs::remove_file(dir.with_extension("log"));
    let secret = dir.join("secret");
    std::fs::write(&secret, format!("{SECRET}\n")).unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    let port = free_port();
    let opts = ["secret_file=secret", "lease_time=1s", "lease_margin=200ms"];
    let client = || {
        WitnessClient::new(
            &format!("127.0.0.1:{port}"),
            SECRET.as_bytes().to_vec(),
            Duration::from_secs(5),
        )
    };

    let w = Proc::spawn(&dir, port, &opts);
    assert!(dir.join("witness.conf").exists());
    let mut a = client();
    let mut b = client();
    let sync = ["b".to_owned()];
    assert!(matches!(
        a.renew("a", 0, &sync).unwrap(),
        Renewal::Granted { epoch: 1, time, .. } if time == Duration::from_secs(1)
    ));
    assert_eq!(
        b.heartbeat("b", Lsn(100)).unwrap(),
        Heartbeat::Leader {
            epoch: 1,
            leader: "a".into()
        }
    );
    w.terminate();

    // Restarted: the leader is on record, and for a lease and its margin
    // nobody is promoted. The leader renews and names b again.
    let w = Proc::spawn(&dir, port, &opts);
    let started = Instant::now();
    assert!(w.log_text().contains("a leads epoch 1"), "{}", w.log_text());
    assert_eq!(
        b.heartbeat("b", Lsn(100))
            .unwrap_or_else(|_| b.heartbeat("b", Lsn(100)).unwrap()),
        Heartbeat::Leader {
            epoch: 1,
            leader: "a".into()
        }
    );
    assert!(matches!(
        a.renew("a", 1, &sync)
            .unwrap_or_else(|_| a.renew("a", 1, &sync).unwrap()),
        Renewal::Granted { epoch: 1, .. }
    ));
    let renewed = Instant::now();

    // The leader goes silent: b is promoted, no sooner than a lease and
    // the margin after the last renewal.
    loop {
        match b.heartbeat("b", Lsn(100)).unwrap() {
            Heartbeat::Leader { .. } => std::thread::sleep(Duration::from_millis(50)),
            Heartbeat::Promote { epoch, .. } => {
                assert_eq!(epoch, 2);
                break;
            }
        }
        assert!(started.elapsed() < Duration::from_secs(30), "no promotion");
    }
    // `renewed` was taken after the grant; allow for that gap.
    assert!(renewed.elapsed() >= Duration::from_millis(1100));
    assert_eq!(
        a.renew("a", 1, &[]).unwrap(),
        Renewal::NotLeader {
            epoch: 2,
            leader: "b".into()
        }
    );
    let state = std::fs::read_to_string(dir.join("witness.state")).unwrap();
    assert!(state.contains("epoch 2\nleader b\n"), "{state}");
    assert!(w.log_text().contains("promoting b"), "{}", w.log_text());
    w.terminate();

    // Without a secret file the witness does not start.
    let out = Command::new(BIN)
        .args(["witness", "-D", dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("requires secret_file"));
}
