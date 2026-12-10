//! WAL streaming from the `tidemark` binary (DESIGN r19): a server with
//! max_wal_senders > 0 accepts an authenticated standby on the replication
//! port, streams its WAL as stored, and at shutdown sends the rest
//! (including the shutdown checkpoint) before saying goodbye.
//!
//! The standby side here is a minimal client built on the library's
//! protocol and authentication. Uses Cargo's target tmpdir rather than
//! /tmp, which may be tmpfs.

use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use tidemark::replication::auth;
use tidemark::replication::protocol::{Msg, ProtoError, read_msg, write_msg};
use tidemark::storage::backend::FileKey;
use tidemark::storage::page::Lsn;
use tidemark::wal::log::DEFAULT_SEGMENT_SIZE;

const BIN: &str = env!("CARGO_BIN_EXE_tidemark");
const SECRET: &str = "a-shared-secret-of-some-length";

fn p(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn initdb(data: &Path) {
    let out = Command::new(BIN)
        .args(["initdb", "-U", "tester", "-D", p(data)])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
}

fn write_secret(path: &Path, mode: u32) {
    std::fs::write(path, format!("{SECRET}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn spawn(data: &Path, secret: &Path, repl_port: u16) -> Child {
    Command::new(BIN)
        .args(["server", "-D", p(data)])
        .args(["-c", &format!("port={}", free_port())])
        .args(["-c", "listen_addresses=127.0.0.1"])
        .args(["-c", "max_wal_senders=2"])
        .args(["-c", &format!("replication_port={repl_port}")])
        .args(["-c", &format!("replication_secret_file={}", p(secret))])
        .stderr(std::fs::File::create(data.with_extension("log")).unwrap())
        .spawn()
        .unwrap()
}

fn log_text(data: &Path) -> String {
    std::fs::read_to_string(data.with_extension("log")).unwrap_or_default()
}

/// The stored WAL bytes in `[from, upto)` of timeline 1.
fn stored(data: &Path, from: Lsn, upto: Lsn) -> Vec<u8> {
    let mut v = Vec::new();
    let mut at = from.0;
    while at < upto.0 {
        let segno = at / DEFAULT_SEGMENT_SIZE;
        let file = data.join("wal").join(FileKey::wal_name(1, segno));
        let bytes = std::fs::read(&file).unwrap();
        let off = (at % DEFAULT_SEGMENT_SIZE) as usize;
        let end = (upto.0 - segno * DEFAULT_SEGMENT_SIZE).min(DEFAULT_SEGMENT_SIZE) as usize;
        v.extend_from_slice(&bytes[off..end]);
        at = (segno + 1) * DEFAULT_SEGMENT_SIZE;
    }
    v
}

#[test]
fn a_standby_receives_the_wal_up_to_the_shutdown() {
    let tmp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = tmp.path().join("primary");
    initdb(&data);
    let secret = tmp.path().join("repl.secret");
    write_secret(&secret, 0o600);
    let repl_port = free_port();
    let mut child = spawn(&data, &secret, repl_port);

    // Connect once the replication port is up.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut s = loop {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", repl_port)) {
            break s;
        }
        if let Some(st) = child.try_wait().unwrap() {
            panic!("server exited with {st}: {}", log_text(&data));
        }
        assert!(Instant::now() < deadline, "no replication listener");
        std::thread::sleep(Duration::from_millis(50));
    };
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();

    // A wrong secret is refused; the right one is accepted.
    let mut bad = TcpStream::connect(("127.0.0.1", repl_port)).unwrap();
    bad.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    assert!(matches!(
        auth::connect(&mut bad, b"not-the-secret-at-all"),
        Err(ProtoError::Remote(_))
    ));
    auth::connect(&mut s, SECRET.as_bytes()).unwrap();
    let from = Lsn(32);
    write_msg(
        &mut s,
        &Msg::Start {
            timeline: 1,
            lsn: from,
            name: "it".into(),
        },
    )
    .unwrap();

    // Receive until some WAL has come, then ask the server to stop.
    let mut got = Vec::new();
    let mut end = from;
    let mut stopped = false;
    let goodbye = loop {
        match read_msg(&mut s).unwrap() {
            Msg::Wal { start, data } => {
                assert_eq!(start, end, "contiguous");
                end = Lsn(end.0 + data.len() as u64);
                got.extend_from_slice(&data);
            }
            Msg::Keepalive { .. } => {}
            Msg::Error { message } => break message,
            other => panic!("unexpected {other:?}"),
        }
        write_msg(
            &mut s,
            &Msg::Feedback {
                flushed: end,
                replayed: end,
                xmin: tidemark::txn::Xid::INVALID,
            },
        )
        .unwrap();
        if !stopped && end > from {
            stopped = true;
            let pid = child.id().to_string();
            assert!(
                Command::new("kill")
                    .args(["-TERM", &pid])
                    .status()
                    .unwrap()
                    .success()
            );
        }
    };
    assert!(goodbye.contains("shutting down"), "{goodbye}");
    assert!(child.wait().unwrap().success(), "{}", log_text(&data));

    // Everything the primary stored, up to its shutdown checkpoint.
    assert_eq!(got, stored(&data, from, end));
    let log = log_text(&data);
    assert!(log.contains("standby \"it\""), "{log}");
    assert!(!log.contains("had not flushed"), "{log}");
}

#[test]
fn a_readable_secret_file_stops_the_server() {
    let tmp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = tmp.path().join("primary");
    initdb(&data);
    let secret = tmp.path().join("repl.secret");
    write_secret(&secret, 0o644);
    let st = spawn(&data, &secret, free_port()).wait().unwrap();
    assert!(!st.success());
    assert!(log_text(&data).contains("chmod 600"), "{}", log_text(&data));
}
