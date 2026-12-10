//! A primary and a standby as two `tidemark server` processes (DESIGN r19,
//! r20): the standby is made with `tidemark restore --standby` from a base
//! backup, refuses clients, streams and replays the primary's WAL across
//! restarts of either side, and keeps up to the primary's shutdown
//! checkpoint. Its contents are checked on a copy whose recovery request is
//! cleared, started as an ordinary server.
//!
//! Uses Cargo's target tmpdir rather than /tmp, which may be tmpfs.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::Startup;
use pgwire::messages::{
    DecodeContext, PgWireBackendMessage as B, PgWireFrontendMessage as F, ProtocolVersion,
};
use tidemark::storage::backend::{FenceToken, FixedFence};
use tidemark::storage::local::LocalDirBackend;
use tidemark::wal::control::RecoveryTarget;
use tidemark::wal::{ControlData, ControlFile};

const BIN: &str = env!("CARGO_BIN_EXE_tidemark");

fn tidemark(args: &[&str]) -> Output {
    Command::new(BIN).args(args).output().unwrap()
}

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

fn control(data: &Path) -> (ControlFile, ControlData) {
    let be = Arc::new(LocalDirBackend::open(data).unwrap());
    ControlFile::open(be, Arc::new(FixedFence(FenceToken::new(1)))).unwrap()
}

/// A running `tidemark server`; its stderr is appended to `<data>.log`.
struct Server {
    child: Child,
    port: u16,
    log: PathBuf,
}

impl Server {
    fn spawn(data: &Path, port: u16, opts: &[String]) -> Self {
        let log = data.with_extension("log");
        let mut cmd = Command::new(BIN);
        cmd.args(["server", "-D", p(data)])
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
        let mut s = Self { child, port, log };
        let deadline = Instant::now() + Duration::from_secs(30);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            if let Some(status) = s.child.try_wait().unwrap() {
                panic!("server exited with {status}: {}", s.log_text());
            }
            assert!(Instant::now() < deadline, "server did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        s
    }

    /// A reader node on the data directory of a running writer, with its
    /// own settings file; its stderr goes to `<data>.reader.log`.
    fn spawn_reader(data: &Path, config: &Path, port: u16) -> Self {
        let log = data.with_extension("reader.log");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let child = Command::new(BIN)
            .args(["server", "-D", p(data), "--role", "reader"])
            .args(["--config", p(config)])
            .stderr(file)
            .spawn()
            .unwrap();
        let mut s = Self { child, port, log };
        let deadline = Instant::now() + Duration::from_secs(30);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            if let Some(status) = s.child.try_wait().unwrap() {
                panic!("reader exited with {status}: {}", s.log_text());
            }
            assert!(Instant::now() < deadline, "reader did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        s
    }

    fn client(&self) -> Client {
        Client::connect(self.port)
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Waits until the log contains `text`.
    fn wait_log(&mut self, text: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.log_text().contains(text) {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("server exited with {status}: {}", self.log_text());
            }
            assert!(
                Instant::now() < deadline,
                "no \"{text}\": {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Waits until the log contains `text` after the last `after` (the log
    /// file is appended to across the runs of a data directory).
    fn wait_log_after(&mut self, after: &str, text: &str) {
        let found = |log: &str| log.rfind(after).is_some_and(|i| log[i..].contains(text));
        let deadline = Instant::now() + Duration::from_secs(60);
        while !found(&self.log_text()) {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("server exited with {status}: {}", self.log_text());
            }
            assert!(
                Instant::now() < deadline,
                "no \"{text}\" after \"{after}\": {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// SIGKILL: the server gets no chance to write anything.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// SIGTERM, then waits for a clean exit; returns the server log.
    fn stop(mut self) -> String {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        assert!(self.child.wait().unwrap().success(), "{}", self.log_text());
        self.log_text()
    }
}

impl Drop for Server {
    /// Does not leave a server behind when an assertion fails.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A minimal simple-query client.
struct Client {
    s: TcpStream,
    buf: BytesMut,
    ctx: DecodeContext,
}

impl Client {
    fn start(port: u16) -> Self {
        let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let mut ctx = DecodeContext::default();
        ctx.protocol_version = ProtocolVersion::PROTOCOL3_0;
        let mut c = Client {
            s,
            buf: BytesMut::new(),
            ctx,
        };
        let mut st = Startup::new();
        st.protocol_number_major = 3;
        st.protocol_number_minor = 0;
        st.parameters = BTreeMap::from([("user".into(), "tester".into())]);
        c.send(F::Startup(st));
        c
    }

    fn connect(port: u16) -> Self {
        let mut c = Self::start(port);
        c.until_ready().unwrap();
        c
    }

    /// The SQLSTATE and message of a refused connection.
    fn refused(port: u16) -> (String, String) {
        let mut c = Self::start(port);
        loop {
            match c.recv() {
                B::ErrorResponse(e) => return error_fields(&e.fields),
                B::ReadyForQuery(_) => panic!("connection accepted"),
                _ => {}
            }
        }
    }

    fn send(&mut self, m: F) {
        let mut b = BytesMut::new();
        m.encode(&mut b).unwrap();
        self.s.write_all(&b).unwrap();
    }

    fn recv(&mut self) -> B {
        loop {
            if let Some(m) = B::decode(&mut self.buf, &self.ctx).unwrap() {
                return m;
            }
            let mut chunk = [0u8; 4096];
            let n = self.s.read(&mut chunk).unwrap();
            assert!(n > 0, "connection closed");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// Rows of the last statement up to ReadyForQuery, or the first
    /// error's SQLSTATE and message.
    fn until_ready(&mut self) -> Result<Vec<Vec<String>>, (String, String)> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            match self.recv() {
                B::ReadyForQuery(_) => break,
                B::RowDescription(_) => rows.clear(),
                B::DataRow(d) => rows.push(fields(&d.data)),
                B::ErrorResponse(e) => {
                    error.get_or_insert(error_fields(&e.fields));
                }
                _ => {}
            }
        }
        error.map_or(Ok(rows), Err)
    }

    fn query(&mut self, sql: &str) -> Vec<Vec<String>> {
        self.send(F::Query(Query::new(sql.into())));
        self.until_ready()
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    }

    fn one(&mut self, sql: &str) -> String {
        self.query(sql)[0][0].clone()
    }
}

fn error_fields(fields: &[(u8, String)]) -> (String, String) {
    let f = |k: u8| {
        fields
            .iter()
            .find(|(c, _)| *c == k)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };
    (f(b'C'), format!("{} / {}", f(b'M'), f(b'D')))
}

fn fields(data: &BytesMut) -> Vec<String> {
    let mut out = Vec::new();
    let mut d = &data[..];
    while d.len() >= 4 {
        let len = i32::from_be_bytes(d[..4].try_into().unwrap());
        d = &d[4..];
        if len < 0 {
            out.push("NULL".into());
            continue;
        }
        let (v, rest) = d.split_at(len as usize);
        out.push(String::from_utf8(v.to_vec()).unwrap());
        d = rest;
    }
    out
}

fn insert(c: &mut Client, ids: std::ops::Range<i32>) {
    let values: Vec<String> = ids.map(|i| format!("({i}, 'row {i}')")).collect();
    c.query(&format!("INSERT INTO t VALUES {}", values.join(", ")));
}

/// Waits until the standby of the primary behind `c` has replayed all of
/// the primary's WAL. The standby reports its replay position when it
/// answers a message, so an idle primary learns it with the next keepalive
/// (half of wal_sender_timeout).
fn wait_caught_up(c: &mut Client) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let r = c.query("SELECT replay_lsn = pg_current_wal_lsn() FROM pg_stat_replication");
        if r.first().is_some_and(|row| row[0] == "t") {
            return;
        }
        assert!(Instant::now() < deadline, "standby did not catch up: {r:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_standby_replays_the_primary_across_restarts() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (data, bk, sb) = (dir("primary"), dir("bk"), dir("standby"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (pport, rport, sport) = (free_port(), free_port(), free_port());
    let primary_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
        format!("backup_directory={}", p(&bk)),
    ];
    let standby_opts = vec![
        format!("primary_address=127.0.0.1:{rport}"),
        format!("replication_secret_file={}", p(&secret)),
        "cluster_name=s1".to_owned(),
        "wal_retrieve_retry_interval=100ms".to_owned(),
        // A restartpoint at each replayed checkpoint.
        "checkpoint_timeout=1s".to_owned(),
    ];

    // Rows 0..100 before the base backup, 100..200 after it but before the
    // standby exists (the standby gets them by streaming from the backup's
    // start, which the primary still has).
    let primary = Server::spawn(&data, pport, &primary_opts);
    let mut c = primary.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    insert(&mut c, 100..200);
    let o = tidemark(&[
        "restore",
        "-B",
        p(&bk.join("b1")),
        "-D",
        p(&sb),
        "--standby",
    ]);
    assert!(o.status.success(), "{o:?}");
    assert!(String::from_utf8_lossy(&o.stdout).contains("standby created"));

    // The standby streams, reaches consistency, and refuses clients.
    let mut standby = Server::spawn(&sb, sport, &standby_opts);
    standby.wait_log("consistent recovery state reached");
    let (code, msg) = Client::refused(sport);
    assert_eq!(code, "57P03");
    assert_eq!(
        msg,
        "the database system is not accepting connections / Hot standby mode is disabled."
    );

    // A restart of the standby resumes from its local WAL.
    insert(&mut c, 200..300);
    c.query("UPDATE t SET v = 'changed' WHERE id = 5");
    c.query("DELETE FROM t WHERE id >= 290");
    standby.stop();
    insert(&mut c, 300..400);
    let mut standby = Server::spawn(&sb, sport, &standby_opts);
    standby.wait_log("consistent recovery state reached");

    // A restart of the primary: the standby reconnects and keeps going.
    insert(&mut c, 400..500);
    drop(c);
    primary.stop();
    let primary = Server::spawn(&data, pport, &primary_opts);
    let mut c = primary.client();
    c.query("CREATE TABLE u (k int)");
    c.query("INSERT INTO u VALUES (1), (2), (3)");
    insert(&mut c, 500..600);

    // pg_stat_replication shows the standby catching up to the primary.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let rows = c.query(
            "SELECT application_name, client_addr, state, sync_state, \
             replay_lsn = pg_current_wal_lsn(), flush_lsn = write_lsn \
             FROM pg_stat_replication",
        );
        let row = rows.first().cloned().unwrap_or_default();
        if rows.len() == 1 && row.get(4).map(String::as_str) == Some("t") {
            assert_eq!(row, ["s1", "127.0.0.1", "streaming", "sync", "t", "t"]);
            break;
        }
        assert!(Instant::now() < deadline, "{rows:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(c);
    let plog = primary.stop();
    assert!(!plog.contains("had not flushed"), "{plog}");

    // The standby replays up to the primary's shutdown checkpoint and makes
    // a restartpoint there.
    let last = control(&data).1.checkpoint;
    let deadline = Instant::now() + Duration::from_secs(60);
    while control(&sb).1.checkpoint != last {
        assert!(
            Instant::now() < deadline,
            "standby did not reach {last}: {}",
            standby.log_text()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let slog = standby.stop();
    assert!(plog.contains("standby \"s1\""), "{plog}");
    assert!(!slog.contains("standby replay failed"), "{slog}");

    // A copy without the recovery request starts as an ordinary server
    // with the primary's contents.
    let copy = dir("copy");
    assert!(
        Command::new("cp")
            .args(["-a", p(&sb), p(&copy)])
            .status()
            .unwrap()
            .success()
    );
    {
        let (mut cf, mut d) = control(&copy);
        assert!(d.recovery.is_some());
        d.recovery = None;
        d.backup_end = tidemark::storage::page::Lsn::INVALID;
        cf.write(&d);
    }
    let s = Server::spawn(&copy, free_port(), &[]);
    let mut c = s.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "590");
    assert_eq!(c.one("SELECT min(id) FROM t"), "0");
    assert_eq!(c.one("SELECT max(id) FROM t"), "599");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 5"), "changed");
    assert_eq!(
        c.one("SELECT count(*) FROM t WHERE id BETWEEN 290 AND 299"),
        "0"
    );
    assert_eq!(c.one("SELECT sum(k) FROM u"), "6");
    // Writable, with the unique index replayed as well.
    c.query("INSERT INTO t VALUES (1000, 'new')");
    c.send(F::Query(Query::new(
        "INSERT INTO t VALUES (7, 'dup')".into(),
    )));
    assert_eq!(c.until_ready().unwrap_err().0, "23505");
    drop(c);
    s.stop();
}

/// `tidemark promote` turns the running standby into a primary on a new
/// timeline, in the same process (DESIGN r22).
#[test]
fn promote_makes_the_standby_a_primary() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (data, bk, sb) = (dir("primary"), dir("bk"), dir("standby"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (pport, rport, sport) = (free_port(), free_port(), free_port());
    let primary_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
        format!("backup_directory={}", p(&bk)),
    ];
    let standby_opts = vec![
        format!("primary_address=127.0.0.1:{rport}"),
        format!("replication_secret_file={}", p(&secret)),
        "wal_retrieve_retry_interval=100ms".to_owned(),
    ];
    let primary = Server::spawn(&data, pport, &primary_opts);
    let mut c = primary.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    let o = tidemark(&[
        "restore",
        "-B",
        p(&bk.join("b1")),
        "-D",
        p(&sb),
        "--standby",
    ]);
    assert!(o.status.success(), "{o:?}");

    // Only a standby can be promoted.
    let o = tidemark(&["promote", "-D", p(&data)]);
    assert!(!o.status.success());
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("is not a standby"),
        "{o:?}"
    );
    assert!(!data.join("promote").exists());

    // A promote file left from before the start is ignored.
    std::fs::write(sb.join("promote"), b"").unwrap();
    let mut standby = Server::spawn(&sb, sport, &standby_opts);
    standby.wait_log("consistent recovery state reached");
    assert!(!sb.join("promote").exists());
    insert(&mut c, 100..300);
    c.query("UPDATE t SET v = 'changed' WHERE id = 5");
    drop(c);
    // A clean shutdown waits for the standby to have everything.
    let plog = primary.stop();
    assert!(!plog.contains("had not flushed"), "{plog}");
    assert_eq!(Client::refused(sport).0, "57P03");

    let o = tidemark(&["promote", "-D", p(&sb)]);
    assert!(o.status.success(), "{o:?}\n{}", standby.log_text());
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("continues on timeline 2"),
        "{o:?}"
    );
    let d = control(&sb).1;
    assert_eq!((d.timeline, d.recovery), (2, None));
    assert!(!sb.join("promote").exists());
    standby.wait_log("ready to accept connections");
    let log = standby.log_text();
    assert!(log.contains("received promote request"), "{log}");
    assert!(log.contains("new timeline 2"), "{log}");

    // The same process now serves clients, with the old primary's rows.
    let mut c = standby.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "300");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 5"), "changed");
    insert(&mut c, 300..400);
    drop(c);
    // It is not a standby any more.
    let o = tidemark(&["promote", "-D", p(&sb)]);
    assert!(!o.status.success());

    // It restarts as a primary on the new timeline.
    standby.stop();
    let promoted = Server::spawn(&sb, sport, &standby_opts);
    let mut c = promoted.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "400");
    assert_eq!(control(&sb).1.timeline, 2);
    drop(c);
    promoted.stop();
}

/// A second standby follows the promoted one onto its timeline: the new
/// primary sends its history, and the standby switches and starts again
/// in the same process (DESIGN r22).
#[test]
fn a_standby_follows_the_promoted_standby() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (data, bk, sb1, sb2) = (dir("primary"), dir("bk"), dir("standby1"), dir("standby2"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (pport, rport) = (free_port(), free_port());
    let (port1, rport1, port2) = (free_port(), free_port(), free_port());
    let primary_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
        format!("backup_directory={}", p(&bk)),
    ];
    // The first standby streams from the primary and, once promoted,
    // serves standbys itself. The second one only ever knows the first:
    // it stays at the backup's end until that is promoted.
    let opts1 = vec![
        format!("primary_address=127.0.0.1:{rport}"),
        format!("replication_secret_file={}", p(&secret)),
        "wal_retrieve_retry_interval=100ms".to_owned(),
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport1}"),
    ];
    let opts2 = vec![
        format!("primary_address=127.0.0.1:{rport1}"),
        format!("replication_secret_file={}", p(&secret)),
        "wal_retrieve_retry_interval=100ms".to_owned(),
    ];
    let primary = Server::spawn(&data, pport, &primary_opts);
    let mut c = primary.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    for sb in [&sb1, &sb2] {
        let o = tidemark(&["restore", "-B", p(&bk.join("b1")), "-D", p(sb), "--standby"]);
        assert!(o.status.success(), "{o:?}");
    }
    let mut s1 = Server::spawn(&sb1, port1, &opts1);
    let mut s2 = Server::spawn(&sb2, port2, &opts2);
    s1.wait_log("consistent recovery state reached");
    s2.wait_log("consistent recovery state reached");
    insert(&mut c, 100..300);
    drop(c);
    let plog = primary.stop();
    assert!(!plog.contains("had not flushed"), "{plog}");

    let o = tidemark(&["promote", "-D", p(&sb1)]);
    assert!(o.status.success(), "{o:?}\n{}", s1.log_text());
    s1.wait_log("ready to accept connections");
    let mut c = s1.client();
    insert(&mut c, 300..400);

    // The second standby was on timeline 1, behind the switch point.
    s2.wait_log("restarting standby mode on timeline 2");
    s2.wait_log("WAL receiver streaming from");
    let log = s2.log_text();
    assert!(
        log.contains("is on timeline 2; switching from timeline 1"),
        "{log}"
    );
    assert!(log.contains("standby follows timeline 2 (was 1)"), "{log}");
    assert_eq!(Client::refused(port2).0, "57P03");
    insert(&mut c, 400..500);
    c.query("UPDATE t SET v = 'changed' WHERE id = 450");
    drop(c);
    // A clean shutdown of the new primary waits for its standby.
    let log1 = s1.stop();
    assert!(
        log1.contains("was sent the history of timeline 2"),
        "{log1}"
    );
    assert!(!log1.contains("had not flushed"), "{log1}");
    let d = control(&sb2).1;
    assert_eq!(d.timeline, 2);
    assert!(d.recovery.is_some(), "still a standby");

    // It restarts as a standby on timeline 2, and promoted it has the
    // rows of both earlier primaries.
    s2.stop();
    let mut s2 = Server::spawn(&sb2, port2, &opts2);
    s2.wait_log("consistent recovery state reached");
    let o = tidemark(&["promote", "-D", p(&sb2)]);
    assert!(o.status.success(), "{o:?}\n{}", s2.log_text());
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("continues on timeline 3"),
        "{o:?}"
    );
    s2.wait_log("ready to accept connections");
    let mut c = s2.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "500");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 450"), "changed");
    drop(c);
    s2.stop();
}

/// A planned switchover and back (DESIGN r22): the primary shuts down
/// cleanly, the standby is promoted, and `tidemark make-standby` turns the
/// old primary into a standby that follows the new one onto its timeline,
/// without a new base backup.
#[test]
fn a_planned_switchover_makes_the_old_primary_a_standby() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (a, bk, b) = (dir("a"), dir("bk"), dir("b"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&a)])
            .status
            .success()
    );

    // Both nodes carry the settings of both roles: a standby ignores the
    // sender settings, a primary ignores primary_address.
    let (aport, arepl, bport, brepl) = (free_port(), free_port(), free_port(), free_port());
    let opts = |repl: u16, peer: u16| {
        vec![
            "max_wal_senders=2".to_owned(),
            format!("replication_port={repl}"),
            format!("primary_address=127.0.0.1:{peer}"),
            format!("replication_secret_file={}", p(&secret)),
            "wal_retrieve_retry_interval=100ms".to_owned(),
            format!("backup_directory={}", p(&bk)),
        ]
    };
    let (aopts, bopts) = (opts(arepl, brepl), opts(brepl, arepl));
    let make_standby = |d: &Path| {
        let o = tidemark(&["make-standby", "-D", p(d)]);
        (
            o.status.success(),
            String::from_utf8_lossy(&o.stderr).into_owned(),
        )
    };

    let na = Server::spawn(&a, aport, &aopts);
    let mut c = na.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    let o = tidemark(&["restore", "-B", p(&bk.join("b1")), "-D", p(&b), "--standby"]);
    assert!(o.status.success(), "{o:?}");
    let mut nb = Server::spawn(&b, bport, &bopts);
    nb.wait_log("consistent recovery state reached");

    // Neither a running primary nor a standby can be made a standby.
    let (ok, err) = make_standby(&a);
    assert!(!ok && err.contains("was not shut down cleanly"), "{err}");
    let (ok, err) = make_standby(&b);
    assert!(!ok && err.contains("is already a standby"), "{err}");
    assert_eq!(control(&a).1.recovery, None);

    // Switchover: stop A (which waits for B), promote B.
    insert(&mut c, 100..200);
    drop(c);
    let log = na.stop();
    assert!(!log.contains("had not flushed"), "{log}");
    let o = tidemark(&["promote", "-D", p(&b)]);
    assert!(o.status.success(), "{o:?}\n{}", nb.log_text());
    nb.wait_log("ready to accept connections");
    let mut c = nb.client();
    insert(&mut c, 200..300);

    // The old primary comes back as a standby of B.
    let o = tidemark(&["make-standby", "-D", p(&a)]);
    assert!(o.status.success(), "{o:?}");
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("is now a standby"),
        "{o:?}"
    );
    let d = control(&a).1;
    assert_eq!(d.timeline, 1);
    assert_eq!(
        d.recovery.map(|r| (r.target, r.archive, r.timeline)),
        Some((RecoveryTarget::Standby, None, None))
    );
    let (ok, err) = make_standby(&a);
    assert!(!ok && err.contains("is already a standby"), "{err}");
    let mut na = Server::spawn(&a, aport, &aopts);
    na.wait_log_after(
        "restarting standby mode on timeline 2",
        "WAL receiver streaming from",
    );
    assert_eq!(Client::refused(aport).0, "57P03");
    insert(&mut c, 300..400);
    c.query("UPDATE t SET v = 'changed' WHERE id = 150");
    drop(c);

    // And back: stop B (which waits for A), promote A, make B a standby.
    let log = nb.stop();
    assert!(!log.contains("had not flushed"), "{log}");
    assert_eq!(control(&a).1.timeline, 2);
    let o = tidemark(&["promote", "-D", p(&a)]);
    assert!(o.status.success(), "{o:?}\n{}", na.log_text());
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("continues on timeline 3"),
        "{o:?}"
    );
    na.wait_log_after("new timeline 3", "ready to accept connections");
    let mut c = na.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "400");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 150"), "changed");
    insert(&mut c, 400..500);

    assert!(make_standby(&b).0);
    let mut nb = Server::spawn(&b, bport, &bopts);
    // B must be streaming again before A stops: a primary's shutdown only
    // waits for the standbys that are connected.
    nb.wait_log_after(
        "restarting standby mode on timeline 3",
        "WAL receiver streaming from",
    );
    insert(&mut c, 500..600);
    drop(c);
    let log = na.stop();
    assert!(!log.contains("had not flushed"), "{log}");
    assert_eq!(control(&b).1.timeline, 3);
    let o = tidemark(&["promote", "-D", p(&b)]);
    assert!(o.status.success(), "{o:?}\n{}", nb.log_text());
    nb.wait_log_after("new timeline 4", "ready to accept connections");
    let mut c = nb.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "600");
    drop(c);
    nb.stop();
}

/// An unplanned failover (DESIGN r22): the primary is killed, the standby
/// is promoted with what it has. The old primary cannot become a standby
/// (nothing rewinds WAL the new primary may not have), so it is made again
/// from a base backup of the new primary, on the new timeline.
#[test]
fn a_standby_is_promoted_after_the_primary_is_killed() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (a, bk, b, a2) = (dir("a"), dir("bk"), dir("b"), dir("a2"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&a)])
            .status
            .success()
    );

    let (aport, arepl, bport, brepl) = (free_port(), free_port(), free_port(), free_port());
    let opts = |repl: u16, peer: u16| {
        vec![
            "max_wal_senders=2".to_owned(),
            format!("replication_port={repl}"),
            format!("primary_address=127.0.0.1:{peer}"),
            format!("replication_secret_file={}", p(&secret)),
            "wal_retrieve_retry_interval=100ms".to_owned(),
            // A keepalive every second.
            "wal_sender_timeout=2s".to_owned(),
            format!("backup_directory={}", p(&bk)),
        ]
    };
    let (aopts, bopts) = (opts(arepl, brepl), opts(brepl, arepl));

    let na = Server::spawn(&a, aport, &aopts);
    let mut c = na.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    let o = tidemark(&["restore", "-B", p(&bk.join("b1")), "-D", p(&b), "--standby"]);
    assert!(o.status.success(), "{o:?}");
    let mut nb = Server::spawn(&b, bport, &bopts);
    nb.wait_log("consistent recovery state reached");
    insert(&mut c, 100..300);
    c.query("UPDATE t SET v = 'changed' WHERE id = 250");
    // Replication is asynchronous: only what the standby already has
    // survives the failover, so the test waits for it.
    wait_caught_up(&mut c);
    drop(c);
    na.kill();

    let o = tidemark(&["promote", "-D", p(&b)]);
    assert!(o.status.success(), "{o:?}\n{}", nb.log_text());
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("continues on timeline 2"),
        "{o:?}"
    );
    nb.wait_log("ready to accept connections");
    let mut c = nb.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "300");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 250"), "changed");
    insert(&mut c, 300..400);

    // The killed primary is refused as a standby.
    let o = tidemark(&["make-standby", "-D", p(&a)]);
    assert!(!o.status.success());
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("was not shut down cleanly"),
        "{o:?}"
    );
    assert_eq!(control(&a).1.recovery, None);

    // A new standby from a base backup taken on timeline 2.
    c.query("SELECT label FROM tidemark_base_backup('b2')");
    assert!(bk.join("b2").join("wal").join("00000002.history").is_file());
    let o = tidemark(&[
        "restore",
        "-B",
        p(&bk.join("b2")),
        "-D",
        p(&a2),
        "--standby",
    ]);
    assert!(o.status.success(), "{o:?}");
    let mut na = Server::spawn(&a2, aport, &aopts);
    na.wait_log("consistent recovery state reached");
    insert(&mut c, 400..500);
    wait_caught_up(&mut c);
    drop(c);
    let log = nb.stop();
    assert!(!log.contains("had not flushed"), "{log}");
    assert_eq!(control(&a2).1.timeline, 2);
    let o = tidemark(&["promote", "-D", p(&a2)]);
    assert!(o.status.success(), "{o:?}\n{}", na.log_text());
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("continues on timeline 3"),
        "{o:?}"
    );
    na.wait_log("ready to accept connections");
    let mut c = na.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "500");
    drop(c);
    na.stop();
}

/// Point-in-time recovery across a promotion (DESIGN r22): both nodes
/// archive into one directory, and a base backup taken on timeline 1 is
/// recovered through the history into timeline 2, to its end or to a
/// target on it, or kept on timeline 1.
#[test]
fn recovery_from_the_archive_crosses_a_promotion() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (a, bk, b, arch) = (dir("a"), dir("bk"), dir("b"), dir("arch"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::create_dir(&arch).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&a)])
            .status
            .success()
    );

    let (aport, arepl, bport) = (free_port(), free_port(), free_port());
    let common = vec![
        format!("replication_secret_file={}", p(&secret)),
        "archive_mode=on".to_owned(),
        format!("archive_dir={}", p(&arch)),
    ];
    let mut aopts = common.clone();
    aopts.extend([
        "max_wal_senders=2".to_owned(),
        format!("replication_port={arepl}"),
        format!("backup_directory={}", p(&bk)),
    ]);
    let mut bopts = common;
    bopts.extend([
        format!("primary_address=127.0.0.1:{arepl}"),
        "wal_retrieve_retry_interval=100ms".to_owned(),
    ]);

    // Timeline 1: rows 0..100, the backup, 100..200.
    let na = Server::spawn(&a, aport, &aopts);
    let mut c = na.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    let backup = bk.join("b1");
    let o = tidemark(&[
        "restore",
        "-B",
        p(&backup),
        "-D",
        p(&b),
        "--archive",
        p(&arch),
        "--standby",
    ]);
    assert!(o.status.success(), "{o:?}");
    let mut nb = Server::spawn(&b, bport, &bopts);
    nb.wait_log("consistent recovery state reached");
    insert(&mut c, 100..200);
    drop(c);
    let log = na.stop();
    assert!(!log.contains("had not flushed"), "{log}");

    // Timeline 2 on the promoted standby: 200..300, the target, 300..400.
    let o = tidemark(&["promote", "-D", p(&b)]);
    assert!(o.status.success(), "{o:?}\n{}", nb.log_text());
    nb.wait_log("ready to accept connections");
    let mut c = nb.client();
    insert(&mut c, 200..300);
    let target = c.one("SELECT pg_current_wal_lsn()");
    insert(&mut c, 300..400);
    drop(c);
    nb.stop();
    assert!(arch.join("00000002.history").is_file());

    let restored = |name: &str, extra: &[&str]| {
        let dest = dir(name);
        let mut args = vec!["restore", "-B", p(&backup), "-D", p(&dest), "--archive"];
        args.push(p(&arch));
        args.extend(extra);
        let o = tidemark(&args);
        assert!(o.status.success(), "{o:?}");
        let out = String::from_utf8_lossy(&o.stdout).into_owned();
        let s = Server::spawn(&dest, free_port(), &[]);
        let count = s.client().one("SELECT count(*) FROM t");
        s.stop();
        (out, count)
    };
    // By default the latest timeline, to its end.
    let (out, count) = restored("r1", &[]);
    assert_eq!(count, "400");
    assert!(out.contains("continues on timeline 3"), "{out}");
    // A target on timeline 2.
    let (out, count) = restored("r2", &["--target-lsn", &target]);
    assert_eq!(count, "300");
    assert!(out.contains(&format!("stopped at {target}")), "{out}");
    // Timeline 1 to its end: nothing the promoted standby wrote.
    let (out, count) = restored("r3", &["--target-timeline", "1"]);
    assert_eq!(count, "200");
    assert!(out.contains("continues on timeline 3"), "{out}");
}

/// Sends `sig` to the server process.
fn signal(s: &Server, sig: &str) {
    let pid = s.child.id().to_string();
    assert!(
        Command::new("kill")
            .args([sig, &pid])
            .status()
            .unwrap()
            .success()
    );
}

/// Whether the commit sent on `c` has not returned within `wait`.
fn still_waiting(c: &Client, wait: Duration) -> bool {
    c.s.set_read_timeout(Some(wait)).unwrap();
    let mut b = [0u8; 1];
    let r = c.s.peek(&mut b);
    c.s.set_read_timeout(None).unwrap();
    r.is_err()
}

/// Replication modes (DESIGN r24). sync: commits wait for the caught-up
/// standby's flush; a standby that stops answering (kill -STOP) is given
/// up on after sync_timeout and waited for again once it has caught up; a
/// standby that leaves degrades at once. sync_strict: commits wait until
/// a standby has them, invisible to others meanwhile, and a shutdown
/// releases them.
#[test]
fn commits_wait_for_the_standby_as_the_replication_mode_asks() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (data, bk, sb) = (dir("primary"), dir("bk"), dir("standby"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (pport, rport, sport) = (free_port(), free_port(), free_port());
    let mut primary_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
        format!("backup_directory={}", p(&bk)),
        "autovacuum=off".to_owned(),
        "sync_timeout=2s".to_owned(),
    ];
    let standby_opts = vec![
        format!("primary_address=127.0.0.1:{rport}"),
        format!("replication_secret_file={}", p(&secret)),
        "cluster_name=s1".to_owned(),
        "wal_retrieve_retry_interval=100ms".to_owned(),
    ];

    // sync is the default; without a standby commits do not wait.
    let mut primary = Server::spawn(&data, pport, &primary_opts);
    primary.wait_log("replication_mode is sync");
    let mut c = primary.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    c.query("SELECT label FROM tidemark_base_backup('b1')");
    let o = tidemark(&[
        "restore",
        "-B",
        p(&bk.join("b1")),
        "-D",
        p(&sb),
        "--standby",
    ]);
    assert!(o.status.success(), "{o:?}");
    let mut standby = Server::spawn(&sb, sport, &standby_opts);
    standby.wait_log("consistent recovery state reached");
    primary.wait_log("standby \"s1\" has caught up; commits wait for its flush");
    assert_eq!(c.one("SELECT sync_state FROM pg_stat_replication"), "sync");
    let fast = Instant::now();
    insert(&mut c, 100..110);
    assert!(fast.elapsed() < Duration::from_secs(1));

    // A standby that is connected but frozen: the commit gives up on it
    // after sync_timeout, and the next ones do not wait.
    signal(&standby, "-STOP");
    let slow = Instant::now();
    insert(&mut c, 110..120);
    assert!(slow.elapsed() >= Duration::from_millis(1900));
    primary.wait_log("within sync_timeout; replication is degraded to async");
    let fast = Instant::now();
    insert(&mut c, 120..130);
    assert!(fast.elapsed() < Duration::from_secs(1));
    assert_eq!(c.one("SELECT sync_state FROM pg_stat_replication"), "async");

    // It runs again, catches up, and commits wait for it again.
    signal(&standby, "-CONT");
    primary.wait_log_after("within sync_timeout", "standby \"s1\" has caught up");
    assert_eq!(c.one("SELECT sync_state FROM pg_stat_replication"), "sync");
    insert(&mut c, 130..140);

    // A standby that leaves degrades the mode at once.
    standby.stop();
    primary.wait_log("synchronous standby \"s1\" is gone; replication is degraded to async");
    let fast = Instant::now();
    insert(&mut c, 140..150);
    assert!(fast.elapsed() < Duration::from_secs(1));
    drop(c);
    primary.stop();

    // sync_strict needs WAL senders.
    let o = tidemark(&[
        "server",
        "-D",
        p(&data),
        "-c",
        "replication_mode=sync_strict",
    ]);
    assert!(!o.status.success());
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("sync_strict requires max_wal_senders > 0"),
        "{o:?}"
    );

    // sync_strict without a standby: the commit waits, and nobody sees it.
    primary_opts.push("replication_mode=sync_strict".to_owned());
    let mut primary = Server::spawn(&data, pport, &primary_opts);
    primary.wait_log("replication_mode is sync_strict");
    let mut c = primary.client();
    let mut other = primary.client();
    c.send(F::Query(Query::new(
        "INSERT INTO t VALUES (150, 'strict')".into(),
    )));
    // Longer than sync_timeout, which does not apply.
    assert!(still_waiting(&c, Duration::from_secs(3)));
    assert_eq!(other.one("SELECT count(*) FROM t"), "150");

    // The standby comes back and takes the commit record.
    let standby = Server::spawn(&sb, sport, &standby_opts);
    c.until_ready().unwrap();
    assert_eq!(other.one("SELECT count(*) FROM t"), "151");
    primary.wait_log_after("replication_mode is sync_strict", "has caught up");
    assert_eq!(c.one("SELECT sync_state FROM pg_stat_replication"), "sync");
    insert(&mut c, 151..160);

    // Without it commits wait again; a shutdown releases them, committed
    // locally.
    standby.stop();
    primary.wait_log("commits wait until a standby catches up");
    c.send(F::Query(Query::new(
        "INSERT INTO t VALUES (160, 'released')".into(),
    )));
    assert!(still_waiting(&c, Duration::from_secs(1)));
    let log = primary.stop();
    assert!(
        log.contains("canceling wait for synchronous replication"),
        "{log}"
    );
    primary_opts.pop();
    primary_opts.push("replication_mode=async".to_owned());
    let primary = Server::spawn(&data, pport, &primary_opts);
    let mut c = primary.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "161");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 160"), "released");
    insert(&mut c, 161..170);
    drop(c);
    primary.stop();
}

/// The reader's row in the writer's pg_stat_replication, once it has
/// taken in all of the writer's WAL.
fn wait_reader_caught_up(c: &mut Client) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let r = c.query(
            "SELECT application_name, state, sync_state, replay_lsn = pg_current_wal_lsn() \
             FROM pg_stat_replication",
        );
        if let Some(row) = r.first()
            && row[3] == "t"
        {
            return row.clone();
        }
        assert!(Instant::now() < deadline, "reader did not catch up: {r:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A writer and a reader node as two processes on one data directory
/// (DESIGN: shared storage, developed on one server): the reader attaches
/// to the writer, follows its WAL across a crash and restart of the
/// writer and a restart of its own, answers read-only sessions once it
/// has snapshots, and leaves the directory to the writer.
#[test]
fn a_reader_node_follows_the_writer_on_its_directory() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = t.path().join("shared");
    let secret = t.path().join("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (wport, rport, qport) = (free_port(), free_port(), free_port());
    let writer_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
        // Commits must not wait for a reader: it stores no WAL.
        "replication_mode=sync".to_owned(),
    ];
    // The reader's own settings: the directory's tidemark.conf is the
    // writer's.
    let conf = t.path().join("reader.conf");
    std::fs::write(
        &conf,
        format!(
            "port = {qport}\n\
             listen_addresses = '127.0.0.1'\n\
             primary_address = '127.0.0.1:{rport}'\n\
             replication_secret_file = '{}'\n\
             cluster_name = 'r1'\n\
             wal_retrieve_retry_interval = 100ms\n",
            p(&secret)
        ),
    )
    .unwrap();

    let writer = Server::spawn(&data, wport, &writer_opts);
    let mut c = writer.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..300);

    let mut reader = Server::spawn_reader(&data, &conf, qport);
    reader.wait_log("reader attached to the writer");
    // The writer logs its running transactions for the reader that has
    // attached: the reader has snapshots without waiting for the list
    // the writer logs every 15 s.
    let attached = Instant::now();
    reader.wait_log("reader has snapshots");
    assert!(attached.elapsed() < Duration::from_secs(5));
    let row = wait_reader_caught_up(&mut c);
    assert_eq!(row[..3], ["r1", "streaming", "async"]);
    // With only a reader attached, a sync writer commits without
    // waiting (degraded, no standby).
    insert(&mut c, 300..600);
    wait_reader_caught_up(&mut c);

    // Read-only sessions on the reader: the writer's commits, its open
    // transactions not, no writes.
    let mut rc = Client::connect(qport);
    assert_eq!(rc.one("SELECT count(*) FROM t"), "600");
    assert_eq!(rc.one("SELECT v FROM t WHERE id = 599"), "row 599");
    c.query("BEGIN");
    insert(&mut c, 2000..2010);
    c.query("UPDATE t SET v = 'changed' WHERE id = 599");
    wait_reader_caught_up(&mut c);
    assert_eq!(rc.one("SELECT count(*) FROM t"), "600");
    c.query("ROLLBACK");
    c.query("UPDATE t SET v = 'kept' WHERE id = 599");
    wait_reader_caught_up(&mut c);
    assert_eq!(rc.one("SELECT v FROM t WHERE id = 599"), "kept");
    assert_eq!(rc.one("SELECT count(*) FROM t"), "600");
    rc.send(F::Query(Query::new("DELETE FROM t".into())));
    let (code, msg) = rc.until_ready().unwrap_err();
    assert_eq!(code, "25006");
    assert!(
        msg.starts_with("cannot execute DELETE in a read-only transaction"),
        "{msg}"
    );

    // The writer is killed and recovers; the reader stays up and
    // attaches again.
    drop(c);
    writer.kill();
    let writer = Server::spawn(&data, wport, &writer_opts);
    let mut c = writer.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "600");
    insert(&mut c, 600..900);
    wait_reader_caught_up(&mut c);
    assert!(reader.child.try_wait().unwrap().is_none(), "reader is up");
    assert_eq!(rc.one("SELECT count(*) FROM t"), "900");
    drop(rc);

    // The reader restarts and starts over from the writer's checkpoint.
    let log = reader.stop();
    assert!(log.contains("reader node is shut down"), "{log}");
    insert(&mut c, 900..1000);
    let reader = Server::spawn_reader(&data, &conf, qport);
    wait_reader_caught_up(&mut c);

    // The writer shuts down cleanly with the reader attached, and the
    // directory is intact for its next start.
    drop(c);
    writer.stop();
    let writer = Server::spawn(&data, wport, &writer_opts);
    let mut c = writer.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "1000");
    wait_reader_caught_up(&mut c);
    let log = reader.stop();
    assert!(!log.contains("FATAL"), "{log}");
}

/// Snapshots of a reader against the writer's vacuum and DROP, two
/// processes: the xmin the reader reports keeps the rows an open
/// snapshot sees, and a statement on a table dropped under its snapshot
/// fails with a recovery conflict while the reader replays on.
#[test]
fn a_reader_snapshot_holds_vacuum_back_and_conflicts_with_a_drop() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = t.path().join("shared");
    let secret = t.path().join("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (wport, rport, qport) = (free_port(), free_port(), free_port());
    let writer_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
    ];
    let conf = t.path().join("reader.conf");
    std::fs::write(
        &conf,
        format!(
            "port = {qport}\n\
             listen_addresses = '127.0.0.1'\n\
             primary_address = '127.0.0.1:{rport}'\n\
             replication_secret_file = '{}'\n\
             cluster_name = 'r1'\n\
             wal_retrieve_retry_interval = 100ms\n",
            p(&secret)
        ),
    )
    .unwrap();

    let writer = Server::spawn(&data, wport, &writer_opts);
    let mut c = writer.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..300);
    let mut reader = Server::spawn_reader(&data, &conf, qport);
    reader.wait_log("reader has snapshots");
    wait_reader_caught_up(&mut c);

    // An open snapshot on the reader; its xmin reaches the writer with
    // the next report (every 10 ms).
    let mut rc = Client::connect(qport);
    rc.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(rc.one("SELECT count(*) FROM t"), "300");
    std::thread::sleep(Duration::from_millis(500));

    // The writer deletes and vacuums: the rows stay for the reader's
    // snapshot, also when found through the index.
    c.query("DELETE FROM t WHERE id < 100");
    c.query("VACUUM t");
    wait_reader_caught_up(&mut c);
    assert_eq!(rc.one("SELECT count(*) FROM t"), "300");
    assert_eq!(rc.one("SELECT v FROM t WHERE id = 42"), "row 42");
    rc.query("COMMIT");
    assert_eq!(rc.one("SELECT count(*) FROM t"), "200");
    // Released: the next vacuum removes them.
    std::thread::sleep(Duration::from_millis(500));
    c.query("VACUUM t");
    assert_eq!(
        c.one("SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 't'"),
        "0"
    );
    wait_reader_caught_up(&mut c);
    assert_eq!(rc.one("SELECT count(*) FROM t"), "200");

    // The table is dropped under a snapshot that has it: the statement
    // that reads it fails and can be tried again; replay did not stop.
    rc.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(rc.one("SELECT count(*) FROM t"), "200");
    c.query("DROP TABLE t");
    c.query("CREATE TABLE u (id int)");
    c.query("INSERT INTO u VALUES (1)");
    wait_reader_caught_up(&mut c);
    rc.send(F::Query(Query::new("SELECT count(*) FROM t".into())));
    let (code, msg) = rc.until_ready().unwrap_err();
    assert_eq!(code, "40001");
    assert!(
        msg.starts_with("canceling statement due to conflict with recovery"),
        "{msg}"
    );
    rc.query("ROLLBACK");
    rc.send(F::Query(Query::new("SELECT count(*) FROM t".into())));
    assert_eq!(rc.until_ready().unwrap_err().0, "42P01");
    assert_eq!(rc.one("SELECT count(*) FROM u"), "1");

    drop(rc);
    let log = reader.stop();
    assert!(!log.contains("FATAL"), "{log}");
}

/// The lag limit (DESIGN: flush constraint), two processes: a reader
/// frozen with SIGSTOP holds the writer's page writes back only for
/// reader_flush_timeout; the writer then excludes it and goes on. Woken
/// up, the reader attaches again and is consistent once it has replayed up to the writer's flushed position.
#[test]
fn a_frozen_reader_is_excluded_and_attaches_again() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = t.path().join("shared");
    let secret = t.path().join("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    let (wport, rport, qport) = (free_port(), free_port(), free_port());
    let writer_opts = vec![
        "max_wal_senders=2".to_owned(),
        format!("replication_port={rport}"),
        format!("replication_secret_file={}", p(&secret)),
        "reader_flush_timeout=500ms".to_owned(),
        // Checkpoints are the page writes that have to happen.
        "checkpoint_timeout=1s".to_owned(),
    ];
    let conf = t.path().join("reader.conf");
    std::fs::write(
        &conf,
        format!(
            "port = {qport}\n\
             listen_addresses = '127.0.0.1'\n\
             primary_address = '127.0.0.1:{rport}'\n\
             replication_secret_file = '{}'\n\
             cluster_name = 'r1'\n\
             wal_retrieve_retry_interval = 100ms\n",
            p(&secret)
        ),
    )
    .unwrap();

    let mut writer = Server::spawn(&data, wport, &writer_opts);
    let mut c = writer.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..300);
    let mut reader = Server::spawn_reader(&data, &conf, qport);
    const SAFE: &str = "reader is consistent with the writer's disk";
    reader.wait_log(SAFE);
    wait_reader_caught_up(&mut c);
    // Checkpoints pass while the reader keeps up.
    std::thread::sleep(Duration::from_millis(1500));
    assert!(!writer.log_text().contains("excluding it"));

    // The frozen reader replays nothing: the next checkpoint waits for
    // it, then excludes it. The writer keeps working meanwhile and after.
    signal(&reader, "-STOP");
    insert(&mut c, 300..600);
    writer.wait_log("reader \"r1\" has replayed only up to");
    writer.wait_log("excluding it");
    insert(&mut c, 600..900);
    assert_eq!(c.one("SELECT count(*) FROM t"), "900");
    let gone = Instant::now() + Duration::from_secs(30);
    while !c.query("SELECT 1 FROM pg_stat_replication").is_empty() {
        assert!(Instant::now() < gone, "the excluded reader is still listed");
        std::thread::sleep(Duration::from_millis(50));
    }

    // Woken up, it finds itself disconnected (told of the exclusion, if
    // the notice got through), attaches again, and is consistent again.
    signal(&reader, "-CONT");
    const ATTACHED: &str = "reader attached to the writer";
    let again = Instant::now() + Duration::from_secs(30);
    while reader.log_text().matches(ATTACHED).count() < 2 {
        assert!(Instant::now() < again, "{}", reader.log_text());
        std::thread::sleep(Duration::from_millis(50));
    }
    reader.wait_log_after(ATTACHED, SAFE);
    let row = wait_reader_caught_up(&mut c);
    assert_eq!(row[..2], ["r1", "streaming"]);
    insert(&mut c, 900..1000);
    wait_reader_caught_up(&mut c);
    assert!(reader.child.try_wait().unwrap().is_none(), "reader is up");

    let log = reader.stop();
    assert!(!log.contains("FATAL"), "{log}");
    drop(c);
    writer.stop();
}
