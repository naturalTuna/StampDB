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

#[test]
fn a_standby_replays_the_primary_across_restarts() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (data, bk, sb) = (dir("primary"), dir("bk"), dir("standby"));
    let secret = dir("repl.secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(tidemark(&["initdb", "-D", p(&data)]).status.success());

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
            assert_eq!(row, ["s1", "127.0.0.1", "streaming", "async", "t", "t"]);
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
    assert!(tidemark(&["initdb", "-D", p(&data)]).status.success());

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
