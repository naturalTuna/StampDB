//! A primary in ha mode (DESIGN r25) as processes: `tidemark server` with
//! witness_address gets the writer lease from `tidemark witness` before
//! it writes, records the epoch in its control file, keeps the lease
//! renewed, refuses to start when another node leads, and aborts at its
//! next write once the lease has run out.
//!
//! Uses Cargo's target tmpdir rather than /tmp, which may be tmpfs.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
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
use tidemark::wal::ControlFile;

const BIN: &str = env!("CARGO_BIN_EXE_tidemark");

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

/// The epoch recorded in the control file of `data`.
fn epoch(data: &Path) -> u64 {
    let be = Arc::new(LocalDirBackend::open(data).unwrap());
    ControlFile::open(be, Arc::new(FixedFence(FenceToken::new(1))))
        .unwrap()
        .1
        .epoch
}

/// A running `tidemark server` or `tidemark witness`; its stderr is
/// appended to `<dir>.log`.
struct Proc {
    child: Child,
    log: PathBuf,
}

impl Proc {
    fn spawn(kind: &str, dir: &Path, port: u16, opts: &[String]) -> Self {
        let log = dir.with_extension("log");
        let mut cmd = Command::new(BIN);
        cmd.args([kind, "-D", p(dir)])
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
        let mut s = Self { child, log };
        let deadline = Instant::now() + Duration::from_secs(60);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            if let Some(status) = s.child.try_wait().unwrap() {
                panic!("{kind} exited with {status}: {}", s.log_text());
            }
            assert!(Instant::now() < deadline, "{kind} did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        s
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Waits until the log contains `text` at least `times` times.
    fn wait_log(&mut self, text: &str, times: usize) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.log_text().matches(text).count() < times {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("exited with {status}: {}", self.log_text());
            }
            assert!(
                Instant::now() < deadline,
                "no \"{text}\" x{times}: {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// SIGTERM, then waits for a clean exit.
    fn stop(mut self) {
        // SAFETY: kill(2) on our own child's pid.
        unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        let status = self.child.wait().unwrap();
        assert!(status.success(), "{status}: {}", self.log_text());
    }

    /// Waits for the process to end by itself.
    fn wait_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "still running: {}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Proc {
    /// Does not leave a process behind when an assertion fails.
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
    fn connect(port: u16) -> Self {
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
        c.send(F::Startup(st)).unwrap();
        c.until_ready().unwrap();
        c
    }

    fn send(&mut self, m: F) -> Result<(), String> {
        let mut b = BytesMut::new();
        m.encode(&mut b).unwrap();
        self.s.write_all(&b).map_err(|e| e.to_string())
    }

    /// Rows of the last statement up to ReadyForQuery; an error for an
    /// ErrorResponse or a connection that ends.
    fn until_ready(&mut self) -> Result<Vec<Vec<String>>, String> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let m = loop {
                if let Some(m) = B::decode(&mut self.buf, &self.ctx).unwrap() {
                    break m;
                }
                let mut chunk = [0u8; 4096];
                match self.s.read(&mut chunk) {
                    Ok(0) => return Err("connection closed".into()),
                    Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                    Err(e) => return Err(format!("connection: {e}")),
                }
            };
            match m {
                B::ReadyForQuery(_) => break,
                B::RowDescription(_) => rows.clear(),
                B::DataRow(d) => rows.push(fields(&d.data)),
                B::ErrorResponse(e) => {
                    error.get_or_insert(format!("{:?}", e.fields));
                }
                _ => {}
            }
        }
        error.map_or(Ok(rows), Err)
    }

    fn try_query(&mut self, sql: &str) -> Result<Vec<Vec<String>>, String> {
        self.send(F::Query(Query::new(sql.into())))?;
        self.until_ready()
    }

    fn one(&mut self, sql: &str) -> String {
        self.try_query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))[0][0].clone()
    }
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

#[test]
fn a_primary_writes_only_under_the_witness_lease() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (wdir, a, b) = (dir("witness"), dir("a"), dir("b"));
    std::fs::create_dir_all(&wdir).unwrap();
    let secret = wdir.join("secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    for d in [&a, &b] {
        let out = Command::new(BIN)
            .args(["initdb", "-D", p(d)])
            .output()
            .unwrap();
        assert!(out.status.success());
        assert_eq!(epoch(d), 0, "never led");
    }

    const LEASE: Duration = Duration::from_secs(2);
    let (wport, aport) = (free_port(), free_port());
    let witness_opts = vec![
        "secret_file=secret".to_owned(),
        "lease_time=2s".to_owned(),
        "lease_margin=200ms".to_owned(),
    ];
    let node_opts = |name: &str| {
        vec![
            format!("witness_address=127.0.0.1:{wport}"),
            format!("replication_secret_file={}", p(&secret)),
            format!("cluster_name={name}"),
        ]
    };
    const GRANTED: &str = "writer lease of epoch 1 granted";

    // The first writer leads epoch 1, recorded before anything else.
    let witness = Proc::spawn("witness", &wdir, wport, &witness_opts);
    let primary = Proc::spawn("server", &a, aport, &node_opts("a"));
    assert!(
        primary.log_text().contains(GRANTED),
        "{}",
        primary.log_text()
    );
    assert_eq!(epoch(&a), 1);
    let mut c = Client::connect(aport);
    c.try_query("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    c.try_query("INSERT INTO t VALUES (0)").unwrap();

    // Another node cannot run as a primary while a leads.
    let out = Command::new(BIN)
        .args(["server", "-D", p(&b)])
        .args(["-c", &format!("port={}", free_port())])
        .args(node_opts("b").iter().flat_map(|o| ["-c", o.as_str()]))
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("the witness says \"a\" leads epoch 1"),
        "{err}"
    );
    assert_eq!(epoch(&b), 0, "wrote nothing");

    // Several lease times of writes: the lease is renewed.
    let start = Instant::now();
    let mut n = 1;
    while start.elapsed() < LEASE * 3 {
        c.try_query(&format!("INSERT INTO t VALUES ({n})")).unwrap();
        n += 1;
        std::thread::sleep(Duration::from_millis(200));
    }
    c.try_query("CHECKPOINT").ok();

    // A restart asks for the same epoch.
    drop(c);
    primary.stop();
    let mut primary = Proc::spawn("server", &a, aport, &node_opts("a"));
    primary.wait_log(GRANTED, 2);
    assert_eq!(epoch(&a), 1);
    let mut c = Client::connect(aport);
    assert_eq!(c.one("SELECT count(*) FROM t"), n.to_string());

    // The witness goes away: the lease runs out, and the next write
    // aborts the server before it reaches storage.
    witness.stop();
    primary.wait_log("could not renew the writer lease of epoch 1", 1);
    std::thread::sleep(LEASE + Duration::from_millis(200));
    let r = c.try_query("INSERT INTO t VALUES (-1)");
    assert!(r.is_err(), "committed without a lease: {r:?}");
    let status = primary.wait_exit();
    assert_eq!(status.signal(), Some(libc::SIGABRT), "{status}");
    let log = primary.log_text();
    assert!(log.contains("FATAL: fenced before"), "{log}");
    assert!(
        log.contains("the writer lease of epoch 1 has expired"),
        "{log}"
    );

    // With the witness back the node recovers as the leader of the same
    // epoch; the fenced commit is not there.
    let witness = Proc::spawn("witness", &wdir, wport, &witness_opts);
    let mut primary = Proc::spawn("server", &a, aport, &node_opts("a"));
    primary.wait_log(GRANTED, 3);
    let mut c = Client::connect(aport);
    assert_eq!(c.one("SELECT count(*) FROM t"), n.to_string());
    assert_eq!(c.one("SELECT count(*) FROM t WHERE id = -1"), "0");
    c.try_query("INSERT INTO t VALUES (-2)").unwrap();
    drop(c);
    primary.stop();
    witness.stop();
}
