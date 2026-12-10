//! A primary in ha mode (DESIGN r25) as processes: `tidemark server` with
//! witness_address gets the writer lease from `tidemark witness` before
//! it writes, records the epoch in its control file, keeps the lease
//! renewed, refuses to start when another node leads, and aborts at its
//! next write once the lease has run out. With a synchronous standby, the
//! witness promotes it after the primary is killed and, without waiting
//! for the lease, after the primary shuts down cleanly. A primary that
//! was frozen (kill -STOP) while the standby took over aborts when it
//! wakes up; a write that had already passed its fence check still lands
//! (the window a lease cannot close, reproduced with failpoints).
//! On shared storage (step 22) a reader takes the writer's place instead,
//! other readers and a standby follow it, and a frozen writer aborts.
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
        Self::spawn_env(kind, dir, port, opts, None)
    }

    /// [`Proc::spawn`] with TIDEMARK_FAILPOINTS set.
    fn spawn_env(
        kind: &str,
        dir: &Path,
        port: u16,
        opts: &[String],
        failpoints: Option<&str>,
    ) -> Self {
        let log = dir.with_extension("log");
        let mut cmd = Command::new(BIN);
        if let Some(f) = failpoints {
            cmd.env("TIDEMARK_FAILPOINTS", f);
        }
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

    /// A reader node on the shared data directory `dir`, with its own
    /// settings file; its stderr is appended to `<conf>.log`.
    fn spawn_reader(dir: &Path, conf: &Path, port: u16) -> Self {
        let log = conf.with_extension("log");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let child = Command::new(BIN)
            .args(["server", "-D", p(dir), "--role", "reader"])
            .args(["--config", p(conf)])
            .stderr(file)
            .spawn()
            .unwrap();
        let mut s = Self { child, log };
        let deadline = Instant::now() + Duration::from_secs(60);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            if let Some(status) = s.child.try_wait().unwrap() {
                panic!("reader exited with {status}: {}", s.log_text());
            }
            assert!(Instant::now() < deadline, "reader did not start");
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

    fn signal(&self, sig: libc::c_int) {
        // SAFETY: kill(2) on our own child's pid.
        unsafe { libc::kill(self.child.id() as libc::pid_t, sig) };
    }

    /// SIGKILL: the process gets no chance to write anything.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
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
        Self::try_connect(port).unwrap()
    }

    /// Connects once the server at `port` accepts sessions (a reader
    /// turns clients away until it has caught up with its writer, and a
    /// promoted reader's listener is closed for a moment).
    fn connect_when_ready(port: u16) -> Self {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match Self::try_connect(port) {
                Ok(c) => return c,
                Err(e) => assert!(Instant::now() < deadline, "no session at {port}: {e}"),
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn try_connect(port: u16) -> Result<Self, String> {
        let s = TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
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
        c.send(F::Startup(st))?;
        c.until_ready()?;
        Ok(c)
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
            .args(["initdb", "-U", "tester", "-D", p(d)])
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

fn tidemark(args: &[&str]) -> (bool, String) {
    let o = Command::new(BIN).args(args).output().unwrap();
    (
        o.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        ),
    )
}

#[test]
fn the_witness_promotes_the_synchronous_standby() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (wdir, a, b, bk) = (dir("witness"), dir("a"), dir("b"), dir("bk"));
    std::fs::create_dir_all(&wdir).unwrap();
    let secret = wdir.join("secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(tidemark(&["initdb", "-U", "tester", "-D", p(&a)]).0);

    let wport = free_port();
    let (aport, arepl, bport, brepl) = (free_port(), free_port(), free_port(), free_port());
    let witness_opts = vec![
        "secret_file=secret".to_owned(),
        "lease_time=2s".to_owned(),
        "lease_margin=200ms".to_owned(),
    ];
    // Both nodes carry the settings of both roles.
    let opts = |name: &str, repl: u16, peer: u16| {
        vec![
            format!("witness_address=127.0.0.1:{wport}"),
            format!("cluster_name={name}"),
            format!("replication_secret_file={}", p(&secret)),
            "max_wal_senders=2".to_owned(),
            format!("replication_port={repl}"),
            format!("primary_address=127.0.0.1:{peer}"),
            "wal_retrieve_retry_interval=100ms".to_owned(),
            format!("backup_directory={}", p(&bk)),
        ]
    };
    let (aopts, bopts) = (opts("a", arepl, brepl), opts("b", brepl, arepl));
    const READY: &str = "ready to accept connections";
    let count = |c: &mut Client| c.one("SELECT count(*) FROM t");
    let insert = |c: &mut Client, ids: std::ops::Range<i32>| {
        for i in ids {
            c.try_query(&format!("INSERT INTO t VALUES ({i})")).unwrap();
        }
    };

    // a leads epoch 1, with b as its synchronous standby.
    let mut witness = Proc::spawn("witness", &wdir, wport, &witness_opts);
    let mut na = Proc::spawn("server", &a, aport, &aopts);
    let mut c = Client::connect(aport);
    c.try_query("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    insert(&mut c, 0..10);
    c.try_query("SELECT label FROM tidemark_base_backup('b1')")
        .unwrap();
    let (ok, out) = tidemark(&["restore", "-B", p(&bk.join("b1")), "-D", p(&b), "--standby"]);
    assert!(ok, "{out}");
    let mut nb = Proc::spawn("server", &b, bport, &bopts);
    nb.wait_log("consistent recovery state reached", 1);
    na.wait_log("standby \"b\" has caught up", 1);

    // The witness decides promotions: a manual one is refused by the
    // command when the setting is in the file, and ignored by the server.
    let conf = b.join("tidemark.conf");
    let plain = std::fs::read_to_string(&conf).unwrap();
    std::fs::write(
        &conf,
        format!(
            "{plain}witness_address = '127.0.0.1:{wport}'\ncluster_name = 'b'\n\
             replication_secret_file = '{}'\n",
            p(&secret)
        ),
    )
    .unwrap();
    let (ok, out) = tidemark(&["promote", "-D", p(&b)]);
    assert!(
        !ok && out.contains("the witness decides promotions"),
        "{out}"
    );
    std::fs::write(&conf, plain).unwrap();
    std::fs::write(b.join("promote"), b"").unwrap();
    nb.wait_log("promote request ignored", 1);
    assert_eq!(epoch(&b), 1, "the epoch of the backup's source");

    // The primary is killed: every commit it confirmed is on b, which
    // the witness promotes once the lease and its margin have passed.
    insert(&mut c, 10..40);
    // The renewal that names b as synchronous has long gone out.
    std::thread::sleep(Duration::from_millis(300));
    drop(c);
    let killed = Instant::now();
    na.kill();
    nb.wait_log("the witness orders this standby to lead epoch 2", 1);
    assert!(
        killed.elapsed() >= Duration::from_millis(1500),
        "promoted {:?} after the kill, within the old lease",
        killed.elapsed()
    );
    nb.wait_log(READY, 1);
    assert_eq!(epoch(&b), 2);
    let state = std::fs::read_to_string(wdir.join("witness.state")).unwrap();
    assert!(state.contains("epoch 2\nleader b\n"), "{state}");
    let mut c = Client::connect(bport);
    assert_eq!(count(&mut c), "40");
    // Alone, the new primary commits without a standby (degraded).
    insert(&mut c, 40..50);

    // The old primary cannot come back as a primary. It was killed, so
    // it is made a standby from a new base backup.
    let (ok, out) = tidemark(
        &[
            &["server", "-D", p(&a), "-c", &format!("port={aport}")][..],
            &aopts
                .iter()
                .flat_map(|o| ["-c", o.as_str()])
                .collect::<Vec<_>>(),
        ]
        .concat(),
    );
    assert!(
        !ok && out.contains("the witness says \"b\" leads epoch 2"),
        "{out}"
    );
    c.try_query("SELECT label FROM tidemark_base_backup('b2')")
        .unwrap();
    std::fs::remove_dir_all(&a).unwrap();
    let (ok, out) = tidemark(&["restore", "-B", p(&bk.join("b2")), "-D", p(&a), "--standby"]);
    assert!(ok, "{out}");
    let mut na = Proc::spawn("server", &a, aport, &aopts);
    nb.wait_log("standby \"a\" has caught up", 1);
    insert(&mut c, 50..60);
    std::thread::sleep(Duration::from_millis(300));

    // A planned switchover: the primary shuts down cleanly and gives its
    // lease up, and the witness promotes the standby that has all of its
    // WAL, without waiting for the lease.
    drop(c);
    nb.stop();
    let log = std::fs::read_to_string(b.with_extension("log")).unwrap();
    assert!(
        log.contains("gave the writer lease up at the witness"),
        "{log}"
    );
    witness.wait_log("leader b of epoch 2 shut down", 1);
    na.wait_log("the witness orders this standby to lead epoch 3", 1);
    na.wait_log(READY, 2);
    assert_eq!(epoch(&a), 3);
    let mut c = Client::connect(aport);
    assert_eq!(count(&mut c), "60");

    // The old primary, shut down cleanly, follows as a standby.
    let (ok, out) = tidemark(&["make-standby", "-D", p(&b)]);
    assert!(ok, "{out}");
    let nb = Proc::spawn("server", &b, bport, &bopts);
    na.wait_log("standby \"b\" has caught up", 2);
    insert(&mut c, 60..70);

    // The standby goes away: the commit is let go once the witness
    // knows that nobody is synchronous any more.
    nb.stop();
    let start = Instant::now();
    insert(&mut c, 70..71);
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "{:?}",
        start.elapsed()
    );
    na.wait_log("replication is degraded to async", 1);
    assert_eq!(count(&mut c), "71");
    drop(c);
    na.stop();
    witness.stop();
}

/// A witness (lease 2s, margin 200ms), the primary `a` leading epoch 1
/// with the table `t` holding the ids 0..10, and its synchronous standby
/// `b`, which the witness knows as such.
struct Pair {
    _tmp: tempfile::TempDir,
    witness: Proc,
    a: Proc,
    b: Proc,
    a_dir: PathBuf,
    aport: u16,
    bport: u16,
}

fn pair(a_failpoints: Option<&str>) -> Pair {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (wdir, a, b, bk) = (dir("witness"), dir("a"), dir("b"), dir("bk"));
    std::fs::create_dir_all(&wdir).unwrap();
    let secret = wdir.join("secret");
    std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(tidemark(&["initdb", "-U", "tester", "-D", p(&a)]).0);
    let wport = free_port();
    let (aport, arepl, bport, brepl) = (free_port(), free_port(), free_port(), free_port());
    let opts = |name: &str, repl: u16, peer: u16| {
        vec![
            format!("witness_address=127.0.0.1:{wport}"),
            format!("cluster_name={name}"),
            format!("replication_secret_file={}", p(&secret)),
            "max_wal_senders=2".to_owned(),
            format!("replication_port={repl}"),
            format!("primary_address=127.0.0.1:{peer}"),
            "wal_retrieve_retry_interval=100ms".to_owned(),
            format!("backup_directory={}", p(&bk)),
        ]
    };
    let witness = Proc::spawn(
        "witness",
        &wdir,
        wport,
        &[
            "secret_file=secret".to_owned(),
            "lease_time=2s".to_owned(),
            "lease_margin=200ms".to_owned(),
        ],
    );
    let mut na = Proc::spawn_env("server", &a, aport, &opts("a", arepl, brepl), a_failpoints);
    let mut c = Client::connect(aport);
    c.try_query("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    for i in 0..10 {
        c.try_query(&format!("INSERT INTO t VALUES ({i})")).unwrap();
    }
    c.try_query("SELECT label FROM tidemark_base_backup('b1')")
        .unwrap();
    let (ok, out) = tidemark(&["restore", "-B", p(&bk.join("b1")), "-D", p(&b), "--standby"]);
    assert!(ok, "{out}");
    let mut nb = Proc::spawn("server", &b, bport, &opts("b", brepl, arepl));
    nb.wait_log("consistent recovery state reached", 1);
    na.wait_log("standby \"b\" has caught up", 1);
    // A commit that b confirms, then time for the renewal that names b
    // as synchronous.
    c.try_query("INSERT INTO t VALUES (10)").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    Pair {
        _tmp: t,
        witness,
        a: na,
        b: nb,
        a_dir: a,
        aport,
        bport,
    }
}

const READY: &str = "ready to accept connections";

#[test]
fn a_frozen_primary_aborts_when_it_wakes_up_after_the_failover() {
    let Pair {
        _tmp,
        witness,
        mut a,
        mut b,
        aport,
        bport,
        ..
    } = pair(None);
    let mut ca = Client::connect(aport);

    // The primary stops responding without dying; the standby takes
    // over after the lease and its margin.
    a.signal(libc::SIGSTOP);
    b.wait_log("the witness orders this standby to lead epoch 2", 1);
    b.wait_log(READY, 1);
    let mut cb = Client::connect(bport);
    assert_eq!(cb.one("SELECT count(*) FROM t"), "11");
    cb.try_query("INSERT INTO t VALUES (100)").unwrap();

    // It wakes up as the leader of an epoch that is over: no write of
    // its own gets out, and the process ends.
    a.signal(libc::SIGCONT);
    let r = ca.try_query("INSERT INTO t VALUES (200)");
    assert!(r.is_err(), "the old primary committed: {r:?}");
    let status = a.wait_exit();
    assert_eq!(status.signal(), Some(libc::SIGABRT), "{status}");
    let log = a.log_text();
    assert!(
        log.contains("lost the writer lease: \"b\" leads epoch 2 now")
            || log.contains("FATAL: fenced before"),
        "{log}"
    );
    assert_eq!(cb.one("SELECT count(*) FROM t WHERE id = 200"), "0");
    assert_eq!(cb.one("SELECT count(*) FROM t"), "12");
    drop(cb);
    b.stop();
    witness.stop();
}

/// The window a lease cannot close (DESIGN r25): a write passes the
/// fence check, the process freezes before the write itself, another
/// node takes over, and when the old primary wakes up the write goes to
/// its storage all the same. Here that storage is the old primary's own
/// directory, so nothing is damaged; on storage shared with the new
/// writer it would be, which is why storage-level fencing is needed
/// there.
#[test]
fn a_write_that_passed_the_fence_check_lands_after_the_lease_is_lost() {
    let hold =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("fence-hold-{}", std::process::id()));
    let _ = std::fs::remove_file(&hold);
    // Writes stop after their check while `hold` exists; once the lease
    // is lost the process lingers for a while instead of aborting at
    // once, so that the held write can be seen to go out.
    let failpoints = format!("fence-checked=wait:{};lease-lost=sleep:3000", p(&hold));
    let Pair {
        _tmp,
        witness,
        mut a,
        mut b,
        a_dir,
        aport,
        bport,
    } = pair(Some(&failpoints));

    // A commit on the old primary whose WAL write is held right after
    // the fence check.
    std::fs::write(&hold, b"").unwrap();
    let stale = std::thread::spawn(move || {
        let mut c = Client::connect(aport);
        c.try_query("INSERT INTO t VALUES (999)")
    });
    std::thread::sleep(Duration::from_millis(500));
    assert!(!stale.is_finished(), "held after the check");

    // Frozen there; the standby takes over.
    a.signal(libc::SIGSTOP);
    b.wait_log("the witness orders this standby to lead epoch 2", 1);
    b.wait_log(READY, 1);
    let mut cb = Client::connect(bport);
    assert_eq!(cb.one("SELECT count(*) FROM t WHERE id = 999"), "0");

    // It wakes up: the lease is gone, and the held write goes out.
    std::fs::remove_file(&hold).unwrap();
    a.signal(libc::SIGCONT);
    let status = a.wait_exit();
    assert_eq!(status.signal(), Some(libc::SIGABRT), "{status}");
    let _ = stale.join().unwrap();

    // The old primary's WAL has the commit: a copy of its directory,
    // started without the witness, recovers it. The cluster has not.
    let copy = a_dir.with_file_name("a-copy");
    let status = Command::new("cp")
        .args(["-r", p(&a_dir), p(&copy)])
        .status()
        .unwrap();
    assert!(status.success());
    let port = free_port();
    let alone = Proc::spawn("server", &copy, port, &[]);
    let mut c = Client::connect(port);
    assert_eq!(
        c.one("SELECT count(*) FROM t WHERE id = 999"),
        "1",
        "the write that had passed the check landed"
    );
    assert_eq!(cb.one("SELECT count(*) FROM t WHERE id = 999"), "0");
    drop((c, cb));
    alone.stop();
    b.stop();
    witness.stop();
}

/// A cluster on one shared directory (step 22): a witness and nodes that
/// each have a writer's settings, since any of them may lead.
struct SharedCluster {
    t: tempfile::TempDir,
    witness: Proc,
    shared: PathBuf,
    wport: u16,
}

/// A node's client port, replication port and settings file.
struct Node {
    port: u16,
    repl: u16,
    conf: PathBuf,
}

impl SharedCluster {
    fn new() -> Self {
        let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let (wdir, shared) = (t.path().join("witness"), t.path().join("shared"));
        std::fs::create_dir_all(&wdir).unwrap();
        let secret = wdir.join("secret");
        std::fs::write(&secret, "a-shared-secret-of-some-length\n").unwrap();
        std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(tidemark(&["initdb", "-U", "tester", "-D", p(&shared)]).0);
        let wport = free_port();
        let witness = Proc::spawn(
            "witness",
            &wdir,
            wport,
            &[
                "secret_file=secret".to_owned(),
                "lease_time=2s".to_owned(),
                "lease_margin=200ms".to_owned(),
            ],
        );
        Self {
            t,
            witness,
            shared,
            wport,
        }
    }

    fn ports() -> (u16, u16) {
        (free_port(), free_port())
    }

    /// Writes the settings of node `name`, whose writer is one of the
    /// nodes listening for replication at `peers`.
    fn node(&self, name: &str, (port, repl): (u16, u16), peers: &[u16]) -> Node {
        let conf = self.t.path().join(format!("{name}.conf"));
        let peers: Vec<String> = peers.iter().map(|p| format!("127.0.0.1:{p}")).collect();
        std::fs::write(
            &conf,
            format!(
                "port = {port}\n\
                 listen_addresses = '127.0.0.1'\n\
                 witness_address = '127.0.0.1:{}'\n\
                 cluster_name = '{name}'\n\
                 replication_secret_file = '{}'\n\
                 max_wal_senders = 4\n\
                 replication_port = {repl}\n\
                 primary_address = '{}'\n\
                 wal_retrieve_retry_interval = 100ms\n",
                self.wport,
                p(&self.t.path().join("witness").join("secret")),
                peers.join(",")
            ),
        )
        .unwrap();
        Node { port, repl, conf }
    }

    /// Starts `node` as the writer of the shared directory.
    fn writer(&self, node: &Node) -> Proc {
        let log = node.conf.with_extension("log");
        let child = Command::new(BIN)
            .args(["server", "-D", p(&self.shared), "--config", p(&node.conf)])
            .stderr(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&log)
                    .unwrap(),
            )
            .spawn()
            .unwrap();
        let mut a = Proc { child, log };
        a.wait_log(READY, 1);
        a
    }

    fn reader(&self, node: &Node) -> Proc {
        Proc::spawn_reader(&self.shared, &node.conf, node.port)
    }
}

/// Step 22: a reader on the writer's shared directory takes over when
/// the writer is killed. It becomes the writer in the same process, by
/// the crash recovery of that directory, at the next epoch and on the
/// same timeline; the old writer may not write there any more and joins
/// again as a reader.
#[test]
fn a_reader_takes_over_the_shared_storage_after_the_writer_is_killed() {
    let cl = SharedCluster::new();
    let shared = cl.shared.clone();
    let (ap, rp) = (SharedCluster::ports(), SharedCluster::ports());
    let (na, nr) = (cl.node("a", ap, &[rp.1]), cl.node("r", rp, &[ap.1]));
    let (aport, rport, aconf, rconf) = (na.port, nr.port, na.conf.clone(), nr.conf.clone());
    let a = cl.writer(&na);
    assert_eq!(epoch(&shared), 1);
    let mut ca = Client::connect(aport);
    ca.try_query("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    for i in 0..10 {
        ca.try_query(&format!("INSERT INTO t VALUES ({i})"))
            .unwrap();
    }

    let mut r = Proc::spawn_reader(&shared, &rconf, rport);
    r.wait_log("reader attached to the writer", 1);
    let mut cr = Client::connect_when_ready(rport);
    assert_eq!(cr.one("SELECT count(*) FROM t"), "10");
    assert!(cr.try_query("INSERT INTO t VALUES (50)").is_err());

    // A transaction that never commits, with its rows in the WAL.
    ca.try_query("BEGIN").unwrap();
    for i in 100..200 {
        ca.try_query(&format!("INSERT INTO t VALUES ({i})"))
            .unwrap();
    }
    ca.try_query("SELECT pg_switch_wal()").unwrap();
    let killed = Instant::now();
    a.kill();

    r.wait_log("the witness orders this reader to lead epoch 2", 1);
    // The witness counts lease_time + lease_margin (2.2 s) from the
    // writer's last renewal, at most a third of a lease before the kill.
    assert!(
        killed.elapsed() >= Duration::from_millis(1300),
        "promoted before the old lease and its margin ran out"
    );
    r.wait_log("starting as the writer", 1);
    r.wait_log(READY, 1);
    assert!(
        cr.try_query("SELECT 1").is_err(),
        "a reader session survived"
    );
    assert_eq!(epoch(&shared), 2);
    let mut cw = Client::connect_when_ready(rport);
    assert_eq!(cw.one("SELECT count(*) FROM t"), "10");
    for i in 10..20 {
        cw.try_query(&format!("INSERT INTO t VALUES ({i})"))
            .unwrap();
    }
    assert_eq!(cw.one("SELECT count(*) FROM t"), "20");
    let log = r.log_text();
    assert!(!log.contains("new timeline"), "{log}");

    // The old writer may not write to the shared storage any more.
    let out = Command::new(BIN)
        .args(["server", "-D", p(&shared), "--config", p(&aconf)])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("the witness says \"r\" leads epoch 2"),
        "{err}"
    );
    assert_eq!(cw.one("SELECT count(*) FROM t"), "20");

    // It joins again as a reader of the new writer.
    let mut a = Proc::spawn_reader(&shared, &aconf, aport);
    a.wait_log("reader attached to the writer", 1);
    let mut ca = Client::connect_when_ready(aport);
    cw.try_query("INSERT INTO t VALUES (20)").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while ca.one("SELECT count(*) FROM t") != "21" {
        assert!(Instant::now() < deadline, "the new reader does not follow");
        std::thread::sleep(Duration::from_millis(50));
    }
    drop((ca, cw));
    a.stop();
    r.stop();
    cl.witness.stop();
}

/// Step 22 with a writer that freezes instead of dying, and a second
/// reader: one reader takes over, the other finds the new writer in its
/// address list once the WAL shows the new epoch (its connection to the
/// frozen writer is still open then), and the old writer aborts when it
/// wakes up, with nothing of its own written to the shared storage.
#[test]
fn a_frozen_writer_on_shared_storage_is_left_by_its_readers_and_aborts() {
    let cl = SharedCluster::new();
    let (ap, rp, qp) = (
        SharedCluster::ports(),
        SharedCluster::ports(),
        SharedCluster::ports(),
    );
    let na = cl.node("a", ap, &[rp.1, qp.1]);
    let nr = cl.node("r", rp, &[ap.1, qp.1]);
    let nq = cl.node("q", qp, &[ap.1, rp.1]);
    let mut a = cl.writer(&na);
    let mut ca = Client::connect(na.port);
    ca.try_query("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    for i in 0..10 {
        ca.try_query(&format!("INSERT INTO t VALUES ({i})"))
            .unwrap();
    }
    let mut r = cl.reader(&nr);
    let mut q = cl.reader(&nq);
    r.wait_log("reader attached to the writer", 1);
    q.wait_log("reader attached to the writer", 1);
    drop(Client::connect_when_ready(nr.port));
    drop(Client::connect_when_ready(nq.port));

    a.signal(libc::SIGSTOP);
    const ORDER: &str = "the witness orders this reader to lead epoch 2";
    let deadline = Instant::now() + Duration::from_secs(60);
    while !r.log_text().contains(ORDER) && !q.log_text().contains(ORDER) {
        assert!(Instant::now() < deadline, "no reader was promoted");
        std::thread::sleep(Duration::from_millis(50));
    }
    // Whichever asked first leads; the other one stays a reader.
    let ((mut w, nw), (mut o, no)) = if r.log_text().contains(ORDER) {
        ((r, nr), (q, nq))
    } else {
        ((q, nq), (r, nr))
    };
    w.wait_log(READY, 1);
    assert!(!o.log_text().contains(ORDER), "two readers were promoted");
    let mut cw = Client::connect_when_ready(nw.port);
    assert_eq!(cw.one("SELECT count(*) FROM t"), "10");
    for i in 10..20 {
        cw.try_query(&format!("INSERT INTO t VALUES ({i})"))
            .unwrap();
    }

    // The other reader leaves the frozen writer and follows the new one.
    o.wait_log(
        "is of epoch 1, but the WAL is written by the writer of epoch 2",
        1,
    );
    o.wait_log(
        &format!("reader attached to the writer at 127.0.0.1:{}", nw.repl),
        1,
    );
    let mut co = Client::connect_when_ready(no.port);
    let follows = |co: &mut Client, n: &str| {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            // A statement that met a page from the reader's future
            // fails and is tried again.
            if co
                .try_query("SELECT count(*) FROM t")
                .is_ok_and(|r| r[0][0] == n)
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the reader does not show {n} rows"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    follows(&mut co, "20");

    // The old writer wakes up in an epoch that is over.
    a.signal(libc::SIGCONT);
    let r = ca.try_query("INSERT INTO t VALUES (200)");
    assert!(r.is_err(), "the old writer committed: {r:?}");
    let status = a.wait_exit();
    assert_eq!(status.signal(), Some(libc::SIGABRT), "{status}");
    let log = a.log_text();
    assert!(
        log.contains("lost the writer lease") || log.contains("FATAL: fenced before"),
        "{log}"
    );
    cw.try_query("INSERT INTO t VALUES (20)").unwrap();
    assert_eq!(cw.one("SELECT count(*) FROM t WHERE id = 200"), "0");
    assert_eq!(cw.one("SELECT count(*) FROM t"), "21");
    follows(&mut co, "21");
    assert_eq!(epoch(&cl.shared), 2);
    drop((co, cw));
    o.stop();
    w.stop();
    cl.witness.stop();
}

/// Step 22 with a standby on its own storage next to the shared one: the
/// witness promotes the reader, not the synchronous standby, and the
/// standby finds the promoted reader in its address list and goes on
/// streaming on the same timeline (the shared WAL has one history).
/// When that writer dies too and no reader is left, the standby is
/// promoted with every commit of both writers.
#[test]
fn a_standby_follows_the_promoted_reader_without_a_timeline_switch() {
    let cl = SharedCluster::new();
    let (ap, rp) = (SharedCluster::ports(), SharedCluster::ports());
    let (sport, srepl) = SharedCluster::ports();
    let (na, nr) = (cl.node("a", ap, &[rp.1]), cl.node("r", rp, &[ap.1]));
    let (sdir, bk) = (cl.t.path().join("s"), cl.t.path().join("bk"));
    let conf = std::fs::read_to_string(&na.conf).unwrap();
    std::fs::write(&na.conf, format!("{conf}backup_directory = '{}'\n", p(&bk))).unwrap();
    let insert = |c: &mut Client, ids: std::ops::Range<i32>| {
        for i in ids {
            c.try_query(&format!("INSERT INTO t VALUES ({i})")).unwrap();
        }
    };

    let a = cl.writer(&na);
    let mut ca = Client::connect(na.port);
    ca.try_query("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    insert(&mut ca, 0..10);
    ca.try_query("SELECT label FROM tidemark_base_backup('b1')")
        .unwrap();
    let (ok, out) = tidemark(&[
        "restore",
        "-B",
        p(&bk.join("b1")),
        "-D",
        p(&sdir),
        "--standby",
    ]);
    assert!(ok, "{out}");
    let sopts = vec![
        format!("witness_address=127.0.0.1:{}", cl.wport),
        "cluster_name=s".to_owned(),
        format!(
            "replication_secret_file={}",
            p(&cl.t.path().join("witness").join("secret"))
        ),
        "max_wal_senders=2".to_owned(),
        format!("replication_port={srepl}"),
        format!(
            "primary_address=127.0.0.1:{},127.0.0.1:{}",
            na.repl, nr.repl
        ),
        "wal_retrieve_retry_interval=100ms".to_owned(),
    ];
    let mut s = Proc::spawn("server", &sdir, sport, &sopts);
    s.wait_log("consistent recovery state reached", 1);
    let mut a = a;
    a.wait_log("standby \"s\" has caught up", 1);
    let mut r = cl.reader(&nr);
    r.wait_log("reader attached to the writer", 1);
    drop(Client::connect_when_ready(nr.port));

    // The writer is killed with a transaction open. The standby is
    // synchronous and has every commit, but the reader is preferred.
    insert(&mut ca, 10..40);
    std::thread::sleep(Duration::from_millis(300));
    ca.try_query("BEGIN").unwrap();
    insert(&mut ca, 100..150);
    drop(ca);
    a.kill();
    r.wait_log("the witness orders this reader to lead epoch 2", 1);
    r.wait_log(READY, 1);
    assert_eq!(epoch(&cl.shared), 2);
    let mut cw = Client::connect_when_ready(nr.port);
    assert_eq!(cw.one("SELECT count(*) FROM t"), "40");

    // The standby goes on with the new writer where it stopped.
    r.wait_log("standby \"s\" has caught up", 1);
    s.wait_log(
        &format!("WAL receiver streaming from 127.0.0.1:{}", nr.repl),
        1,
    );
    insert(&mut cw, 40..70);
    std::thread::sleep(Duration::from_millis(300));
    let log = s.log_text();
    assert!(
        !log.contains("switching from timeline")
            && !log.contains("the witness orders this standby"),
        "{log}"
    );

    // The promoted reader dies as well; no reader is left, so the
    // standby leads epoch 3, with the commits of both writers.
    drop(cw);
    r.kill();
    s.wait_log("the witness orders this standby to lead epoch 3", 1);
    s.wait_log(READY, 1);
    assert_eq!(epoch(&sdir), 3);
    let mut cs = Client::connect_when_ready(sport);
    assert_eq!(cs.one("SELECT count(*) FROM t"), "70");
    assert_eq!(cs.one("SELECT count(*) FROM t WHERE id >= 100"), "0");
    insert(&mut cs, 70..80);
    assert_eq!(cs.one("SELECT count(*) FROM t"), "80");
    drop(cs);
    s.stop();
    cl.witness.stop();
}
