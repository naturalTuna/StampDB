//! Backup, WAL archive, and point-in-time recovery through the `tidemark`
//! binary (DESIGN r16, r17): a server with archive_mode=on takes a base
//! backup, changes and drops data, and `tidemark restore` brings back the
//! state at an LSN, at the end of the archive, or of the backup alone.
//!
//! Uses Cargo's target tmpdir rather than /tmp, which may be tmpfs.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::Startup;
use pgwire::messages::{
    DecodeContext, PgWireBackendMessage as B, PgWireFrontendMessage as F, ProtocolVersion,
};

const BIN: &str = env!("CARGO_BIN_EXE_tidemark");

fn tidemark(args: &[&str]) -> Output {
    Command::new(BIN).args(args).output().unwrap()
}

fn p(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// A running `tidemark server` with archiving into `arch` and base backups
/// into `bk`; its stderr goes to `<data>.log`.
struct Server {
    child: Child,
    port: u16,
    log: PathBuf,
}

impl Server {
    fn start(data: &Path, arch: &Path, bk: &Path) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let log = data.with_extension("log");
        let child = Command::new(BIN)
            .args(["server", "-D", p(data)])
            .args(["-c", &format!("port={port}")])
            .args(["-c", "listen_addresses=127.0.0.1"])
            .args(["-c", "archive_mode=on"])
            .args(["-c", &format!("archive_dir={}", p(arch))])
            .args(["-c", &format!("backup_directory={}", p(bk))])
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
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
        c.send(F::Startup(st));
        c.until_ready().unwrap();
        c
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
                    let f = |k: u8| {
                        e.fields
                            .iter()
                            .find(|(c, _)| *c == k)
                            .map(|(_, v)| v.clone())
                            .unwrap_or_default()
                    };
                    error.get_or_insert((f(b'C'), f(b'M')));
                }
                _ => {}
            }
        }
        error.map_or(Ok(rows), Err)
    }

    fn try_query(&mut self, sql: &str) -> Result<Vec<Vec<String>>, (String, String)> {
        self.send(F::Query(Query::new(sql.into())));
        self.until_ready()
    }

    fn query(&mut self, sql: &str) -> Vec<Vec<String>> {
        self.try_query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    }

    fn one(&mut self, sql: &str) -> String {
        self.query(sql)[0][0].clone()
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

fn insert(c: &mut Client, ids: std::ops::Range<i32>) {
    let values: Vec<String> = ids.map(|i| format!("({i}, 'row {i}')")).collect();
    c.query(&format!("INSERT INTO t VALUES {}", values.join(", ")));
}

fn restore(backup: &Path, dest: &Path, extra: &[&str]) -> Output {
    let mut args = vec!["restore", "-B", p(backup), "-D", p(dest)];
    args.extend_from_slice(extra);
    tidemark(&args)
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn backup_archive_and_point_in_time_recovery() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dir = |n: &str| t.path().join(n);
    let (data, arch, bk) = (dir("data"), dir("arch"), dir("bk"));
    assert!(
        tidemark(&["initdb", "-U", "tester", "-D", p(&data)])
            .status
            .success()
    );

    // History: rows 0..100, base backup, 100..200 and an update, the
    // target LSN, then 200..300 and a DROP.
    let s = Server::start(&data, &arch, &bk);
    let mut c = s.client();
    c.query("CREATE TABLE t (id int PRIMARY KEY, v text)");
    insert(&mut c, 0..100);
    let b = c.query("SELECT label, end_lsn FROM tidemark_base_backup('b1')");
    assert_eq!(b[0][0], "b1");
    insert(&mut c, 100..200);
    c.query("UPDATE t SET v = 'changed' WHERE id = 5");
    let target = c.one("SELECT pg_current_wal_lsn()");
    insert(&mut c, 200..300);
    c.query("DROP TABLE t");
    drop(c);
    s.stop();
    let backup = bk.join("b1");
    assert!(backup.join("backup_label").is_file());

    // To the LSN: everything before it, nothing after.
    let r1 = dir("r1");
    let o = restore(
        &backup,
        &r1,
        &["--archive", p(&arch), "--target-lsn", &target],
    );
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(
        stdout(&o).contains(&format!(
            "stopped at {target}, the cluster continues on timeline 2"
        )),
        "{}",
        stdout(&o)
    );
    let s = Server::start(&r1, &arch, &bk);
    let mut c = s.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "200");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 5"), "changed");
    insert(&mut c, 1000..1010);
    assert_eq!(c.one("SELECT count(*) FROM t"), "210");
    drop(c);
    s.stop();

    // To the end of the archive: by default the latest timeline, which is
    // r1's (timeline 1 up to the target, then r1's rows on timeline 2).
    let r2 = dir("r2");
    let o = restore(&backup, &r2, &["--archive", p(&arch)]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stdout(&o).contains("timeline 3"), "{}", stdout(&o));
    let s = Server::start(&r2, &arch, &bk);
    assert_eq!(s.client().one("SELECT count(*) FROM t"), "210");
    s.stop();
    let h = std::fs::read_to_string(arch.join("00000003.history")).unwrap();
    assert!(h.starts_with(&format!("1\t{target}\t")), "{h}");

    // Timeline 1 to its end instead: the DROP is replayed too, and the new
    // timeline is past the ones r1 and r2 archived.
    let r2b = dir("r2b");
    let o = restore(
        &backup,
        &r2b,
        &["--archive", p(&arch), "--target-timeline", "1"],
    );
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stdout(&o).contains("timeline 4"), "{}", stdout(&o));
    let s = Server::start(&r2b, &arch, &bk);
    let (code, _) = s.client().try_query("SELECT * FROM t").unwrap_err();
    assert_eq!(code, "42P01");
    s.stop();

    // The backup alone: its own state. Without the archive it cannot see
    // r1's timeline 2 and forks timeline 2 as well; archiving into the
    // same archive then finds r1's different segment, logs it, and keeps
    // the WAL locally instead of losing it.
    let r3 = dir("r3");
    let o = restore(&backup, &r3, &[]);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stdout(&o).contains("timeline 2"), "{}", stdout(&o));
    let s = Server::start(&r3, &arch, &bk);
    let mut c = s.client();
    assert_eq!(c.one("SELECT count(*) FROM t"), "100");
    assert_eq!(c.one("SELECT v FROM t WHERE id = 5"), "row 5");
    drop(c);
    let log = s.stop();
    assert!(
        log.contains("the archive has a different file with this name"),
        "{log}"
    );
    let kept: Vec<String> = std::fs::read_dir(r3.join("wal"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        kept.iter().any(|n| n.starts_with("00000002")),
        "timeline 2 WAL kept locally: {kept:?}"
    );

    // Errors: an unreachable target leaves the request in place, so the
    // server refuses to start until the cause is fixed; and restoring
    // into a non-empty directory or from a non-backup fails.
    let r4 = dir("r4");
    let o = restore(
        &backup,
        &r4,
        &["--archive", p(&arch), "--target-lsn", "FF/0"],
    );
    assert!(!o.status.success());
    assert!(
        stderr(&o).contains("before the configured recovery target was reached"),
        "{}",
        stderr(&o)
    );
    let o = tidemark(&["server", "-D", p(&r4), "-c", "port=1"]);
    assert!(!o.status.success());
    assert!(stderr(&o).contains("recovery target"), "{}", stderr(&o));
    let o = restore(&backup, &r1, &[]);
    assert!(!o.status.success() && stderr(&o).contains("not empty"));
    let o = restore(&data, &dir("r5"), &[]);
    assert!(!o.status.success() && stderr(&o).contains("not a complete base backup"));
}
