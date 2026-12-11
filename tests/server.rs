//! The server over TCP, driven by a minimal client built on pgwire's
//! codec: startup, simple and extended query protocols, errors, limits,
//! and shutdown.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::extendedquery::{Bind, Describe, Execute, Parse, Sync as SyncMsg};
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::{
    Authentication, PasswordMessageFamily, SASLInitialResponse, SASLResponse, SecretKey,
    SslRequest, Startup,
};
use pgwire::messages::terminate::Terminate;
use pgwire::messages::{
    DecodeContext, PgWireBackendMessage as B, PgWireFrontendMessage as F, ProtocolVersion,
};

use tidemark::auth::scram::Client as ScramClient;
use tidemark::buffer::SingleModeFlush;
use tidemark::catalog::BootstrapUser;
use tidemark::lock::WaitPolicy;
use tidemark::server::Server;
use tidemark::server::access::{ACCESS_FILE, Access, Rules};
use tidemark::server::config::Config;
use tidemark::sql::{Database, DbOptions};
use tidemark::storage::backend::FenceToken;
use tidemark::storage::local::LocalDirBackend;
use tidemark::wal::{Engine, WalConfig};

const FENCE: FenceToken = FenceToken::new(1);

struct TestServer {
    dir: tempfile::TempDir,
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
    }
}

/// A server whose clients are all trusted; the users are the superuser
/// `tester` and `alice` and `u`.
fn start(tweak: impl FnOnce(&mut Config)) -> TestServer {
    start_with(tweak, None)
}

/// With `rules`, the access rules are that text in the data directory's
/// access.conf (re-read on change).
fn start_with(tweak: impl FnOnce(&mut Config), rules: Option<&str>) -> TestServer {
    let wal = WalConfig {
        timeline: 1,
        segment_size: 256 * 1024,
    };
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let backend = || Arc::new(LocalDirBackend::open(dir.path()).unwrap());
    tidemark::catalog::initdb_with(
        backend(),
        Arc::new(SingleModeFlush::new(FENCE)),
        wal,
        &BootstrapUser {
            name: "tester".into(),
            password: None,
        },
    )
    .unwrap();
    let engine = Arc::new(
        Engine::start(backend(), Arc::new(SingleModeFlush::new(FENCE)), wal, 256).unwrap(),
    );
    let mut cfg = Config {
        listen_addresses: vec!["127.0.0.1".into()],
        port: 0,
        ..Config::default()
    };
    tweak(&mut cfg);
    let db = Database::open(
        engine,
        DbOptions {
            policy: WaitPolicy {
                lock_timeout: Some(Duration::from_secs(10)),
                deadlock_timeout: Duration::from_millis(100),
            },
            statement_timeout: None,
            max_connections: cfg.max_connections,
            max_key_locks: 1000,
            backup_directory: None,
            config_file: None,
        },
    )
    .unwrap();
    let mut setup = db.session();
    setup.set_identity("tester", "db1");
    setup
        .execute("CREATE USER alice; CREATE USER u; CREATE USER carol PASSWORD 'secret'; CREATE ROLE nologin PASSWORD 'pw'")
        .unwrap();
    drop(setup);
    let access = match rules {
        None => Access::fixed(Rules::parse("all all trust").unwrap()),
        Some(text) => {
            let path = dir.path().join(ACCESS_FILE);
            std::fs::write(&path, text).unwrap();
            Access::load(&path).unwrap()
        }
    };
    let server = Server::bind(db, cfg, access).unwrap();
    let addr = server.local_addrs()[0];
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    let thread = std::thread::spawn(move || server.run(&s).unwrap());
    TestServer {
        dir,
        addr,
        stop,
        thread: Some(thread),
    }
}

fn startup(minor: u16, params: BTreeMap<String, String>) -> Startup {
    let mut s = Startup::new();
    s.protocol_number_major = 3;
    s.protocol_number_minor = minor;
    s.parameters = params;
    s
}

struct Client {
    s: TcpStream,
    buf: BytesMut,
    ctx: DecodeContext,
}

impl Client {
    fn raw(addr: SocketAddr) -> Self {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut ctx = DecodeContext::default();
        ctx.protocol_version = ProtocolVersion::PROTOCOL3_0;
        Client {
            s,
            buf: BytesMut::new(),
            ctx,
        }
    }

    /// Connects as `user` with extra startup parameters; returns the
    /// client and the messages up to the first ReadyForQuery (or FATAL).
    fn connect_with(addr: SocketAddr, params: &[(&str, &str)], minor: u16) -> (Self, Vec<B>) {
        let mut c = Self::raw(addr);
        let p: BTreeMap<String, String> = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        c.send(F::Startup(startup(minor, p)));
        let m = c.until_ready();
        (c, m)
    }

    fn connect(addr: SocketAddr) -> Self {
        let (c, m) = Self::connect_with(addr, &[("user", "tester"), ("database", "db1")], 0);
        assert!(matches!(m.last(), Some(B::ReadyForQuery(_))), "{m:?}");
        c
    }

    fn send(&mut self, m: F) {
        let mut b = BytesMut::new();
        m.encode(&mut b).unwrap();
        self.s.write_all(&b).unwrap();
    }

    fn recv(&mut self) -> Option<B> {
        loop {
            if let Some(m) = B::decode(&mut self.buf, &self.ctx).unwrap() {
                return Some(m);
            }
            let mut chunk = [0u8; 4096];
            let n = self.s.read(&mut chunk).unwrap_or(0);
            if n == 0 {
                return None;
            }
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    /// Messages up to and including ReadyForQuery (or the end).
    fn until_ready(&mut self) -> Vec<B> {
        let mut out = Vec::new();
        while let Some(m) = self.recv() {
            let done = matches!(m, B::ReadyForQuery(_));
            let fatal =
                matches!(&m, B::ErrorResponse(e) if e.fields.contains(&(b'S', "FATAL".into())));
            out.push(m);
            if done || fatal {
                break;
            }
        }
        out
    }

    fn query(&mut self, sql: &str) -> Vec<B> {
        self.send(F::Query(Query::new(sql.into())));
        self.until_ready()
    }
}

/// A compact text form of messages, for assertions.
fn show(ms: &[B]) -> Vec<String> {
    ms.iter()
        .map(|m| match m {
            B::RowDescription(r) => format!(
                "T {}",
                r.fields
                    .iter()
                    .map(|f| format!("{}:{}:{}", f.name, f.type_id, f.format_code))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            B::DataRow(d) => format!("D {}", fields(&d.data).join("|")),
            B::CommandComplete(c) => format!("C {}", c.tag),
            B::ReadyForQuery(r) => format!("Z {}", r.status as u8 as char),
            B::ErrorResponse(e) => {
                format!("E {} {}", field(&e.fields, b'C'), field(&e.fields, b'M'))
            }
            B::NoticeResponse(e) => {
                format!("N {} {}", field(&e.fields, b'S'), field(&e.fields, b'M'))
            }
            B::ParameterStatus(p) => format!("S {}={}", p.name, p.value),
            B::ParameterDescription(p) => format!("t {:?}", p.types),
            B::ParseComplete(_) => "1".into(),
            B::BindComplete(_) => "2".into(),
            B::NoData(_) => "n".into(),
            B::PortalSuspended(_) => "s".into(),
            B::EmptyQueryResponse(_) => "I".into(),
            other => format!("{other:?}"),
        })
        .collect()
}

fn field(f: &[(u8, String)], k: u8) -> String {
    f.iter()
        .find(|(c, _)| *c == k)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

/// DataRow fields: text as is, others as hex, NULL as "NULL".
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
        out.push(match std::str::from_utf8(v) {
            Ok(s) if s.chars().all(|c| !c.is_control()) => s.to_owned(),
            _ => format!(
                "0x{}",
                v.iter().map(|b| format!("{b:02x}")).collect::<String>()
            ),
        });
        d = rest;
    }
    out
}

#[test]
fn startup_reports_parameters() {
    let srv = start(|_| {});
    let (mut c, m) = Client::connect_with(
        srv.addr,
        &[
            ("user", "alice"),
            ("application_name", "psql"),
            ("client_encoding", "UTF8"),
        ],
        0,
    );
    let m = show(&m);
    assert_eq!(m[0], "Authentication(Ok)");
    assert!(m.contains(&"S server_version=18.0".into()), "{m:?}");
    assert!(m.contains(&"S application_name=psql".into()), "{m:?}");
    assert!(m.contains(&"S session_authorization=alice".into()), "{m:?}");
    assert!(m.iter().any(|x| x.starts_with("BackendKeyData")), "{m:?}");
    assert_eq!(m.last().unwrap(), "Z I");
    // database defaults to the user name.
    assert_eq!(
        show(&c.query("SELECT current_user, current_database()"))[1],
        "D alice|alice"
    );
    c.send(F::Terminate(Terminate::new()));
    assert!(c.recv().is_none());
}

#[test]
fn startup_failures_and_negotiation() {
    let srv = start(|c| c.max_connections = 2);
    // SSL is refused with 'N', then a normal startup works.
    let mut c = Client::raw(srv.addr);
    c.send(F::SslNegotiation(
        pgwire::messages::SslNegotiationMetaMessage::PostgresSsl(SslRequest::new()),
    ));
    let mut b = [0u8; 1];
    c.s.read_exact(&mut b).unwrap();
    assert_eq!(&b, b"N");
    c.send(F::Startup(startup(
        0,
        BTreeMap::from([("user".into(), "u".into())]),
    )));
    assert_eq!(show(&c.until_ready()).last().unwrap(), "Z I");

    let (_, m) = Client::connect_with(srv.addr, &[("database", "x")], 0);
    assert_eq!(
        show(&m),
        ["E 28000 no PostgreSQL user name specified in startup packet"]
    );
    let (_, m) = Client::connect_with(srv.addr, &[("user", "u"), ("client_encoding", "LATIN1")], 0);
    assert_eq!(
        show(&m),
        ["E 22023 invalid value for parameter \"client_encoding\": \"LATIN1\""]
    );
    let (_, m) = Client::connect_with(srv.addr, &[("user", "u"), ("bogus", "1")], 0);
    assert_eq!(
        show(&m),
        ["E 42704 unrecognized configuration parameter \"bogus\""]
    );
    // Protocol 3.2 is negotiated down to 3.0.
    let (_d, m) = Client::connect_with(srv.addr, &[("user", "u"), ("_pq_.something", "1")], 2);
    assert!(
        matches!(&m[0], B::NegotiateProtocolVersion(n) if n.newest_minor_protocol == 0
            && n.unsupported_options == ["_pq_.something"]),
        "{m:?}"
    );
    // Two connections are open (c and _d): a third is refused.
    let (_, m) = Client::connect_with(srv.addr, &[("user", "u")], 0);
    assert_eq!(show(&m), ["E 53300 sorry, too many clients already"]);
    drop(c);
    std::thread::sleep(Duration::from_millis(200));
    let (_e, m) = Client::connect_with(srv.addr, &[("user", "u")], 0);
    assert_eq!(show(&m).last().unwrap(), "Z I");
}

/// Sends a cancel request on a connection of its own; the server answers
/// by closing it.
fn send_cancel(addr: SocketAddr, pid: i32, key: i32) {
    let mut c = Client::raw(addr);
    c.send(F::CancelRequest(CancelRequest::new(
        pid,
        SecretKey::I32(key),
    )));
    assert!(c.recv().is_none(), "no answer to a cancel request");
}

#[test]
fn cancel_request() {
    let srv = start(|_| {});
    let (mut c, m) = Client::connect_with(srv.addr, &[("user", "tester")], 0);
    let (pid, key) = m
        .iter()
        .find_map(|m| match m {
            B::BackendKeyData(k) => match k.secret_key {
                SecretKey::I32(key) => Some((k.pid, key)),
                SecretKey::Bytes(_) => None,
            },
            _ => None,
        })
        .unwrap();
    // Idle: nothing happens, and the next query runs.
    send_cancel(srv.addr, pid, key);
    assert_eq!(
        show(&c.query("SELECT 1")),
        ["T ?column?:23:0", "D 1", "C SELECT 1", "Z I"]
    );

    let start = std::time::Instant::now();
    c.send(F::Query(Query::new("SELECT pg_sleep(30)".into())));
    // A wrong key or pid is ignored.
    std::thread::sleep(Duration::from_millis(300));
    send_cancel(srv.addr, pid, key.wrapping_add(1));
    send_cancel(srv.addr, pid + 1000, key);
    std::thread::sleep(Duration::from_millis(200));
    // The right key, until the statement has seen it.
    let stop = Arc::new(AtomicBool::new(false));
    let canceler = {
        let stop = stop.clone();
        let addr = srv.addr;
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                send_cancel(addr, pid, key);
                std::thread::sleep(Duration::from_millis(100));
            }
        })
    };
    let m = show(&c.until_ready());
    stop.store(true, Ordering::SeqCst);
    canceler.join().unwrap();
    assert_eq!(
        m,
        ["E 57014 canceling statement due to user request", "Z I"]
    );
    let took = start.elapsed();
    assert!(took >= Duration::from_millis(500), "{took:?}");
    assert!(took < Duration::from_secs(20), "{took:?}");
    // The session goes on.
    assert_eq!(show(&c.query("SELECT 2"))[1], "D 2");

    // statement_timeout from the configuration and SET.
    assert_eq!(
        show(&c.query("SET statement_timeout = '100ms'; SELECT pg_sleep(30)")),
        [
            "C SET",
            "E 57014 canceling statement due to statement timeout",
            "Z I"
        ]
    );
}

#[test]
fn simple_query_protocol() {
    let srv = start(|_| {});
    let mut c = Client::connect(srv.addr);
    assert_eq!(
        show(&c.query("CREATE TABLE t (id int PRIMARY KEY, name varchar(10), f float8)")),
        ["C CREATE TABLE", "Z I"]
    );
    assert_eq!(
        show(&c.query(
            "INSERT INTO t VALUES (1, 'a', 0.5), (2, NULL, 1e20); SELECT * FROM t ORDER BY id"
        )),
        [
            "C INSERT 0 2",
            "T id:23:0,name:1043:0,f:701:0",
            "D 1|a|0.5",
            "D 2|NULL|1e+20",
            "C SELECT 2",
            "Z I"
        ]
    );
    // The first error ends the string; a block fails and recovers.
    assert_eq!(
        show(&c.query("BEGIN; SELECT 1/0; SELECT 2")),
        ["C BEGIN", "E 22012 division by zero", "Z E"]
    );
    assert_eq!(
        show(&c.query("SELECT 1")),
        [
            "E 25P02 current transaction is aborted, commands ignored until end of transaction block",
            "Z E"
        ]
    );
    assert_eq!(show(&c.query("ROLLBACK")), ["C ROLLBACK", "Z I"]);
    assert_eq!(show(&c.query("")), ["I", "Z I"]);
    assert_eq!(show(&c.query("SELEC 1"))[1], "Z I");
    assert_eq!(
        show(&c.query("BEGIN; BEGIN")),
        [
            "C BEGIN",
            "N WARNING there is already a transaction in progress",
            "C BEGIN",
            "Z T"
        ]
    );
    assert_eq!(show(&c.query("COMMIT")), ["C COMMIT", "Z I"]);
    assert_eq!(
        show(&c.query("SET application_name = 'x'; SHOW application_name")),
        [
            "C SET",
            "S application_name=x",
            "T application_name:25:0",
            "D x",
            "C SHOW",
            "Z I"
        ]
    );
    // Sessions see each other in pg_stat_activity.
    let mut d = Client::connect(srv.addr);
    let m = show(&d.query(
        "SELECT usename, datname, application_name, state, client_addr FROM pg_stat_activity ORDER BY pid",
    ));
    assert_eq!(
        m[1..3],
        [
            "D tester|db1|x|idle|127.0.0.1",
            "D tester|db1||active|127.0.0.1"
        ]
    );
}

#[test]
fn extended_query_protocol() {
    let srv = start(|_| {});
    let mut c = Client::connect(srv.addr);
    c.query("CREATE TABLE t (id int PRIMARY KEY, name text)");
    // Unnamed statement, text parameters, unspecified types.
    c.send(F::Parse(Parse::new(
        None,
        "INSERT INTO t VALUES ($1, $2)".into(),
        vec![],
    )));
    for (id, name) in [("1", Some("a")), ("2", None), ("3", Some("c"))] {
        c.send(F::Bind(Bind::new(
            None,
            None,
            vec![],
            vec![Some(Bytes::from(id)), name.map(Bytes::from)],
            vec![],
        )));
        c.send(F::Execute(Execute::new(None, 0)));
    }
    c.send(F::Sync(SyncMsg::new()));
    assert_eq!(
        show(&c.until_ready()),
        [
            "1",
            "2",
            "C INSERT 0 1",
            "2",
            "C INSERT 0 1",
            "2",
            "C INSERT 0 1",
            "Z I"
        ]
    );

    // Named statement with a declared int4 parameter sent in binary;
    // results in binary for column 0 only... (one code: all binary).
    c.send(F::Parse(Parse::new(
        Some("q".into()),
        "SELECT id, name FROM t WHERE id >= $1 ORDER BY id".into(),
        vec![23],
    )));
    c.send(F::Describe(Describe::new(b'S', Some("q".into()))));
    c.send(F::Bind(Bind::new(
        Some("p".into()),
        Some("q".into()),
        vec![1],
        vec![Some(Bytes::copy_from_slice(&1i32.to_be_bytes()))],
        vec![1, 0],
    )));
    c.send(F::Describe(Describe::new(b'P', Some("p".into()))));
    c.send(F::Execute(Execute::new(Some("p".into()), 2)));
    c.send(F::Execute(Execute::new(Some("p".into()), 2)));
    c.send(F::Sync(SyncMsg::new()));
    assert_eq!(
        show(&c.until_ready()),
        [
            "1",
            "t [23]",
            "T id:23:0,name:25:0",
            "2",
            "T id:23:1,name:25:0",
            "D 0x00000001|a",
            "D 0x00000002|NULL",
            "s",
            "D 0x00000003|c",
            "C SELECT 1",
            "Z I"
        ]
    );

    // Describe of a statement without rows; an error skips to Sync.
    c.send(F::Parse(Parse::new(
        Some("ins".into()),
        "INSERT INTO t VALUES ($1)".into(),
        vec![],
    )));
    c.send(F::Describe(Describe::new(b'S', Some("ins".into()))));
    c.send(F::Bind(Bind::new(
        None,
        Some("ins".into()),
        vec![],
        vec![],
        vec![],
    )));
    c.send(F::Execute(Execute::new(None, 0)));
    c.send(F::Sync(SyncMsg::new()));
    assert_eq!(
        show(&c.until_ready()),
        [
            "1",
            "t [25]",
            "n",
            "E 08P01 bind message supplies 0 parameters, but prepared statement \"ins\" requires 1",
            "Z I"
        ]
    );
    // A duplicate key in a block fails it; Sync reports the state.
    c.query("BEGIN");
    c.send(F::Bind(Bind::new(
        None,
        Some("ins".into()),
        vec![],
        vec![Some(Bytes::from("1"))],
        vec![],
    )));
    c.send(F::Execute(Execute::new(None, 0)));
    c.send(F::Execute(Execute::new(None, 0)));
    c.send(F::Sync(SyncMsg::new()));
    let m = show(&c.until_ready());
    assert_eq!(m[0], "2");
    assert!(m[1].starts_with("E 23505"), "{m:?}");
    assert_eq!(m[2], "Z E");
    assert_eq!(show(&c.query("ROLLBACK")), ["C ROLLBACK", "Z I"]);
    assert_eq!(show(&c.query("SELECT count(*) FROM t"))[1], "D 3");

    // Outside a block, Executes up to Sync share an implicit transaction:
    // the error rolls back the insert of 4 before it, and other sessions
    // see nothing until Sync commits.
    let exec_ins = |c: &mut Client, id: &str| {
        c.send(F::Bind(Bind::new(
            None,
            Some("ins".into()),
            vec![],
            vec![Some(Bytes::from(id.to_owned()))],
            vec![],
        )));
        c.send(F::Execute(Execute::new(None, 0)));
    };
    exec_ins(&mut c, "4");
    exec_ins(&mut c, "1");
    c.send(F::Sync(SyncMsg::new()));
    let m = show(&c.until_ready());
    assert!(m[3].starts_with("E 23505"), "{m:?}");
    assert_eq!(m[4], "Z I");
    let mut d = Client::connect(srv.addr);
    exec_ins(&mut c, "4");
    c.send(F::Flush(pgwire::messages::extendedquery::Flush::new()));
    assert_eq!(
        show(&[c.recv().unwrap(), c.recv().unwrap()]),
        ["2", "C INSERT 0 1"]
    );
    assert_eq!(show(&d.query("SELECT count(*) FROM t"))[1], "D 3");
    c.send(F::Sync(SyncMsg::new()));
    assert_eq!(show(&c.until_ready()), ["Z I"]);
    assert_eq!(show(&d.query("SELECT count(*) FROM t"))[1], "D 4");
}

#[test]
fn shutdown_terminates_connections() {
    let srv = start(|_| {});
    let mut c = Client::connect(srv.addr);
    c.query("BEGIN");
    drop(srv);
    let m = show(&c.until_ready());
    assert_eq!(
        m,
        ["E 57P01 terminating connection due to administrator command"]
    );
    assert!(c.recv().is_none());
}

/// The `tidemark` binary: initdb, server, SIGTERM, and a restart that keeps
/// the data.
#[test]
fn binary_initdb_server_and_sigterm() {
    use std::process::{Command, Stdio};
    let bin = env!("CARGO_BIN_EXE_tidemark");
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = dir.path().join("data");
    let st = Command::new(bin)
        .args(["initdb", "-U", "tester", "-D"])
        .arg(&data)
        .output()
        .unwrap();
    assert!(st.status.success(), "{st:?}");
    assert!(data.join("tidemark.conf").exists());
    assert!(data.join(ACCESS_FILE).exists());
    let again = Command::new(bin)
        .args(["initdb", "-D"])
        .arg(&data)
        .output()
        .unwrap();
    assert!(!again.status.success());

    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let run = |sql: &[&str]| -> Vec<Vec<String>> {
        let child = Command::new(bin)
            .args(["server", "-D"])
            .arg(&data)
            .args([
                "-c",
                &format!("port={port}"),
                "-c",
                "listen_addresses=127.0.0.1",
            ])
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        // Killed if an assertion fails, so no server outlives the test.
        struct Reap(std::process::Child);
        impl Drop for Reap {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let mut child = Reap(child);
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while TcpStream::connect(addr).is_err() {
            assert!(std::time::Instant::now() < deadline, "server did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
        let mut c = Client::connect(addr);
        let out = sql.iter().map(|q| show(&c.query(q))).collect();
        let kill = Command::new("kill")
            .args(["-TERM", &child.0.id().to_string()])
            .status()
            .unwrap();
        assert!(kill.success());
        assert_eq!(
            show(&c.until_ready()),
            ["E 57P01 terminating connection due to administrator command"]
        );
        assert!(child.0.wait().unwrap().success());
        out
    };
    let r = run(&[
        "CREATE TABLE t (a int PRIMARY KEY, b text)",
        "INSERT INTO t VALUES (1, 'one'), (2, 'two')",
    ]);
    assert_eq!(r[1], ["C INSERT 0 2", "Z I"]);
    let r = run(&["SELECT * FROM t ORDER BY a"]);
    assert_eq!(r[0][1..3], ["D 1|one", "D 2|two"]);
}

/// Connects as `user` with `password` by SCRAM-SHA-256; the messages
/// after the exchange (up to ReadyForQuery or FATAL).
fn scram_connect(addr: SocketAddr, user: &str, password: &str) -> (Client, Vec<B>) {
    let mut c = Client::raw(addr);
    c.send(F::Startup(startup(
        0,
        BTreeMap::from([("user".into(), user.into())]),
    )));
    match c.recv() {
        Some(B::Authentication(Authentication::SASL(m))) => assert_eq!(m, ["SCRAM-SHA-256"]),
        other => return (c, other.into_iter().collect()),
    }
    let mut scram = ScramClient::new(password).unwrap();
    c.send(F::PasswordMessageFamily(
        PasswordMessageFamily::SASLInitialResponse(SASLInitialResponse::new(
            "SCRAM-SHA-256".into(),
            Some(Bytes::from(scram.client_first())),
        )),
    ));
    let Some(B::Authentication(Authentication::SASLContinue(first))) = c.recv() else {
        panic!("expected SASLContinue");
    };
    let last = scram
        .server_first(std::str::from_utf8(&first).unwrap())
        .unwrap();
    c.send(F::PasswordMessageFamily(
        PasswordMessageFamily::SASLResponse(SASLResponse::new(Bytes::from(last))),
    ));
    let mut m = c.until_ready();
    if let Some(B::Authentication(Authentication::SASLFinal(v))) = m.first() {
        scram.server_final(std::str::from_utf8(v).unwrap()).unwrap();
        m.remove(0);
    }
    (c, m)
}

#[test]
fn scram_authentication() {
    let srv = start_with(|_| {}, Some("all loopback scram-sha-256\n"));
    let (mut c, m) = scram_connect(srv.addr, "carol", "secret");
    let m = show(&m);
    assert_eq!(m[0], "Authentication(Ok)");
    assert!(m.contains(&"S is_superuser=off".into()), "{m:?}");
    assert!(m.contains(&"S session_authorization=carol".into()), "{m:?}");
    assert_eq!(show(&c.query("SELECT current_user"))[1], "D carol");
    // A wrong password, a user without one, and a user that does not
    // exist all fail the same way.
    for (user, pw) in [("carol", "wrong"), ("alice", "x"), ("nobody", "x")] {
        let (_, m) = scram_connect(srv.addr, user, pw);
        assert_eq!(
            show(&m),
            [format!(
                "E 28P01 password authentication failed for user \"{user}\""
            )],
            "{user}"
        );
    }
    // The right password of a role that cannot log in.
    let (_, m) = scram_connect(srv.addr, "nologin", "pw");
    assert_eq!(
        show(&m),
        ["E 28000 role \"nologin\" is not permitted to log in"]
    );
    // A client that leaves when asked for a password (psql does, to
    // prompt) ends the attempt quietly.
    let mut quit = Client::raw(srv.addr);
    quit.send(F::Startup(startup(
        0,
        BTreeMap::from([("user".into(), "carol".into())]),
    )));
    assert!(matches!(
        quit.recv(),
        Some(B::Authentication(Authentication::SASL(_)))
    ));
    drop(quit);
    let (_c2, m) = scram_connect(srv.addr, "carol", "secret");
    assert_eq!(show(&m).last().unwrap(), "Z I");
}

#[test]
fn access_rules() {
    let srv = start_with(
        |_| {},
        Some("u  loopback  reject\nnologin all trust\nall 127.0.0.1 trust\n"),
    );
    let (_, m) = Client::connect_with(srv.addr, &[("user", "u"), ("database", "d")], 0);
    assert_eq!(
        show(&m),
        [
            "E 28000 access.conf rejects connection for host \"127.0.0.1\", user \"u\", database \"d\""
        ]
    );
    let (_, m) = Client::connect_with(srv.addr, &[("user", "nobody")], 0);
    assert_eq!(show(&m), ["E 28000 role \"nobody\" does not exist"]);
    let (_, m) = Client::connect_with(srv.addr, &[("user", "nologin")], 0);
    assert_eq!(
        show(&m),
        ["E 28000 role \"nologin\" is not permitted to log in"]
    );
    let (_, m) = Client::connect_with(srv.addr, &[("user", "tester")], 0);
    let m = show(&m);
    assert!(m.contains(&"S is_superuser=on".into()), "{m:?}");
    assert_eq!(m.last().unwrap(), "Z I");

    // An edit applies to the next connection.
    let path = srv.dir.path().join(ACCESS_FILE);
    std::fs::write(&path, "all 10.0.0.0/8 trust\n").unwrap();
    let (_, m) = Client::connect_with(srv.addr, &[("user", "alice")], 0);
    assert_eq!(
        show(&m),
        ["E 28000 no access.conf entry for host \"127.0.0.1\", user \"alice\", database \"alice\""]
    );
    // A broken edit keeps the previous rules.
    std::fs::write(&path, "all loopback trust maybe\n").unwrap();
    let (_, m) = Client::connect_with(srv.addr, &[("user", "alice")], 0);
    assert!(
        show(&m)[0].starts_with("E 28000 no access.conf entry"),
        "{m:?}"
    );
    std::fs::write(&path, "all loopback trust\n").unwrap();
    let (_, m) = Client::connect_with(srv.addr, &[("user", "alice")], 0);
    assert_eq!(show(&m).last().unwrap(), "Z I");
}
