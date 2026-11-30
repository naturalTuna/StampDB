//! The server with a real psql (libpq), simple and extended protocol.
//! Ignored by default: run with the path of a PostgreSQL 18 psql, e.g.
//! `TIDEMARK_PSQL=$HOME/pg18/bin/psql cargo test --test psql -- --ignored`.

use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const SCRIPT: &str = r"
CREATE TABLE acct (id int PRIMARY KEY, owner text NOT NULL, bal int CHECK (bal >= 0));
INSERT INTO acct VALUES (1, 'kim', 100), (2, 'lee', 50);
UPDATE acct SET bal = bal - 70 WHERE id = 2;
SELECT id, owner, bal + $1 AS more FROM acct WHERE id >= $2 ORDER BY id \bind 1000 1 \g
SELECT owner FROM acct WHERE id = $1 \parse q1
\bind_named q1 2 \g
SELECT current_user, current_database();
";

#[test]
#[ignore = "needs TIDEMARK_PSQL"]
fn psql_session() {
    let Ok(psql) = std::env::var("TIDEMARK_PSQL") else {
        panic!("set TIDEMARK_PSQL to a psql binary");
    };
    let bin = env!("CARGO_BIN_EXE_tidemark");
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = dir.path().join("data");
    assert!(
        Command::new(bin)
            .args(["initdb", "-D"])
            .arg(&data)
            .status()
            .unwrap()
            .success()
    );
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string();
    let mut server = Command::new(bin)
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
    let deadline = Instant::now() + Duration::from_secs(20);
    while std::net::TcpStream::connect(format!("127.0.0.1:{port}")).is_err() {
        assert!(Instant::now() < deadline, "server did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut child = Command::new(&psql)
        .args([
            "-X",
            "-A",
            "-t",
            "-h",
            "127.0.0.1",
            "-p",
            &port,
            "-U",
            "alice",
            "-d",
            "shop",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(SCRIPT.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    let _ = Command::new("kill")
        .args(["-TERM", &server.id().to_string()])
        .status();
    assert!(server.wait().unwrap().success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        stdout.lines().filter(|l| !l.is_empty()).collect::<Vec<_>>(),
        [
            "CREATE TABLE",
            "INSERT 0 2",
            "1|kim|1100",
            "2|lee|1050",
            "lee",
            "alice|shop"
        ],
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("violates check constraint \"acct_bal_check\""),
        "{stderr}"
    );
}
