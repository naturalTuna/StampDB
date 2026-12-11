//! The server with a real psql (libpq): SCRAM-SHA-256 login, simple and
//! extended protocol, role management, SHOW TABLES/DESCRIBE, cancel (Ctrl-C). Ignored by default: run with the
//! path of a PostgreSQL 18 psql, e.g.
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
CREATE USER bob PASSWORD 'b0b-secret';
SHOW TABLES;
DESCRIBE acct;
SELECT constraint_name, definition FROM tm_constraints ORDER BY 1 \bind \g
";

/// Runs `script` through psql as `user` with `password`; returns the
/// non-empty stdout lines and stderr.
fn run_psql(
    psql: &str,
    port: &str,
    user: &str,
    password: &str,
    script: &str,
) -> (Vec<String>, String) {
    let mut child = Command::new(psql)
        .args([
            "-X",
            "-A",
            "-t",
            "-h",
            "127.0.0.1",
            "-p",
            port,
            "-U",
            user,
            "-d",
            "shop",
        ])
        .env("PGPASSWORD", password)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    let lines = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect();
    (lines, String::from_utf8_lossy(&out.stderr).into_owned())
}

#[test]
#[ignore = "needs TIDEMARK_PSQL"]
fn psql_session() {
    let Ok(psql) = std::env::var("TIDEMARK_PSQL") else {
        panic!("set TIDEMARK_PSQL to a psql binary");
    };
    let bin = env!("CARGO_BIN_EXE_tidemark");
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = dir.path().join("data");
    let pwfile = dir.path().join("pw");
    std::fs::write(&pwfile, "al1ce-secret\n").unwrap();
    assert!(
        Command::new(bin)
            .args([
                "initdb",
                "-U",
                "alice",
                "--auth",
                "scram-sha-256",
                "--pwfile"
            ])
            .arg(&pwfile)
            .arg("-D")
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
    let (alice, alice_err) = run_psql(&psql, &port, "alice", "al1ce-secret", SCRIPT);
    let (bob, bob_err) = run_psql(
        &psql,
        &port,
        "bob",
        "b0b-secret",
        "SELECT current_user, owner FROM acct ORDER BY id;\nDROP ROLE alice;\n",
    );
    let (_, wrong_err) = run_psql(&psql, &port, "bob", "wrong", "SELECT 1;\n");
    let (_, ghost_err) = run_psql(&psql, &port, "ghost", "wrong", "SELECT 1;\n");
    // Ctrl-C: psql sends a cancel request on a new connection.
    let started = Instant::now();
    let sleeper = Command::new(&psql)
        .args([
            "-X",
            "-h",
            "127.0.0.1",
            "-p",
            &port,
            "-U",
            "bob",
            "-d",
            "shop",
        ])
        .args(["-c", "SELECT pg_sleep(60)"])
        .env("PGPASSWORD", "b0b-secret")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(1000));
    let _ = Command::new("kill")
        .args(["-INT", &sleeper.id().to_string()])
        .status();
    let canceled = sleeper.wait_with_output().unwrap();
    let cancel_err = String::from_utf8_lossy(&canceled.stderr).into_owned();
    assert!(started.elapsed() < Duration::from_secs(30), "not canceled");
    let _ = Command::new("kill")
        .args(["-TERM", &server.id().to_string()])
        .status();
    assert!(server.wait().unwrap().success());
    assert!(
        cancel_err.contains("ERROR:  canceling statement due to user request"),
        "{cancel_err}"
    );
    assert_eq!(
        alice,
        [
            "CREATE TABLE",
            "INSERT 0 2",
            "1|kim|1100",
            "2|lee|1050",
            "lee",
            "alice|shop",
            "CREATE ROLE",
            "acct",
            "id|integer|t|",
            "owner|text|t|",
            "bal|integer|f|",
            "acct_bal_check|CHECK (bal >= 0)",
            "acct_pkey|PRIMARY KEY (id)"
        ],
        "stderr: {alice_err}"
    );
    assert!(
        alice_err.contains("violates check constraint \"acct_bal_check\""),
        "{alice_err}"
    );
    assert_eq!(bob, ["bob|kim", "bob|lee"], "stderr: {bob_err}");
    assert!(
        bob_err.contains("permission denied to drop role"),
        "{bob_err}"
    );
    // A wrong password and an unknown user fail the same way.
    for err in [wrong_err, ghost_err] {
        assert!(
            err.contains("password authentication failed for user"),
            "{err}"
        );
    }
}
