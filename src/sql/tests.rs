use std::sync::Arc;
use std::time::Duration;

use super::datum::format_value;
use super::error::code;
use super::plan;
use super::*;
use crate::buffer::SingleModeFlush;
use crate::lock::WaitPolicy;
use crate::storage::backend::FenceToken;
use crate::storage::mem::MemBackend;
use crate::wal::{Engine, WalConfig};

const FENCE: FenceToken = FenceToken::new(1);

fn cfg() -> WalConfig {
    WalConfig {
        timeline: 1,
        segment_size: 256 * 1024,
    }
}

pub(super) fn db() -> Arc<Database> {
    let mem = Arc::new(MemBackend::default());
    crate::catalog::initdb(mem.clone(), Arc::new(SingleModeFlush::new(FENCE)), cfg()).unwrap();
    let engine =
        Arc::new(Engine::start(mem, Arc::new(SingleModeFlush::new(FENCE)), cfg(), 128).unwrap());
    Database::new(
        engine,
        WaitPolicy {
            lock_timeout: Some(Duration::from_secs(10)),
            deadlock_timeout: Duration::from_millis(100),
        },
    )
    .unwrap()
}

/// Rows of the last statement, values in text form (NULL as "NULL").
pub(super) fn q(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let r = s
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e} ({})", e.code));
    r.last()
        .unwrap()
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| format_value(v).unwrap_or_else(|| "NULL".to_owned()))
                .collect()
        })
        .collect()
}

pub(super) fn ok(s: &mut Session, sql: &str) -> String {
    let r = s
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e} ({})", e.code));
    r.last().unwrap().tag.clone()
}

pub(super) fn fails(s: &mut Session, sql: &str) -> SqlError {
    match s.execute(sql) {
        Ok(r) => panic!("{sql}: expected an error, got {r:?}"),
        Err(e) => e,
    }
}

pub(super) fn rows(v: &[&[&str]]) -> Vec<Vec<String>> {
    v.iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect()
}

#[test]
fn select_without_from() {
    let db = db();
    let mut s = db.session();
    assert_eq!(
        q(
            &mut s,
            "SELECT 1, 'a', 1 + 2 * 3, 7 / 2, NULL, -7 % 3, 2.5::float8 * 2"
        ),
        rows(&[&["1", "a", "7", "3", "NULL", "-1", "5"]])
    );
    let r = s
        .execute("SELECT 1 AS x, 'a' || 1, 2::int8, CAST('3' AS integer), lower('AbC')")
        .unwrap();
    let names: Vec<&str> = r[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["x", "?column?", "int8", "int4", "lower"]);
    assert_eq!(
        q(
            &mut s,
            "SELECT 1 < 2, 'a' < 'b', NULL = NULL, 1 IN (2, 3, NULL), 3 BETWEEN 1 AND 5"
        ),
        rows(&[&["t", "t", "NULL", "NULL", "t"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT CASE WHEN 1 > 2 THEN 'x' ELSE 'y' END, COALESCE(NULL, 2), NULLIF(1, 1), abs(-3)"
        ),
        rows(&[&["y", "2", "NULL", "3"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT -2147483648, 2147483648, 1.5::float8 > 1, 'ab' LIKE 'a%'"
        ),
        rows(&[&["-2147483648", "2147483648", "t", "t"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT TIMESTAMP '2024-01-02 03:04:05.5', 1e3::float8, true::text"
        ),
        rows(&[&["2024-01-02 03:04:05.5", "1000", "true"]])
    );
}

#[test]
fn expression_errors_have_sqlstates() {
    let db = db();
    let mut s = db.session();
    assert_eq!(fails(&mut s, "SELECT 1 / 0").code, code::DIVISION_BY_ZERO);
    assert_eq!(
        fails(&mut s, "SELECT 2147483647 + 1").code,
        code::NUMERIC_VALUE_OUT_OF_RANGE
    );
    assert_eq!(
        fails(&mut s, "SELECT 1 + 'a'").code,
        code::INVALID_TEXT_REPRESENTATION
    );
    let e = fails(&mut s, "SELECT 1 = true");
    assert_eq!(e.code, code::UNDEFINED_FUNCTION);
    assert_eq!(e.message, "operator does not exist: integer = boolean");
    assert_eq!(fails(&mut s, "SELECT 1 / 0.0").code, code::DIVISION_BY_ZERO);
    assert_eq!(
        fails(&mut s, "SELECT 'NaN'::numeric::int4").code,
        code::FEATURE_NOT_SUPPORTED
    );
    assert_eq!(
        fails(&mut s, "SELECT 10::numeric(1, 0)").code,
        code::NUMERIC_VALUE_OUT_OF_RANGE
    );
    assert_eq!(
        fails(&mut s, "SELECT 'x'::numeric").code,
        code::INVALID_TEXT_REPRESENTATION
    );
    assert_eq!(
        fails(&mut s, "SELECT 1::numeric(1001, 0)").code,
        code::INVALID_PARAMETER_VALUE
    );
    assert_eq!(fails(&mut s, "SELECT x").code, code::UNDEFINED_COLUMN);
    assert_eq!(
        fails(&mut s, "SELECT * FROM nope").code,
        code::UNDEFINED_TABLE
    );
    assert_eq!(fails(&mut s, "SELEC 1").code, code::SYNTAX_ERROR);
    assert_eq!(
        fails(&mut s, "SELECT 1 WHERE 1").code,
        code::DATATYPE_MISMATCH
    );
    assert_eq!(
        fails(&mut s, "SELECT 'x'::integer").code,
        code::INVALID_TEXT_REPRESENTATION
    );
}

#[test]
fn create_insert_select() {
    let db = db();
    let mut s = db.session();
    assert_eq!(
        ok(
            &mut s,
            "CREATE TABLE t (id INT, name TEXT, score FLOAT8, v VARCHAR(3))"
        ),
        "CREATE TABLE"
    );
    assert_eq!(
        ok(
            &mut s,
            "INSERT INTO t VALUES (1, 'a', 1.5, 'x'), (2, 'b', NULL, 'yy'), (3, NULL, 2, NULL)"
        ),
        "INSERT 0 3"
    );
    assert_eq!(
        ok(&mut s, "INSERT INTO t (name, id) VALUES ('d', 4)"),
        "INSERT 0 1"
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM t ORDER BY id"),
        rows(&[
            &["1", "a", "1.5", "x"],
            &["2", "b", "NULL", "yy"],
            &["3", "NULL", "2", "NULL"],
            &["4", "d", "NULL", "NULL"],
        ])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, score * 2 AS s2 FROM t WHERE score IS NOT NULL ORDER BY s2 DESC"
        ),
        rows(&[&["3", "4"], &["1", "3"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT name FROM t ORDER BY name DESC LIMIT 2 OFFSET 1"
        ),
        rows(&[&["d"], &["b"]]),
        "NULLs first when descending"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t.id FROM t AS t WHERE t.name IN ('a', 'b') ORDER BY 1"
        ),
        rows(&[&["1"], &["2"]])
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t ORDER BY score NULLS FIRST, id"),
        rows(&[&["2"], &["4"], &["1"], &["3"]])
    );
    // Assignment casts and errors.
    let e = fails(&mut s, "INSERT INTO t (v) VALUES ('toolong')");
    assert_eq!(e.code, code::STRING_DATA_RIGHT_TRUNCATION);
    let e = fails(&mut s, "INSERT INTO t (id) VALUES (true)");
    assert_eq!(e.code, code::DATATYPE_MISMATCH);
    assert_eq!(
        e.message,
        "column \"id\" is of type integer but expression is of type boolean"
    );
    assert_eq!(
        fails(&mut s, "INSERT INTO t (id, name) VALUES (1)").code,
        code::SYNTAX_ERROR
    );
    ok(&mut s, "INSERT INTO t (id, v) VALUES (2.6, 'ab ')");
    assert_eq!(
        q(&mut s, "SELECT v FROM t WHERE id = 3 AND v IS NOT NULL"),
        rows(&[&["ab "]])
    );
    // INSERT ... SELECT doubles the table; the scan does not see its own rows.
    assert_eq!(ok(&mut s, "INSERT INTO t SELECT * FROM t"), "INSERT 0 5");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["10"]]));
}

#[test]
fn aggregates_and_grouping() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE g (k TEXT, n INT, f FLOAT8)");
    ok(
        &mut s,
        "INSERT INTO g VALUES ('a', 1, 0.5), ('a', 2, 1.5), ('b', 5, NULL), ('b', NULL, 2), (NULL, 7, 1)",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT k, count(*), count(n), sum(n), min(n), max(f), avg(f) FROM g GROUP BY k ORDER BY k"
        ),
        rows(&[
            &["a", "2", "2", "3", "1", "1.5", "1"],
            &["b", "2", "1", "5", "5", "2", "2"],
            &["NULL", "1", "1", "7", "7", "1", "1"],
        ])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*), sum(n), max(k) FROM g WHERE n > 100"
        ),
        rows(&[&["0", "NULL", "NULL"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT k, sum(n) + 1 AS s FROM g GROUP BY 1 HAVING count(*) > 1 ORDER BY s DESC"
        ),
        rows(&[&["b", "6"], &["a", "4"]])
    );
    assert_eq!(
        q(&mut s, "SELECT count(DISTINCT k), count(k) FROM g"),
        rows(&[&["2", "4"]])
    );
    assert_eq!(
        q(&mut s, "SELECT DISTINCT k FROM g ORDER BY k"),
        rows(&[&["a"], &["b"], &["NULL"]])
    );
    assert_eq!(
        q(&mut s, "SELECT k FROM g GROUP BY k ORDER BY max(n) LIMIT 1"),
        rows(&[&["a"]])
    );
    let e = fails(&mut s, "SELECT k, n FROM g GROUP BY k");
    assert_eq!(e.code, code::GROUPING_ERROR);
    assert_eq!(
        e.message,
        "column \"g.n\" must appear in the GROUP BY clause or be used in an aggregate function"
    );
    assert_eq!(
        fails(&mut s, "SELECT k FROM g WHERE count(*) > 1").code,
        code::GROUPING_ERROR
    );
    assert_eq!(
        fails(&mut s, "SELECT sum(count(*)) FROM g").code,
        code::GROUPING_ERROR
    );
    assert_eq!(
        fails(&mut s, "SELECT avg(k) FROM g").code,
        code::UNDEFINED_FUNCTION
    );
    assert_eq!(
        fails(&mut s, "SELECT DISTINCT k FROM g ORDER BY n").code,
        code::INVALID_COLUMN_REFERENCE
    );
}

#[test]
fn joins() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE a (id INT, x TEXT)");
    ok(&mut s, "CREATE TABLE b (aid INT, y TEXT)");
    ok(
        &mut s,
        "INSERT INTO a VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    );
    ok(
        &mut s,
        "INSERT INTO b VALUES (1, 'p'), (1, 'q'), (3, 'r'), (9, 's'), (NULL, 't')",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT a.x, b.y FROM a JOIN b ON a.id = b.aid ORDER BY 1, 2"
        ),
        rows(&[&["one", "p"], &["one", "q"], &["three", "r"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT x, y FROM a LEFT JOIN b ON id = aid AND y <> 'q' ORDER BY id, y"
        ),
        rows(&[&["one", "p"], &["two", "NULL"], &["three", "r"]])
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM a, b"), rows(&[&["15"]]));
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM a CROSS JOIN b WHERE a.id < b.aid"
        ),
        rows(&[&["5"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT a.x, count(b.y) FROM a LEFT JOIN b ON a.id = b.aid GROUP BY a.x ORDER BY a.x"
        ),
        rows(&[&["one", "2"], &["three", "1"], &["two", "0"]])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT p.x FROM a p JOIN a q ON p.id = q.id + 1 ORDER BY 1"
        ),
        rows(&[&["three"], &["two"]])
    );
    assert_eq!(
        fails(&mut s, "SELECT id FROM a, a").code,
        code::DUPLICATE_ALIAS
    );
    ok(&mut s, "CREATE TABLE c (id INT)");
    assert_eq!(
        fails(&mut s, "SELECT id FROM a, c").code,
        code::AMBIGUOUS_COLUMN
    );
}

#[test]
fn transaction_blocks() {
    let db = db();
    let mut s = db.session();
    let mut other = db.session();
    ok(&mut s, "CREATE TABLE t (id INT)");
    assert_eq!(ok(&mut s, "BEGIN"), "BEGIN");
    assert_eq!(s.status(), 'T');
    ok(&mut s, "INSERT INTO t VALUES (1)");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["1"]]));
    assert_eq!(q(&mut other, "SELECT count(*) FROM t"), rows(&[&["0"]]));
    assert_eq!(ok(&mut s, "ROLLBACK"), "ROLLBACK");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));

    // An error fails the block until ROLLBACK; COMMIT then rolls back.
    ok(&mut s, "BEGIN");
    ok(&mut s, "INSERT INTO t VALUES (1)");
    assert_eq!(fails(&mut s, "SELECT 1/0").code, code::DIVISION_BY_ZERO);
    assert_eq!(s.status(), 'E');
    assert_eq!(
        fails(&mut s, "SELECT 1").code,
        code::IN_FAILED_SQL_TRANSACTION
    );
    assert_eq!(ok(&mut s, "COMMIT"), "ROLLBACK");
    assert_eq!(s.status(), 'I');
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));

    // DDL is transactional.
    ok(&mut s, "BEGIN");
    ok(&mut s, "CREATE TABLE u (x INT)");
    ok(&mut s, "INSERT INTO u VALUES (1)");
    ok(&mut s, "DROP TABLE t");
    ok(&mut s, "ROLLBACK");
    assert_eq!(fails(&mut s, "SELECT * FROM u").code, code::UNDEFINED_TABLE);
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));

    // Snapshot isolation keeps the first snapshot; read committed does not.
    ok(&mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));
    ok(&mut other, "INSERT INTO t VALUES (5)");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));
    ok(&mut s, "COMMIT");
    ok(&mut s, "BEGIN");
    ok(&mut s, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["1"]]));
    ok(&mut other, "INSERT INTO t VALUES (6)");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["2"]]));
    assert_eq!(
        fails(&mut s, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").code,
        code::ACTIVE_SQL_TRANSACTION
    );
    ok(&mut s, "ROLLBACK");
    assert_eq!(
        fails(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE").code,
        code::FEATURE_NOT_SUPPORTED
    );
}

#[test]
fn implicit_transactions() {
    let db = db();
    let mut s = db.session();
    let mut other = db.session();
    ok(&mut s, "CREATE TABLE t (id INT PRIMARY KEY)");

    // An error rolls back the statements before it in the same message,
    // and leaves the session idle (not a failed block).
    let e = fails(&mut s, "INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)");
    assert_eq!(e.code, code::UNIQUE_VIOLATION);
    assert_eq!(s.status(), 'I');
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));

    // Later statements see earlier ones; nothing is visible to others
    // until the message ends.
    assert_eq!(
        q(&mut s, "INSERT INTO t VALUES (1); SELECT count(*) FROM t"),
        rows(&[&["1"]])
    );
    assert_eq!(q(&mut other, "SELECT count(*) FROM t"), rows(&[&["1"]]));
    s.begin_group(false);
    s.run(&super::session::parse("INSERT INTO t VALUES (2)").unwrap()[0])
        .unwrap();
    assert_eq!(s.status(), 'T');
    assert_eq!(q(&mut other, "SELECT count(*) FROM t"), rows(&[&["1"]]));
    s.end_group(true).unwrap();
    assert_eq!(s.status(), 'I');
    assert_eq!(q(&mut other, "SELECT count(*) FROM t"), rows(&[&["2"]]));

    // COMMIT and ROLLBACK end the implicit transaction with a warning;
    // what follows starts a new one.
    let r = s
        .execute("INSERT INTO t VALUES (3); ROLLBACK; INSERT INTO t VALUES (4)")
        .unwrap();
    assert_eq!(
        r[1].notices,
        ["WARNING: there is no transaction in progress"]
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t ORDER BY id"),
        rows(&[&["1"], &["2"], &["4"]])
    );
    assert!(
        s.execute("INSERT INTO t VALUES (5); COMMIT; INSERT INTO t VALUES (5)")
            .is_err()
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["4"]]));

    // BEGIN turns it into a block that outlives the message.
    let r = s.execute("INSERT INTO t VALUES (6); BEGIN").unwrap();
    assert_eq!(r[1].tag, "BEGIN");
    assert_eq!(s.status(), 'T');
    ok(&mut s, "INSERT INTO t VALUES (7)");
    ok(&mut s, "ROLLBACK");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["4"]]));

    // SET TRANSACTION in a multi-statement message applies to it.
    assert_eq!(
        q(
            &mut s,
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SHOW transaction_isolation"
        ),
        rows(&[&["repeatable read"]])
    );

    // Commands that cannot run in a block are refused in a
    // multi-statement message, even first, and roll back the rest.
    for sql in [
        "VACUUM t; SELECT 1",
        "INSERT INTO t VALUES (8); VACUUM t",
        "SELECT 1; SELECT tidemark_base_backup('x')",
    ] {
        assert_eq!(
            fails(&mut s, sql).code,
            code::ACTIVE_SQL_TRANSACTION,
            "{sql}"
        );
        assert_eq!(s.status(), 'I');
    }
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["4"]]));
    ok(&mut s, "VACUUM t");
}

#[test]
fn ddl_statements() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a INT, b TEXT)");
    assert_eq!(
        fails(&mut s, "CREATE TABLE t (a INT)").code,
        code::DUPLICATE_TABLE
    );
    let r = s.execute("CREATE TABLE IF NOT EXISTS t (a INT)").unwrap();
    assert_eq!(r[0].notices.len(), 1);
    assert_eq!(
        fails(&mut s, "CREATE TABLE d (a INT, a INT)").code,
        code::DUPLICATE_COLUMN
    );
    assert_eq!(
        fails(&mut s, "CREATE TABLE d (a NUMERIC(3, 1001))").code,
        code::INVALID_PARAMETER_VALUE
    );
    assert_eq!(
        fails(&mut s, "CREATE TEMPORARY TABLE d (a INT)").code,
        code::FEATURE_NOT_SUPPORTED
    );
    ok(&mut s, "INSERT INTO t VALUES (1, 'x'), (2, 'x')");
    assert_eq!(ok(&mut s, "CREATE INDEX ON t (a)"), "CREATE INDEX");
    assert!(db.session().execute("DROP INDEX t_a_idx").is_ok());
    assert_eq!(
        fails(&mut s, "CREATE UNIQUE INDEX t_b ON t (b)").code,
        code::UNIQUE_VIOLATION
    );
    ok(&mut s, "CREATE UNIQUE INDEX t_a ON t (a)");
    let e = fails(&mut s, "INSERT INTO t VALUES (1, 'y')");
    assert_eq!(e.code, code::UNIQUE_VIOLATION);
    assert_eq!(
        e.message,
        "duplicate key value violates unique constraint \"t_a\""
    );
    assert_eq!(
        fails(&mut s, "DROP INDEX nope").code,
        code::UNDEFINED_OBJECT
    );
    assert_eq!(
        fails(&mut s, "DROP TABLE t_a").code,
        code::WRONG_OBJECT_TYPE
    );
    assert_eq!(fails(&mut s, "DROP TABLE sys_class").code, "42501");
    assert_eq!(
        fails(&mut s, "INSERT INTO sys_class VALUES (1)").code,
        "42501"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT relname FROM sys_class WHERE relname LIKE 't%' ORDER BY 1"
        ),
        rows(&[&["t"], &["t_a"]])
    );
    ok(&mut s, "DROP TABLE t");
    assert_eq!(fails(&mut s, "DROP TABLE t").code, code::UNDEFINED_TABLE);
    ok(&mut s, "DROP TABLE IF EXISTS t, t");
}

#[test]
fn update_and_delete() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (id INT, n INT, s TEXT)");
    ok(&mut s, "CREATE UNIQUE INDEX t_id ON t (id)");
    ok(
        &mut s,
        "INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
    );
    assert_eq!(
        ok(&mut s, "UPDATE t SET n = n + 1 WHERE id >= 2"),
        "UPDATE 2"
    );
    assert_eq!(ok(&mut s, "UPDATE t SET n = n * 2"), "UPDATE 3");
    assert_eq!(
        q(&mut s, "SELECT id, n FROM t ORDER BY id"),
        rows(&[&["1", "20"], &["2", "42"], &["3", "62"]])
    );
    // Assignments see the old row; the unique index sees the new keys.
    assert_eq!(
        ok(&mut s, "UPDATE t AS x SET id = x.id + 10, s = upper(s)"),
        "UPDATE 3"
    );
    assert_eq!(
        q(&mut s, "SELECT id, s FROM t ORDER BY id"),
        rows(&[&["11", "A"], &["12", "B"], &["13", "C"]])
    );
    assert_eq!(
        fails(&mut s, "UPDATE t SET id = 11").code,
        code::UNIQUE_VIOLATION
    );
    assert_eq!(ok(&mut s, "DELETE FROM t WHERE n > 50"), "DELETE 1");
    assert_eq!(
        ok(&mut s, "INSERT INTO t VALUES (13, 0, 'again')"),
        "INSERT 0 1"
    );
    assert_eq!(ok(&mut s, "DELETE FROM t WHERE s IS NULL"), "DELETE 0");
    assert_eq!(
        fails(&mut s, "UPDATE t SET nope = 1").code,
        code::UNDEFINED_COLUMN
    );
    assert_eq!(
        fails(&mut s, "UPDATE t SET n = 'x'").code,
        code::INVALID_TEXT_REPRESENTATION
    );
    assert_eq!(
        fails(&mut s, "UPDATE t SET n = 1, n = 2").code,
        code::SYNTAX_ERROR
    );
    assert_eq!(ok(&mut s, "DELETE FROM t"), "DELETE 3");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["0"]]));

    // Changes inside a block are visible to later statements only.
    ok(&mut s, "INSERT INTO t VALUES (1, 1, 'x')");
    ok(&mut s, "BEGIN");
    ok(&mut s, "UPDATE t SET n = n + 1");
    ok(&mut s, "UPDATE t SET n = n + 1");
    assert_eq!(q(&mut s, "SELECT n FROM t"), rows(&[&["3"]]));
    ok(&mut s, "ROLLBACK");
    assert_eq!(q(&mut s, "SELECT n FROM t"), rows(&[&["1"]]));
}

/// Runs `sql` in `s` on another thread once `s` is blocked behind a lock
/// held by the caller, returning the outcome after `release` runs.
fn blocked<T: Send>(
    s: &mut Session,
    sql: &str,
    release: impl FnOnce() -> T,
) -> (T, Result<Vec<QueryResult>>) {
    std::thread::scope(|sc| {
        let h = sc.spawn(|| s.execute(sql));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!h.is_finished(), "{sql} should wait");
        let t = release();
        (t, h.join().unwrap())
    })
}

#[test]
fn read_committed_rechecks_concurrent_updates() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(&mut a, "CREATE TABLE acct (id INT, bal INT)");
    ok(&mut a, "INSERT INTO acct VALUES (1, 100), (2, 100)");

    // Both increment: the second applies to the first one's result.
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE acct SET bal = bal + 10 WHERE id = 1");
    let (_, r) = blocked(&mut b, "UPDATE acct SET bal = bal * 2 WHERE id = 1", || {
        ok(&mut a, "COMMIT")
    });
    assert_eq!(r.unwrap()[0].tag, "UPDATE 1");
    assert_eq!(
        q(&mut a, "SELECT bal FROM acct WHERE id = 1"),
        rows(&[&["220"]])
    );

    // The WHERE clause is re-evaluated on the new version.
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE acct SET bal = 0 WHERE id = 2");
    let (_, r) = blocked(
        &mut b,
        "UPDATE acct SET bal = bal + 1 WHERE bal = 100",
        || ok(&mut a, "COMMIT"),
    );
    assert_eq!(r.unwrap()[0].tag, "UPDATE 0");

    // A concurrent delete makes the row disappear.
    ok(&mut a, "BEGIN");
    ok(&mut a, "DELETE FROM acct WHERE id = 2");
    let (_, r) = blocked(&mut b, "DELETE FROM acct WHERE id = 2", || {
        ok(&mut a, "COMMIT")
    });
    assert_eq!(r.unwrap()[0].tag, "DELETE 0");

    // A rolled-back change lets the waiter proceed on the original row.
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE acct SET bal = -1 WHERE id = 1");
    let (_, r) = blocked(&mut b, "UPDATE acct SET bal = bal + 1 WHERE id = 1", || {
        ok(&mut a, "ROLLBACK")
    });
    assert_eq!(r.unwrap()[0].tag, "UPDATE 1");
    assert_eq!(
        q(&mut a, "SELECT id, bal FROM acct"),
        rows(&[&["1", "221"]])
    );
}

#[test]
fn snapshot_isolation_reports_serialization_failures() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(&mut a, "CREATE TABLE t (id INT, v INT)");
    ok(&mut a, "INSERT INTO t VALUES (1, 0)");

    ok(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(q(&mut b, "SELECT v FROM t"), rows(&[&["0"]]));
    ok(&mut a, "UPDATE t SET v = 1");
    let e = fails(&mut b, "UPDATE t SET v = 2");
    assert_eq!(e.code, code::SERIALIZATION_FAILURE);
    assert_eq!(b.status(), 'E');
    ok(&mut b, "ROLLBACK");

    // Waiting on a transaction that then commits also fails.
    ok(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    q(&mut b, "SELECT v FROM t");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE t SET v = 3");
    let (_, r) = blocked(&mut b, "DELETE FROM t", || ok(&mut a, "COMMIT"));
    assert_eq!(r.unwrap_err().code, code::SERIALIZATION_FAILURE);
    ok(&mut b, "ROLLBACK");
    assert_eq!(q(&mut b, "SELECT v FROM t"), rows(&[&["3"]]));
}

#[test]
fn deadlocks_are_detected() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(&mut a, "CREATE TABLE t (id INT)");
    ok(&mut a, "INSERT INTO t VALUES (1), (2)");
    ok(&mut a, "BEGIN");
    ok(&mut b, "BEGIN");
    ok(&mut a, "UPDATE t SET id = 10 WHERE id = 1");
    ok(&mut b, "UPDATE t SET id = 20 WHERE id = 2");
    let (ra, rb) = std::thread::scope(|sc| {
        let h = sc.spawn(|| b.execute("UPDATE t SET id = 21 WHERE id = 1"));
        std::thread::sleep(Duration::from_millis(50));
        let ra = a.execute("UPDATE t SET id = 11 WHERE id = 2");
        if ra.is_err() {
            ok(&mut a, "ROLLBACK");
        } else {
            ok(&mut a, "COMMIT");
        }
        (ra, h.join().unwrap())
    });
    let errs: Vec<_> = [&ra, &rb].iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!(errs.len(), 1, "{ra:?} {rb:?}");
    assert_eq!(errs[0].code, code::DEADLOCK_DETECTED);
}

/// Node names of a plan, depth first.
fn nodes(p: &plan::Plan) -> Vec<String> {
    use plan::Plan as P;
    let (name, kids): (String, Vec<&P>) = match p {
        P::Scan { table, .. } => (format!("Scan {}", table.name), vec![]),
        P::IndexScan { index, .. } => (format!("IndexScan {}", index.name), vec![]),
        P::Values { .. } => ("Values".into(), vec![]),
        P::Filter { input, .. } => ("Filter".into(), vec![input]),
        P::Project { input, .. } => ("Project".into(), vec![input]),
        P::NestedLoop { left, right, .. } => ("NestedLoop".into(), vec![left, right]),
        P::HashJoin { left, right, .. } => ("HashJoin".into(), vec![left, right]),
        P::Aggregate { input, .. } => ("Aggregate".into(), vec![input]),
        P::Sort { input, .. } => ("Sort".into(), vec![input]),
        P::Distinct { input } => ("Distinct".into(), vec![input]),
        P::Limit { input, .. } => ("Limit".into(), vec![input]),
    };
    let mut out = vec![name];
    for k in kids {
        out.extend(nodes(k));
    }
    out
}

fn plan_nodes(s: &mut Session, sql: &str) -> Vec<String> {
    nodes(&s.plan(sql).unwrap_or_else(|e| panic!("{sql}: {e}")))
}

#[test]
fn index_scans_are_chosen_and_agree_with_seq_scans() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a INT, b VARCHAR(4), c FLOAT8)");
    for i in 0..300 {
        let a = if i % 50 == 7 {
            "NULL".to_owned()
        } else {
            (i % 100).to_string()
        };
        ok(
            &mut s,
            &format!(
                "INSERT INTO t VALUES ({a}, '{}', {})",
                ["x", "y", "zz"][i % 3],
                i % 7
            ),
        );
    }
    ok(&mut s, "CREATE INDEX t_a ON t (a)");
    ok(&mut s, "CREATE INDEX t_ba ON t (b, a)");
    ok(&mut s, "CREATE INDEX t_c ON t (c)");

    let cases = [
        ("a = 5", "t_a"),
        ("5 = a", "t_a"),
        ("a < 3", "t_a"),
        ("a >= 97", "t_a"),
        ("a > 10 AND a <= 12", "t_a"),
        ("b = 'y'", "t_ba"),
        ("b = 'y' AND a = 4", "t_ba"),
        ("b = 'zz' AND a > 95", "t_ba"),
        ("b = 'zz' AND a < 2 AND c > 1", "t_ba"),
        ("b = 'toolong'", "t_ba"),
        ("c = 3", "t_c"),
        ("c > 5.5", "t_c"),
    ];
    for (cond, index) in cases {
        let sql = format!("SELECT a, b, c FROM t WHERE {cond} ORDER BY a, b, c");
        let n = plan_nodes(&mut s, &sql);
        assert!(n.contains(&format!("IndexScan {index}")), "{cond}: {n:?}");
        // The same condition through expressions no index can use.
        let seq = cond
            .replace("a ", "(a + 0) ")
            .replace("= a", "= (a + 0)")
            .replace("b ", "(b || '') ")
            .replace("c ", "(c + 0) ");
        let seq_sql = format!("SELECT a, b, c FROM t WHERE {seq} ORDER BY a, b, c");
        assert!(
            plan_nodes(&mut s, &seq_sql).contains(&"Scan t".to_owned()),
            "{seq}"
        );
        let got = q(&mut s, &sql);
        assert!(!got.is_empty() || cond.contains("toolong"), "{cond}");
        assert_eq!(got, q(&mut s, &seq_sql), "{cond}");
    }
    for cond in ["a + 1 = 5", "a IS NULL", "a <> 5", "c = a"] {
        let n = plan_nodes(&mut s, &format!("SELECT * FROM t WHERE {cond}"));
        assert!(n.contains(&"Scan t".to_owned()), "{cond}: {n:?}");
    }
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a > 90"),
        q(&mut s, "SELECT count(*) FROM t WHERE a + 0 > 90")
    );

    // DML through an index.
    let n = plan_nodes(&mut s, "UPDATE t SET a = a + 1000 WHERE a = 5");
    assert_eq!(n, ["IndexScan t_a"]);
    assert_eq!(
        ok(&mut s, "UPDATE t SET a = a + 1000 WHERE a = 5"),
        "UPDATE 3"
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a = 5"),
        rows(&[&["0"]])
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a = 1005"),
        rows(&[&["3"]])
    );
    assert_eq!(ok(&mut s, "DELETE FROM t WHERE a = 1005"), "DELETE 3");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a = 1005"),
        rows(&[&["0"]])
    );
}

#[test]
fn joins_use_hash_joins_and_pushed_down_filters() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE a (id INT, x TEXT)");
    ok(&mut s, "CREATE TABLE b (aid INT, y TEXT)");
    ok(
        &mut s,
        "INSERT INTO a VALUES (1, 'one'), (2, 'two'), (3, 'three'), (NULL, 'none')",
    );
    ok(
        &mut s,
        "INSERT INTO b VALUES (1, 'p'), (1, 'q'), (3, 'r'), (9, 's'), (NULL, 't')",
    );

    let sql = "SELECT x, y FROM a JOIN b ON a.id = b.aid WHERE a.x <> 'one' AND b.y > 'a'";
    assert_eq!(
        plan_nodes(&mut s, sql),
        ["Project", "HashJoin", "Scan a", "Scan b"],
        "filters pushed into the scans"
    );
    assert_eq!(q(&mut s, sql), rows(&[&["three", "r"]]));
    let sql = "SELECT x, y FROM a, b WHERE a.id = b.aid ORDER BY 1, 2";
    assert!(plan_nodes(&mut s, sql).contains(&"HashJoin".to_owned()));
    assert_eq!(
        q(&mut s, sql),
        rows(&[&["one", "p"], &["one", "q"], &["three", "r"]])
    );

    // Left join: unmatched rows (NULL keys included) are kept; a WHERE on
    // the nullable side stays above the join.
    let sql = "SELECT x FROM a LEFT JOIN b ON a.id = b.aid WHERE b.aid IS NULL ORDER BY x";
    let n = plan_nodes(&mut s, sql);
    assert_eq!(
        n[..3],
        ["Sort".to_owned(), "Project".to_owned(), "Filter".to_owned()],
        "{n:?}"
    );
    assert!(n.contains(&"HashJoin".to_owned()));
    assert_eq!(q(&mut s, sql), rows(&[&["none"], &["two"]]));
    let sql = "SELECT x, y FROM a LEFT JOIN b ON a.id = b.aid AND b.y <> 'p' ORDER BY x, y";
    assert_eq!(
        q(&mut s, sql),
        rows(&[
            &["none", "NULL"],
            &["one", "q"],
            &["three", "r"],
            &["two", "NULL"]
        ])
    );
    // Non-equi joins stay nested loops; residual conditions are kept.
    let sql = "SELECT count(*) FROM a JOIN b ON a.id < b.aid";
    assert!(plan_nodes(&mut s, sql).contains(&"NestedLoop".to_owned()));
    assert_eq!(q(&mut s, sql), rows(&[&["5"]]));
    let sql = "SELECT count(*) FROM a JOIN b ON a.id = b.aid AND a.x < b.y";
    assert_eq!(q(&mut s, sql), rows(&[&["2"]]));
    // Three tables.
    let sql = "SELECT p.x, q.x FROM a p JOIN b ON p.id = b.aid JOIN a q ON q.id = b.aid + 1 ORDER BY 1, 2";
    assert_eq!(q(&mut s, sql), rows(&[&["one", "two"], &["one", "two"]]));
}

#[test]
fn constraints_apply_to_rows_recomputed_after_concurrent_updates() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(
        &mut a,
        "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL CHECK (bal >= 0))",
    );
    ok(&mut a, "INSERT INTO acct VALUES (1, 100)");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE acct SET bal = bal - 60 WHERE id = 1");
    // b computes 100 - 50 first, then 40 - 50 on the new version: fails.
    let (_, r) = blocked(
        &mut b,
        "UPDATE acct SET bal = bal - 50 WHERE id = 1",
        || ok(&mut a, "COMMIT"),
    );
    let e = r.unwrap_err();
    assert_eq!(e.code, code::CHECK_VIOLATION);
    assert_eq!(
        e.message,
        "new row for relation \"acct\" violates check constraint \"acct_bal_check\""
    );
    assert_eq!(q(&mut a, "SELECT bal FROM acct"), rows(&[&["40"]]));
    // The primary key's index is used and enforced.
    assert_eq!(
        plan_nodes(&mut a, "SELECT * FROM acct WHERE id = 1"),
        ["Project", "IndexScan acct_pkey"]
    );
    assert_eq!(
        fails(&mut a, "INSERT INTO acct VALUES (1, 0)").code,
        code::UNIQUE_VIOLATION
    );
    assert_eq!(
        fails(&mut a, "INSERT INTO acct VALUES (NULL, 0)").code,
        code::NOT_NULL_VIOLATION
    );
}

fn fk_db() -> (Arc<Database>, Session, Session) {
    let db = db();
    let mut a = db.session();
    let b = db.session();
    ok(&mut a, "CREATE TABLE p (id INT PRIMARY KEY, name TEXT)");
    ok(&mut a, "CREATE TABLE c (id INT, pid INT REFERENCES p)");
    ok(&mut a, "INSERT INTO p VALUES (1, 'one'), (2, 'two')");
    (db, a, b)
}

#[test]
fn foreign_keys_wait_on_key_locks() {
    let (_db, mut a, mut b) = fk_db();
    // A child insert waits for a parent delete; it fails if that commits.
    ok(&mut a, "BEGIN");
    ok(&mut a, "DELETE FROM p WHERE id = 1");
    let (_, r) = blocked(&mut b, "INSERT INTO c VALUES (1, 1)", || {
        ok(&mut a, "COMMIT")
    });
    assert_eq!(r.unwrap_err().code, code::FOREIGN_KEY_VIOLATION);
    // ... and succeeds if it rolls back.
    ok(&mut a, "BEGIN");
    ok(&mut a, "DELETE FROM p WHERE id = 2");
    let (_, r) = blocked(&mut b, "INSERT INTO c VALUES (2, 2)", || {
        ok(&mut a, "ROLLBACK")
    });
    assert_eq!(r.unwrap()[0].tag, "INSERT 0 1");

    // A parent delete waits for a child that share-locked the key.
    ok(&mut a, "INSERT INTO p VALUES (3, 'three'), (4, 'four')");
    ok(&mut b, "BEGIN");
    ok(&mut b, "INSERT INTO c VALUES (3, 3)");
    let (_, r) = blocked(&mut a, "DELETE FROM p WHERE id = 3", || {
        ok(&mut b, "COMMIT")
    });
    assert_eq!(r.unwrap_err().code, code::FOREIGN_KEY_VIOLATION);
    ok(&mut b, "BEGIN");
    ok(&mut b, "INSERT INTO c VALUES (4, 4)");
    let (_, r) = blocked(&mut a, "DELETE FROM p WHERE id = 4", || {
        ok(&mut b, "ROLLBACK")
    });
    assert_eq!(r.unwrap()[0].tag, "DELETE 1");

    // Updating other columns of the parent does not block children.
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE p SET name = 'TWO' WHERE id = 2");
    ok(&mut b, "INSERT INTO c VALUES (5, 2)");
    ok(&mut a, "COMMIT");
    assert_eq!(
        q(&mut a, "SELECT count(*) FROM c WHERE pid = 2"),
        rows(&[&["2"]])
    );
}

#[test]
fn foreign_keys_under_snapshot_isolation() {
    let (_db, mut a, mut b) = fk_db();
    // The parent the snapshot saw was deleted since: serialization failure.
    ok(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    q(&mut b, "SELECT count(*) FROM p");
    ok(&mut a, "DELETE FROM p WHERE id = 1");
    assert_eq!(
        fails(&mut b, "INSERT INTO c VALUES (1, 1)").code,
        code::SERIALIZATION_FAILURE
    );
    ok(&mut b, "ROLLBACK");
    // A parent inserted after the snapshot does not count.
    ok(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    q(&mut b, "SELECT count(*) FROM p");
    ok(&mut a, "INSERT INTO p VALUES (7, 'seven')");
    assert_eq!(
        fails(&mut b, "INSERT INTO c VALUES (7, 7)").code,
        code::FOREIGN_KEY_VIOLATION
    );
    ok(&mut b, "ROLLBACK");
    // A child committed after the snapshot blocks deleting its parent.
    ok(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    q(&mut b, "SELECT count(*) FROM p");
    ok(&mut a, "INSERT INTO c VALUES (1, 2)");
    assert_eq!(
        fails(&mut b, "DELETE FROM p WHERE id = 2").code,
        code::SERIALIZATION_FAILURE
    );
    ok(&mut b, "ROLLBACK");
}

#[test]
fn cascades_wait_for_and_follow_concurrent_child_updates() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(&mut a, "CREATE TABLE p (id INT PRIMARY KEY)");
    ok(
        &mut a,
        "CREATE TABLE c (id INT, pid INT REFERENCES p ON DELETE CASCADE, v TEXT)",
    );
    ok(&mut a, "INSERT INTO p VALUES (1), (2)");
    ok(
        &mut a,
        "INSERT INTO c VALUES (10, 1, 'x'), (11, 1, 'y'), (20, 2, 'z')",
    );
    // A child is being updated (not its key): the cascade waits, then
    // deletes the new version.
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE c SET v = 'changed' WHERE id = 10");
    let (_, r) = blocked(&mut b, "DELETE FROM p WHERE id = 1", || {
        ok(&mut a, "COMMIT")
    });
    assert_eq!(r.unwrap()[0].tag, "DELETE 1");
    assert_eq!(q(&mut a, "SELECT id FROM c ORDER BY id"), rows(&[&["20"]]));
    // A child moved to another parent meanwhile is left alone.
    ok(&mut a, "INSERT INTO p VALUES (3)");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE c SET pid = 3 WHERE id = 20");
    let (_, r) = blocked(&mut b, "DELETE FROM p WHERE id = 2", || {
        ok(&mut a, "COMMIT")
    });
    assert_eq!(r.unwrap()[0].tag, "DELETE 1");
    assert_eq!(q(&mut a, "SELECT id, pid FROM c"), rows(&[&["20", "3"]]));
}

/// The oid of table `name`.
pub(super) fn table_oid(db: &Database, name: &str) -> u32 {
    let tm = db.catalog().txn_manager().clone();
    let mut t = crate::txn::Transaction::begin(
        tm,
        Arc::new(crate::lock::LockManager::new()),
        crate::txn::Isolation::ReadCommitted,
        WaitPolicy::default(),
    );
    let oid = db
        .catalog()
        .lookup_relation(&mut t, name)
        .unwrap()
        .unwrap()
        .oid;
    t.abort().unwrap();
    oid
}

#[test]
fn transactions_report_table_counts() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a int PRIMARY KEY, b int)");
    ok(&mut s, "INSERT INTO t VALUES (1, 0), (2, 0)");
    ok(&mut s, "INSERT INTO t VALUES (3, 0), (4, 0), (5, 0)");
    ok(&mut s, "UPDATE t SET b = 1 WHERE a <= 2");
    ok(&mut s, "DELETE FROM t WHERE a = 5");
    ok(&mut s, "BEGIN");
    ok(&mut s, "INSERT INTO t VALUES (6, 0), (7, 0)");
    ok(&mut s, "UPDATE t SET b = 2 WHERE a = 1");
    ok(&mut s, "ROLLBACK");
    // A failed statement's insert is counted as dead too.
    fails(&mut s, "INSERT INTO t VALUES (8, 0), (1, 0)");
    let st = db.stats().get(table_oid(&db, "t"));
    assert_eq!((st.n_tup_ins, st.n_tup_upd, st.n_tup_del), (9, 3, 1));
    assert_eq!(st.n_live_tup, 4);
    // 2 old versions + 1 deleted; 2 + 1 rolled back; 2 from the failure.
    assert_eq!(st.n_dead_tup, 8);
}

#[test]
fn vacuum_command_resets_dead_tuple_counts() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a int PRIMARY KEY, b int)");
    ok(&mut s, "CREATE INDEX t_b ON t (b)");
    ok(
        &mut s,
        "INSERT INTO t VALUES (1, 0), (2, 0), (3, 0), (4, 0)",
    );
    ok(&mut s, "UPDATE t SET b = 1 WHERE a <= 2");
    ok(&mut s, "DELETE FROM t WHERE a = 4");
    let oid = table_oid(&db, "t");
    assert_eq!(db.stats().get(oid).n_dead_tup, 3);
    assert_eq!(ok(&mut s, "VACUUM t"), "VACUUM");
    let st = db.stats().get(oid);
    assert_eq!((st.n_live_tup, st.n_dead_tup, st.vacuum_count), (3, 0, 1));
    assert!(st.last_vacuum.is_some());
    assert_eq!(
        q(&mut s, "SELECT a, b FROM t WHERE b = 1 ORDER BY a"),
        rows(&[&["1", "1"], &["2", "1"]])
    );

    // A snapshot that can still see deleted rows keeps them (recently dead).
    let mut old = db.session();
    ok(&mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    q(&mut old, "SELECT * FROM t");
    ok(&mut s, "DELETE FROM t WHERE a = 3");
    ok(&mut s, "VACUUM");
    let st = db.stats().get(oid);
    assert_eq!((st.n_live_tup, st.n_dead_tup, st.vacuum_count), (2, 1, 2));
    assert_eq!(q(&mut old, "SELECT count(*) FROM t"), rows(&[&["3"]]));
    ok(&mut old, "COMMIT");
    // VACUUM without a table name covers the system tables as well.
    assert_eq!(db.stats().get(1259).vacuum_count, 1);
}

#[test]
fn vacuum_errors() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a int PRIMARY KEY)");
    assert_eq!(fails(&mut s, "VACUUM nope").code, code::UNDEFINED_TABLE);
    assert_eq!(
        fails(&mut s, "VACUUM FULL t").code,
        code::FEATURE_NOT_SUPPORTED
    );
    let r = s.execute("VACUUM t_pkey").unwrap();
    assert!(r[0].notices[0].contains("cannot vacuum non-tables"));
    ok(&mut s, "BEGIN");
    assert_eq!(fails(&mut s, "VACUUM t").code, code::ACTIVE_SQL_TRANSACTION);
    assert_eq!(s.status(), 'E');
    ok(&mut s, "ROLLBACK");
}

fn fast_autovacuum() -> AutovacuumConfig {
    AutovacuumConfig {
        naptime: Duration::from_millis(20),
        ..AutovacuumConfig::default()
    }
}

#[test]
fn autovacuum_threshold() {
    let cfg = AutovacuumConfig::default();
    let st = |live, dead| crate::stats::TableStats {
        n_live_tup: live,
        n_dead_tup: dead,
        ..Default::default()
    };
    assert!(!cfg.needs_vacuum(&st(0, 50)));
    assert!(cfg.needs_vacuum(&st(0, 51)));
    assert!(!cfg.needs_vacuum(&st(1000, 250)));
    assert!(cfg.needs_vacuum(&st(1000, 251)));
}

#[test]
fn autovacuum_round_vacuums_due_tables_and_skips_locked_ones() {
    let db = db();
    let mut s = db.session();
    let cfg = AutovacuumConfig::default();
    ok(&mut s, "CREATE TABLE t (a int PRIMARY KEY, b int)");
    ok(&mut s, "CREATE TABLE small (a int)");
    let vals: Vec<String> = (0..100).map(|i| format!("({i}, 0)")).collect();
    ok(&mut s, &format!("INSERT INTO t VALUES {}", vals.join(", ")));
    ok(&mut s, "INSERT INTO small VALUES (1), (2)");
    ok(&mut s, "DELETE FROM small");
    // 60 dead of 100 live: 60 > 50 + 20 is false.
    ok(&mut s, "UPDATE t SET b = 1 WHERE a < 60");
    let (t, small) = (table_oid(&db, "t"), table_oid(&db, "small"));
    assert!(!db.autovacuum_round(&cfg).vacuumed.contains(&t));
    ok(&mut s, "UPDATE t SET b = 2 WHERE a < 20");
    // 80 > 70; a concurrent CREATE INDEX holds a conflicting lock.
    let mut ddl = db.session();
    ok(&mut ddl, "BEGIN");
    ok(&mut ddl, "CREATE INDEX t_b ON t (b)");
    let r = db.autovacuum_round(&cfg);
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!((r.vacuumed.contains(&t), r.skipped), (false, vec![t]));
    ok(&mut ddl, "COMMIT");
    let r = db.autovacuum_round(&cfg);
    assert!(r.vacuumed.contains(&t) && !r.vacuumed.contains(&small));
    let st = db.stats().get(t);
    assert_eq!(
        (st.n_live_tup, st.n_dead_tup, st.autovacuum_count),
        (100, 0, 1)
    );
    assert!(st.last_autovacuum.is_some() && st.last_vacuum.is_none());
    // Dropped tables lose their statistics.
    ok(&mut s, "DROP TABLE t");
    let vals: Vec<String> = (0..60).map(|i| format!("({i})")).collect();
    ok(
        &mut s,
        &format!("INSERT INTO small VALUES {}", vals.join(", ")),
    );
    ok(&mut s, "DELETE FROM small");
    db.stats().apply(
        &crate::stats::XactCounts::from([(
            t,
            crate::stats::RelCounts {
                inserted: 0,
                updated: 0,
                deleted: 99,
            },
        )]),
        true,
    );
    let r = db.autovacuum_round(&cfg);
    assert_eq!(r.vacuumed, vec![small]);
    assert_eq!(db.stats().get(t), crate::stats::TableStats::default());
}

#[test]
fn autovacuum_thread_cleans_up_in_the_background() {
    let db = db();
    let av = Autovacuum::start(&db, fast_autovacuum()).unwrap();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a int PRIMARY KEY)");
    let vals: Vec<String> = (0..100).map(|i| format!("({i})")).collect();
    ok(&mut s, &format!("INSERT INTO t VALUES {}", vals.join(", ")));
    ok(&mut s, "DELETE FROM t WHERE a >= 10");
    let oid = table_oid(&db, "t");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while db.stats().get(oid).autovacuum_count == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "autovacuum did not run"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(av);
    let st = db.stats().get(oid);
    assert_eq!((st.n_live_tup, st.n_dead_tup), (10, 0));
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["10"]]));
    // The thread does not keep the database alive.
    let weak = Arc::downgrade(&db);
    let av = Autovacuum::start(&db, fast_autovacuum()).unwrap();
    drop(s);
    drop(db);
    std::thread::sleep(Duration::from_millis(50));
    assert!(weak.upgrade().is_none());
    drop(av);
}

#[test]
fn pg_stat_user_tables_view() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE a (x int)");
    ok(&mut s, "CREATE TABLE b (x int)");
    ok(&mut s, "INSERT INTO a VALUES (1), (2), (3)");
    ok(&mut s, "UPDATE a SET x = 0 WHERE x = 1");
    ok(&mut s, "DELETE FROM a WHERE x = 2");
    let sql = "SELECT relname, n_tup_ins, n_tup_upd, n_tup_del, n_live_tup, n_dead_tup, \
               vacuum_count, last_vacuum IS NULL FROM pg_stat_user_tables ORDER BY relname";
    assert_eq!(
        q(&mut s, sql),
        rows(&[
            &["a", "3", "1", "1", "2", "2", "0", "t"],
            &["b", "0", "0", "0", "0", "0", "0", "t"],
        ])
    );
    ok(&mut s, "VACUUM a");
    assert_eq!(
        q(
            &mut s,
            "SELECT s.relname, s.n_dead_tup, s.vacuum_count, s.last_vacuum IS NOT NULL \
             FROM pg_stat_user_tables s JOIN a ON s.n_live_tup = a.x + 2 WHERE a.x = 0"
        ),
        rows(&[&["a", "0", "1", "t"]])
    );
    // Not a table: cannot be written.
    assert_eq!(
        fails(&mut s, "DELETE FROM pg_stat_user_tables").code,
        code::UNDEFINED_TABLE
    );
}

#[test]
fn catalog_views() {
    let db = db();
    let mut s = db.session();
    ok(
        &mut s,
        "CREATE TABLE p (id int PRIMARY KEY, code varchar(8) UNIQUE); \
         CREATE TABLE c (id int8 NOT NULL DEFAULT 7, pid int REFERENCES p ON DELETE CASCADE, \
                         amount numeric(10,2) CHECK (amount > 0), note text); \
         CREATE INDEX c_pid_id ON c (pid, id); \
         CREATE USER alice PASSWORD 'pw'",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT table_name, system, column_count, size_bytes % 8192 FROM tm_tables \
             WHERE NOT system OR table_name = 'sys_class' ORDER BY table_name"
        ),
        rows(&[
            &["c", "f", "4", "0"],
            &["p", "f", "2", "0"],
            &["sys_class", "t", "5", "0"],
        ])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT position, column_name, data_type, not_null, default_value FROM tm_columns \
             WHERE table_name = 'c' ORDER BY position"
        ),
        rows(&[
            &["1", "id", "bigint", "t", "7"],
            &["2", "pid", "integer", "f", "NULL"],
            &["3", "amount", "numeric(10,2)", "f", "NULL"],
            &["4", "note", "text", "f", "NULL"],
        ])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT index_name, table_name, columns, is_unique, is_primary, size_bytes > 0 \
             FROM tm_indexes WHERE table_name IN ('p', 'c') ORDER BY index_name"
        ),
        rows(&[
            &["c_pid_id", "c", "pid, id", "f", "f", "t"],
            &["p_code_key", "p", "code", "t", "f", "t"],
            &["p_pkey", "p", "id", "t", "t", "t"],
        ])
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT constraint_name, table_name, constraint_type, columns, definition \
             FROM tm_constraints ORDER BY table_name, constraint_name"
        ),
        rows(&[
            &["c_amount_check", "c", "CHECK", "NULL", "CHECK (amount > 0)"],
            &[
                "c_pid_fkey",
                "c",
                "FOREIGN KEY",
                "pid",
                "FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE"
            ],
            &["p_code_key", "p", "UNIQUE", "code", "UNIQUE (code)"],
            &["p_pkey", "p", "PRIMARY KEY", "id", "PRIMARY KEY (id)"],
        ])
    );
    // Uncommitted DDL of the session's own transaction is visible.
    ok(&mut s, "BEGIN; CREATE TABLE t (x int)");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM tm_tables WHERE table_name = 't'"
        ),
        rows(&[&["1"]])
    );
    ok(&mut s, "ROLLBACK");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM tm_columns WHERE table_name = 't'"
        ),
        rows(&[&["0"]])
    );
    // tm_users hides the verifiers and anyone may read it.
    let mut alice = db.session();
    alice.set_identity("alice", "tidemark");
    assert_eq!(
        q(
            &mut alice,
            "SELECT user_name, superuser, can_login, has_password FROM tm_users ORDER BY user_oid"
        ),
        rows(&[&["tidemark", "t", "t", "f"], &["alice", "f", "t", "t"]])
    );
    // View names are taken.
    for sql in [
        "CREATE TABLE tm_tables (x int)",
        "CREATE TABLE pg_locks (x int)",
        "CREATE INDEX tm_users ON p (code)",
    ] {
        assert_eq!(fails(&mut s, sql).code, code::DUPLICATE_TABLE, "{sql}");
    }
    assert_eq!(
        ok(&mut s, "CREATE TABLE IF NOT EXISTS tm_columns (x int)"),
        "CREATE TABLE"
    );
    assert_eq!(
        fails(&mut s, "DELETE FROM tm_tables").code,
        code::UNDEFINED_TABLE
    );
}

#[test]
fn show_tables_and_describe() {
    let db = db();
    let mut s = db.session();
    assert_eq!(q(&mut s, "SHOW TABLES"), Vec::<Vec<String>>::new());
    ok(
        &mut s,
        "CREATE TABLE zeta (x int); \
         CREATE TABLE alpha (id int8 PRIMARY KEY, name varchar(20) NOT NULL DEFAULT 'n', \
                             price numeric(8,2), at timestamp)",
    );
    let r = s.execute("SHOW TABLES").unwrap();
    let r = r.last().unwrap();
    assert_eq!(r.columns[0].name, "table_name");
    assert_eq!(r.tag, "SELECT 2");
    assert_eq!(q(&mut s, "SHOW TABLES"), rows(&[&["alpha"], &["zeta"]]));
    let alpha = rows(&[
        &["id", "bigint", "t", "NULL"],
        &["name", "character varying(20)", "t", "'n'"],
        &["price", "numeric(8,2)", "f", "NULL"],
        &["at", "timestamp without time zone", "f", "NULL"],
    ]);
    for sql in [
        "DESCRIBE alpha",
        "DESC alpha",
        "describe public.alpha",
        "SHOW COLUMNS FROM alpha",
        "SHOW COLUMNS IN alpha",
    ] {
        assert_eq!(q(&mut s, sql), alpha, "{sql}");
    }
    // System tables and views can be described too.
    assert_eq!(q(&mut s, "DESCRIBE sys_user").len(), 5);
    assert_eq!(
        q(&mut s, "DESCRIBE pg_locks")[0],
        vec!["locktype", "text", "f", "NULL"]
    );
    // Extended protocol Describe.
    let stmt = &super::session::parse("DESCRIBE alpha").unwrap()[0];
    let cols: Vec<String> = s
        .describe(stmt)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(
        cols,
        ["column_name", "data_type", "not_null", "default_value"]
    );
    // Errors.
    assert_eq!(fails(&mut s, "DESCRIBE nope").code, code::UNDEFINED_TABLE);
    assert_eq!(
        fails(&mut s, "DESCRIBE alpha_pkey").code,
        code::WRONG_OBJECT_TYPE
    );
    for sql in [
        "SHOW TABLES LIKE 'a%'",
        "SHOW TABLES FROM public",
        "SHOW FULL TABLES",
        "SHOW COLUMNS FROM alpha LIKE 'i%'",
        "EXPLAIN alpha",
    ] {
        assert_eq!(
            fails(&mut s, sql).code,
            code::FEATURE_NOT_SUPPORTED,
            "{sql}"
        );
    }
    // Inside a block, the block's own DDL shows; a failed block refuses.
    ok(&mut s, "BEGIN; CREATE TABLE beta (b bool)");
    assert_eq!(
        q(&mut s, "SHOW TABLES"),
        rows(&[&["alpha"], &["beta"], &["zeta"]])
    );
    assert_eq!(fails(&mut s, "DESCRIBE nope").code, code::UNDEFINED_TABLE);
    assert_eq!(
        fails(&mut s, "SHOW TABLES").code,
        code::IN_FAILED_SQL_TRANSACTION
    );
    ok(&mut s, "ROLLBACK");
    assert_eq!(q(&mut s, "SHOW TABLES"), rows(&[&["alpha"], &["zeta"]]));
}

#[test]
fn set_show_reset() {
    let db = db();
    let mut s = db.session();
    assert_eq!(q(&mut s, "SHOW lock_timeout"), rows(&[&["10s"]]));
    let r = s.execute("SET application_name = 'psql'").unwrap();
    assert_eq!(r[0].tag, "SET");
    assert_eq!(
        r[0].reports,
        vec![("application_name".to_owned(), "psql".to_owned())]
    );
    assert_eq!(q(&mut s, "SHOW application_name"), rows(&[&["psql"]]));
    let r = s.execute("SHOW DateStyle").unwrap();
    assert_eq!(r[0].columns[0].name, "datestyle");
    assert_eq!(format_value(&r[0].rows[0][0]).unwrap(), "ISO, MDY");
    ok(&mut s, "SET extra_float_digits = 3");
    ok(&mut s, "SET client_encoding TO 'UTF8'");
    ok(&mut s, "SET TIME ZONE 'UTC'");
    ok(&mut s, "SET search_path = public, \"$user\"");
    assert_eq!(q(&mut s, "SHOW search_path"), rows(&[&["public, $user"]]));
    ok(
        &mut s,
        "SET default_transaction_isolation = 'repeatable read'",
    );
    assert_eq!(
        q(&mut s, "SHOW TRANSACTION ISOLATION LEVEL"),
        rows(&[&["repeatable read"]])
    );
    ok(&mut s, "BEGIN ISOLATION LEVEL READ COMMITTED");
    assert_eq!(
        q(&mut s, "SHOW transaction_isolation"),
        rows(&[&["read committed"]])
    );
    ok(&mut s, "COMMIT");
    ok(&mut s, "RESET default_transaction_isolation");
    assert_eq!(
        q(&mut s, "SHOW transaction_isolation"),
        rows(&[&["read committed"]])
    );
    ok(&mut s, "SET lock_timeout = 0");
    assert_eq!(q(&mut s, "SHOW lock_timeout"), rows(&[&["0"]]));
    assert_eq!(ok(&mut s, "RESET ALL"), "RESET");
    assert_eq!(q(&mut s, "SHOW lock_timeout"), rows(&[&["10s"]]));
    assert_eq!(q(&mut s, "SHOW application_name"), rows(&[&[""]]));
    assert_eq!(q(&mut s, "SHOW max_connections"), rows(&[&["100"]]));

    assert_eq!(fails(&mut s, "SET nope = 1").code, code::UNDEFINED_OBJECT);
    assert_eq!(fails(&mut s, "SHOW nope").code, code::UNDEFINED_OBJECT);
    assert_eq!(
        fails(&mut s, "SET LOCAL lock_timeout = 1").code,
        code::FEATURE_NOT_SUPPORTED
    );
    assert_eq!(
        fails(&mut s, "SET client_encoding = 'LATIN1'").code,
        code::INVALID_PARAMETER_VALUE
    );
    // Errors in a block fail it; SET is not undone by ROLLBACK.
    ok(&mut s, "BEGIN");
    ok(&mut s, "SET application_name = 'x'");
    assert_eq!(fails(&mut s, "SET nope = 1").code, code::UNDEFINED_OBJECT);
    assert_eq!(s.status(), 'E');
    assert_eq!(
        fails(&mut s, "SHOW lock_timeout").code,
        code::IN_FAILED_SQL_TRANSACTION
    );
    ok(&mut s, "ROLLBACK");
    assert_eq!(q(&mut s, "SHOW application_name"), rows(&[&["x"]]));
}

#[test]
fn lock_timeout_setting_applies_to_lock_waits() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(&mut a, "CREATE TABLE t (id int PRIMARY KEY, v int)");
    ok(&mut a, "INSERT INTO t VALUES (1, 0)");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE t SET v = 1 WHERE id = 1");
    ok(&mut b, "BEGIN");
    // Set inside the block: applies to this transaction's next wait.
    ok(&mut b, "SET lock_timeout = '50ms'");
    let start = std::time::Instant::now();
    assert_eq!(
        fails(&mut b, "UPDATE t SET v = 2 WHERE id = 1").code,
        code::LOCK_NOT_AVAILABLE
    );
    assert!(start.elapsed() < Duration::from_secs(5));
    ok(&mut b, "ROLLBACK");
    ok(&mut a, "COMMIT");
}

#[test]
fn statement_timeout_and_pg_sleep() {
    let db = db();
    let mut s = db.session();
    assert_eq!(q(&mut s, "SELECT pg_sleep(0.01)"), rows(&[&[""]]));
    assert_eq!(q(&mut s, "SELECT pg_sleep(-1) AS z"), rows(&[&[""]]));
    assert_eq!(q(&mut s, "SHOW statement_timeout"), rows(&[&["0"]]));
    ok(&mut s, "SET statement_timeout = '100ms'");
    assert_eq!(q(&mut s, "SHOW statement_timeout"), rows(&[&["100ms"]]));
    let start = std::time::Instant::now();
    let e = fails(&mut s, "SELECT pg_sleep(30)");
    assert_eq!(e.code, code::QUERY_CANCELED);
    assert_eq!(e.message, "canceling statement due to statement timeout");
    assert!(start.elapsed() < Duration::from_secs(10));
    // Per statement: two statements of one message each get 100ms.
    ok(&mut s, "SELECT pg_sleep(0.06); SELECT pg_sleep(0.06)");

    // A long scan stops between rows.
    ok(&mut s, "CREATE TABLE t (a int)");
    let values: Vec<String> = (0..300).map(|i| format!("({i})")).collect();
    ok(
        &mut s,
        &format!("INSERT INTO t VALUES {}", values.join(",")),
    );
    let start = std::time::Instant::now();
    assert_eq!(
        fails(
            &mut s,
            "SELECT count(*) FROM t x, t y, t z WHERE x.a + y.a = z.a - 1000"
        )
        .code,
        code::QUERY_CANCELED
    );
    assert!(start.elapsed() < Duration::from_secs(10));

    // In a block the timeout fails the block like any error.
    ok(&mut s, "BEGIN");
    assert_eq!(
        fails(&mut s, "SELECT pg_sleep(1)").code,
        code::QUERY_CANCELED
    );
    assert_eq!(
        fails(&mut s, "SELECT 1").code,
        code::IN_FAILED_SQL_TRANSACTION
    );
    ok(&mut s, "ROLLBACK");
    ok(&mut s, "RESET statement_timeout");
    assert_eq!(q(&mut s, "SHOW statement_timeout"), rows(&[&["0"]]));
}

#[test]
fn statement_timeout_ends_lock_waits() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    ok(&mut a, "CREATE TABLE t (id int PRIMARY KEY, v int)");
    ok(&mut a, "CREATE TABLE u (id int)");
    ok(&mut a, "INSERT INTO t VALUES (1, 0)");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE t SET v = 1 WHERE id = 1");
    // lock_timeout is 10s; the statement's 100ms ends the row wait first.
    ok(&mut b, "SET statement_timeout = 100");
    let start = std::time::Instant::now();
    assert_eq!(
        fails(&mut b, "UPDATE t SET v = 2 WHERE id = 1").code,
        code::QUERY_CANCELED
    );
    // And a table lock wait.
    ok(&mut a, "DROP TABLE u");
    assert_eq!(fails(&mut b, "SELECT * FROM u").code, code::QUERY_CANCELED);
    assert!(start.elapsed() < Duration::from_secs(5));
    ok(&mut a, "COMMIT");
    assert_eq!(q(&mut b, "SELECT v FROM t"), rows(&[&["1"]]));
}

#[test]
fn cancel_backend_stops_the_running_statement() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    let pid = b.pid();
    // Idle: nothing to cancel, and the next statement is unaffected.
    assert!(!db.cancel_backend(pid));
    assert!(!db.cancel_backend(9999));
    assert_eq!(q(&mut b, "SELECT 1"), rows(&[&["1"]]));

    let cancel_soon = |db: Arc<Database>| {
        std::thread::spawn(move || {
            let start = std::time::Instant::now();
            while !db.cancel_backend(pid) {
                assert!(start.elapsed() < Duration::from_secs(10));
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };

    let t = cancel_soon(db.clone());
    let e = fails(&mut b, "SELECT pg_sleep(30)");
    assert_eq!(e.code, code::QUERY_CANCELED);
    assert_eq!(e.message, "canceling statement due to user request");
    t.join().unwrap();

    // A row lock wait.
    ok(&mut a, "CREATE TABLE t (id int PRIMARY KEY, v int)");
    ok(&mut a, "INSERT INTO t VALUES (1, 0)");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE t SET v = 1 WHERE id = 1");
    let t = cancel_soon(db.clone());
    assert_eq!(
        fails(&mut b, "UPDATE t SET v = 2 WHERE id = 1").code,
        code::QUERY_CANCELED
    );
    t.join().unwrap();
    ok(&mut a, "COMMIT");
    // The canceled update left nothing behind.
    assert_eq!(q(&mut b, "SELECT v FROM t"), rows(&[&["1"]]));
    ok(&mut b, "UPDATE t SET v = 3 WHERE id = 1");
}

#[test]
fn cancel_and_timeout_end_a_commit_waiting_for_a_standby() {
    let db = db();
    let mut a = db.session();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a int)");
    // sync_strict without a standby: every commit waits.
    let rep = db.engine().unwrap().wal().sync_rep();
    rep.configure(crate::wal::SyncMode::SyncStrict, Duration::from_secs(60));

    // An implicit commit, canceled: committed locally, with a WARNING.
    let pid = s.pid();
    let t = std::thread::spawn(move || {
        let r = s.execute("INSERT INTO t VALUES (1)").unwrap();
        (s, r)
    });
    let start = std::time::Instant::now();
    while !t.is_finished() {
        assert!(start.elapsed() < Duration::from_secs(10));
        db.cancel_backend(pid);
        std::thread::sleep(Duration::from_millis(10));
    }
    let (mut s, r) = t.join().unwrap();
    assert_eq!(r[0].tag, "INSERT 0 1");
    assert!(
        r[0].notices[0].starts_with(
            "WARNING: canceling wait for synchronous replication due to user request; the transaction has already committed locally"
        ),
        "{:?}",
        r[0].notices
    );

    // statement_timeout: COMMIT of a block, and an implicit commit.
    ok(&mut s, "SET statement_timeout = '100ms'");
    ok(&mut s, "BEGIN");
    ok(&mut s, "INSERT INTO t VALUES (2)");
    let r = s.execute("COMMIT").unwrap();
    assert_eq!(r[0].tag, "COMMIT");
    assert!(
        r[0].notices[0].contains("due to statement timeout"),
        "{r:?}"
    );
    let r = s.execute("INSERT INTO t VALUES (3)").unwrap();
    assert!(
        r[0].notices[0].contains("due to statement timeout"),
        "{r:?}"
    );
    assert!(start.elapsed() < Duration::from_secs(20));

    rep.configure(crate::wal::SyncMode::Async, Duration::from_secs(60));
    assert_eq!(
        q(&mut a, "SELECT a FROM t ORDER BY a"),
        rows(&[&["1"], &["2"], &["3"]])
    );
}

#[test]
fn create_index_and_vacuum_can_be_canceled() {
    let db = db();
    let mut a = db.session();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (a int)");
    ok(&mut s, "INSERT INTO t VALUES (1), (2), (3)");
    // Canceling itself: the flag hits the next statement of the message
    // at the index build's first page.
    let sql = format!(
        "SELECT pg_cancel_backend({}); CREATE INDEX t_a ON t (a)",
        s.pid()
    );
    assert_eq!(fails(&mut s, &sql).code, code::QUERY_CANCELED);
    assert_eq!(
        fails(&mut s, "DROP INDEX t_a").code,
        code::UNDEFINED_OBJECT,
        "the index was rolled back"
    );
    // VACUUM's own transaction waits for a lock under statement_timeout.
    ok(&mut a, "BEGIN");
    ok(&mut a, "CREATE INDEX t_a ON t (a)");
    ok(&mut s, "SET statement_timeout = 100");
    assert_eq!(fails(&mut s, "VACUUM t").code, code::QUERY_CANCELED);
    ok(&mut a, "COMMIT");
    ok(&mut s, "VACUUM t");
}

#[test]
fn pg_cancel_backend_function() {
    let db = db();
    let mut admin = db.session();
    ok(&mut admin, "CREATE USER bob; CREATE USER carol");
    let mut bob = db.session();
    bob.set_identity("bob", "tidemark");
    let mut bob2 = db.session();
    bob2.set_identity("bob", "tidemark");
    let mut carol = db.session();
    carol.set_identity("carol", "tidemark");

    let r = admin.execute("SELECT pg_cancel_backend(99999)").unwrap();
    assert_eq!(r[0].rows, vec![vec![crate::types::Value::Bool(false)]]);
    assert_eq!(
        r[0].notices,
        ["WARNING: PID 99999 is not a PostgreSQL backend process"]
    );
    // Others' sessions: only a superuser.
    let sql = format!("SELECT pg_cancel_backend({})", bob.pid());
    assert_eq!(fails(&mut carol, &sql).code, code::INSUFFICIENT_PRIVILEGE);
    // The same user's idle session: true, as PostgreSQL (signal sent).
    assert_eq!(q(&mut bob2, &sql), rows(&[&["t"]]));
    assert_eq!(
        q(
            &mut admin,
            &format!("SELECT pg_cancel_backend({}) AS c", bob.pid())
        ),
        rows(&[&["t"]])
    );
    assert_eq!(q(&mut bob, "SELECT 1"), rows(&[&["1"]]), "idle: no effect");
    assert_eq!(
        fails(&mut admin, "SELECT pg_cancel_backend(1.5)").code,
        code::FEATURE_NOT_SUPPORTED
    );

    // A running statement.
    let pid = bob.pid();
    let t = std::thread::spawn(move || {
        let e = bob.execute("SELECT pg_sleep(30)").unwrap_err();
        assert_eq!(e.code, code::QUERY_CANCELED);
    });
    let start = std::time::Instant::now();
    while !t.is_finished() {
        assert!(start.elapsed() < Duration::from_secs(10));
        q(&mut admin, &format!("SELECT pg_cancel_backend({pid})"));
        std::thread::sleep(Duration::from_millis(10));
    }
    t.join().unwrap();
}

#[test]
fn session_functions() {
    let db = db();
    let mut s = db.session();
    s.set_identity("alice", "shop");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_user, session_user, current_database(), current_schema()"
        ),
        rows(&[&["alice", "alice", "shop", "public"]])
    );
    let v = q(&mut s, "SELECT version()");
    assert!(v[0][0].starts_with("PostgreSQL 18.0 (tidemark "), "{v:?}");
    assert_eq!(
        q(&mut s, "SELECT upper(current_user) || '!'"),
        rows(&[&["ALICE!"]])
    );
}

#[test]
fn pg_stat_activity_and_pg_locks() {
    let db = db();
    let mut a = db.session();
    let mut b = db.session();
    let mut w = db.session();
    a.set_identity("alice", "shop");
    ok(&mut a, "SET application_name = 'app'");
    ok(&mut a, "CREATE TABLE t (id int PRIMARY KEY, v int)");
    ok(&mut a, "INSERT INTO t VALUES (1, 0)");
    ok(&mut a, "BEGIN");
    ok(&mut a, "UPDATE t SET v = 1 WHERE id = 1");
    let (pa, pb) = (a.pid().to_string(), b.pid().to_string());
    let ((act, locks), r) = blocked(&mut b, "UPDATE t SET v = 2 WHERE id = 1", || {
        let act = q(
            &mut w,
            "SELECT pid, usename, datname, application_name, state, query, xact_start IS NULL \
             FROM pg_stat_activity ORDER BY pid",
        );
        let locks = q(
            &mut w,
            "SELECT locktype, relation IS NULL, mode, granted, pid FROM pg_locks \
             WHERE locktype <> 'relation' OR relation >= 16384 ORDER BY pid, granted DESC, mode",
        );
        ok(&mut a, "COMMIT");
        (act, locks)
    });
    r.unwrap();
    let pw = w.pid().to_string();
    assert_eq!(
        act,
        vec![
            vec![pa.clone(), "alice".into(), "shop".into(), "app".into(), "idle in transaction".into(), "UPDATE t SET v = 1 WHERE id = 1".into(), "f".into()],
            vec![pb.clone(), "tidemark".into(), "tidemark".into(), "".into(), "active".into(), "UPDATE t SET v = 2 WHERE id = 1".into(), "f".into()],
            vec![pw, "tidemark".into(), "tidemark".into(), "".into(), "active".into(), "SELECT pid, usename, datname, application_name, state, query, xact_start IS NULL FROM pg_stat_activity ORDER BY pid".into(), "f".into()],
        ]
    );
    // a: RowExclusive on t and its index, its own xid; b: the same table
    // locks, its xid, and a wait for a's xid.
    let row = |k: &str, null: &str, m: &str, g: &str, p: &str| -> Vec<String> {
        vec![k.into(), null.into(), m.into(), g.into(), p.into()]
    };
    assert!(
        locks.contains(&row("relation", "f", "RowExclusiveLock", "t", &pa)),
        "{locks:?}"
    );
    assert!(
        locks.contains(&row("transactionid", "t", "ExclusiveLock", "t", &pa)),
        "{locks:?}"
    );
    assert!(
        locks.contains(&row("relation", "f", "RowExclusiveLock", "t", &pb)),
        "{locks:?}"
    );
    assert!(
        locks
            .iter()
            .any(|l| l[0] == "transactionid" && !l[3].starts_with('t') && l[4] == pb),
        "{locks:?}"
    );
    drop(b);
    assert_eq!(
        q(&mut w, "SELECT count(*) FROM pg_stat_activity"),
        rows(&[&["2"]])
    );
    assert_eq!(
        q(
            &mut a,
            "SELECT state, xact_start IS NULL FROM pg_stat_activity WHERE pid = pg_backend_pid()"
        ),
        rows(&[&["active", "f"]])
    );
    // No WAL senders: no standbys (tests/standby.rs covers the rows).
    assert_eq!(
        q(
            &mut w,
            "SELECT count(*), count(replay_lsn), count(sync_state) FROM pg_stat_replication"
        ),
        rows(&[&["0", "0", "0"]])
    );
}

#[test]
fn describe_and_parameters() {
    use crate::sql::params::{ParamType, param_count, substitute};
    use crate::sql::session::parse;
    use crate::types::{DataType, Value};
    let db = db();
    let mut s = db.session();
    ok(
        &mut s,
        "CREATE TABLE t (id int PRIMARY KEY, name text, ts timestamp)",
    );
    let stmt = parse("SELECT id, name AS n, id + $1 FROM t WHERE id = $2")
        .unwrap()
        .remove(0);
    assert_eq!(param_count(&stmt).unwrap(), 2);
    // Describe of the statement: parameters as NULLs.
    let probe = substitute(&stmt, &[None, None], &[]).unwrap();
    let cols = s.describe(&probe).unwrap().unwrap();
    let names: Vec<(&str, DataType)> = cols.iter().map(|c| (c.name.as_str(), c.ty)).collect();
    assert_eq!(
        names,
        [
            ("id", DataType::Int4),
            ("n", DataType::Text),
            ("?column?", DataType::Int4)
        ]
    );
    let ins = parse("INSERT INTO t VALUES ($1, $2, $3)")
        .unwrap()
        .remove(0);
    assert_eq!(s.describe(&ins).unwrap(), None);
    let bound = substitute(
        &ins,
        &[
            Some("1".into()),
            Some("O'Neil".into()),
            Some("2026-01-02 03:04:05".into()),
        ],
        &[
            ParamType::from_oid(23),
            ParamType::Unknown,
            ParamType::Unknown,
        ],
    )
    .unwrap();
    assert_eq!(s.run(&bound).unwrap().tag, "INSERT 0 1");
    let q1 = substitute(&stmt, &[Some("10".into()), Some("1".into())], &[]).unwrap();
    let r = s.run(&q1).unwrap();
    assert_eq!(
        r.rows,
        vec![vec![
            Value::Int4(1),
            Value::Text("O'Neil".into()),
            Value::Int4(11)
        ]]
    );
    assert_eq!(
        s.describe(&parse("SHOW lock_timeout").unwrap()[0])
            .unwrap()
            .unwrap()[0]
            .name,
        "lock_timeout"
    );
    // A describe error inside a block fails the block.
    ok(&mut s, "BEGIN");
    assert_eq!(
        s.describe(&parse("SELECT * FROM nope").unwrap()[0])
            .unwrap_err()
            .code,
        code::UNDEFINED_TABLE
    );
    assert_eq!(s.status(), 'E');
    ok(&mut s, "ROLLBACK");
    assert!(
        s.describe(&parse("SELECT * FROM nope").unwrap()[0])
            .is_err()
    );
    assert_eq!(s.status(), 'I');
}

#[test]
fn wal_functions() {
    use crate::storage::page::Lsn;
    let db = db();
    let mut s = db.session();
    ok(&mut s, "CREATE TABLE t (id int)");
    let lsn = |s: &mut Session, sql: &str| Lsn::parse(&q(s, sql)[0][0]).unwrap();
    let before = lsn(&mut s, "SELECT pg_current_wal_lsn()");
    ok(&mut s, "INSERT INTO t VALUES (1)");
    let after = lsn(&mut s, "SELECT pg_current_wal_lsn()");
    assert!(after > before, "{before} < {after}");
    // The switch ends the segment; a second one has nothing to switch.
    let r = s.execute("SELECT pg_switch_wal() AS sw").unwrap();
    assert_eq!(r[0].columns[0].name, "sw");
    let end = lsn(&mut s, "SELECT pg_switch_wal()");
    assert_eq!(end.0 % cfg().segment_size, 0);
    assert_eq!(lsn(&mut s, "SELECT pg_current_wal_lsn()"), end);
    // pg_switch_wal() also runs in a block, without affecting it.
    ok(&mut s, "BEGIN");
    ok(&mut s, "INSERT INTO t VALUES (2)");
    q(&mut s, "SELECT pg_switch_wal()");
    ok(&mut s, "COMMIT");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), rows(&[&["2"]]));
    assert_eq!(
        fails(&mut s, "SELECT pg_switch_wal(1)").code,
        code::UNDEFINED_FUNCTION
    );

    // Base backups need backup_directory, and not in a block.
    for sql in [
        "SELECT tidemark_base_backup('b1')",
        "SELECT * FROM tidemark_base_backup('b1')",
    ] {
        assert_eq!(
            fails(&mut s, sql).code,
            code::OBJECT_NOT_IN_PREREQUISITE_STATE
        );
    }
    ok(&mut s, "BEGIN");
    assert_eq!(
        fails(&mut s, "SELECT tidemark_base_backup('b1')").code,
        code::ACTIVE_SQL_TRANSACTION
    );
    ok(&mut s, "ROLLBACK");
    let stmt = &super::session::parse("SELECT * FROM tidemark_base_backup('b1')").unwrap()[0];
    let cols: Vec<String> = s
        .describe(stmt)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(cols, ["label", "start_lsn", "end_lsn"]);
    let stmt = &super::session::parse("SELECT end_lsn AS e, label FROM tidemark_base_backup('b1')")
        .unwrap()[0];
    let cols: Vec<String> = s
        .describe(stmt)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(cols, ["e", "label"]);
    assert_eq!(
        fails(&mut s, "SELECT nope FROM tidemark_base_backup('b1')").code,
        code::UNDEFINED_COLUMN
    );
    let r = s
        .execute("SELECT *, pg_switch_wal AS x FROM pg_switch_wal()")
        .unwrap();
    assert_eq!(r[0].columns.len(), 2);
    assert_eq!(r[0].rows[0][0], r[0].rows[0][1]);
}

// ---- reader node (read-only sessions) ----

const READER_WAIT: Duration = Duration::from_secs(10);

/// A writer's database and a reader node on the same storage, not
/// attached yet.
fn writer_and_reader() -> (Arc<Database>, Arc<crate::reader::Reader>, Arc<Database>) {
    let mem = Arc::new(MemBackend::default());
    crate::catalog::initdb(mem.clone(), Arc::new(SingleModeFlush::new(FENCE)), cfg()).unwrap();
    let engine = Arc::new(
        Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            128,
        )
        .unwrap(),
    );
    let policy = WaitPolicy {
        lock_timeout: Some(Duration::from_secs(10)),
        deadlock_timeout: Duration::from_millis(100),
    };
    let w = Database::new(engine, policy).unwrap();
    let r = Arc::new(crate::reader::Reader::start(mem, cfg(), 128).unwrap());
    let rdb = Database::open_reader(
        r.clone(),
        DbOptions {
            policy,
            statement_timeout: None,
            max_connections: 100,
            max_key_locks: crate::lock::DEFAULT_MAX_KEY_LOCKS,
            backup_directory: None,
            config_file: None,
        },
    )
    .unwrap();
    (w, r, rdb)
}

/// The reader has taken in everything the writer wrote.
fn reader_caught_up(w: &Database, r: &crate::reader::Reader) {
    let wal = w.engine().unwrap().wal();
    wal.flush_all();
    let end = wal.flushed_lsn();
    r.notify_flushed(end);
    assert_eq!(r.wait_replayed(end, READER_WAIT), end);
    assert_eq!(r.error(), None);
}

/// Attaches the reader as the link does, and lets it get its snapshots.
fn reader_attached(w: &Database, r: &crate::reader::Reader) {
    let e = w.engine().unwrap();
    e.wal().flush_all();
    r.attached(e.wal().flushed_lsn());
    e.log_running_xacts().unwrap();
    reader_caught_up(w, r);
    assert!(r.is_safe() && r.has_snapshots());
}

#[test]
fn a_reader_answers_queries_as_of_what_it_replayed() {
    let (w, r, rdb) = writer_and_reader();
    let mut ws = w.session();
    ok(&mut ws, "CREATE TABLE t (id int PRIMARY KEY, v text)");
    ok(&mut ws, "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");

    // Not attached: its pages cannot be trusted, nobody is served.
    let mut rs = rdb.session();
    assert_eq!(rdb.accepting(), Err(crate::reader::NotServing::NotSafe));
    let e = fails(&mut rs, "SELECT count(*) FROM t");
    assert_eq!(e.code, code::CANNOT_CONNECT_NOW);

    reader_attached(&w, &r);
    assert_eq!(rdb.accepting(), Ok(()));
    assert_eq!(q(&mut rs, "SELECT count(*) FROM t"), rows(&[&["3"]]));
    assert_eq!(q(&mut rs, "SELECT v FROM t WHERE id = 2"), rows(&[&["b"]]));
    assert_eq!(
        nodes(&rs.plan("SELECT v FROM t WHERE id = 2").unwrap()),
        ["Project", "IndexScan t_pkey"]
    );

    // The writer's open transaction is not seen until it commits.
    ok(&mut ws, "BEGIN");
    ok(&mut ws, "INSERT INTO t VALUES (4, 'd')");
    ok(&mut ws, "UPDATE t SET v = 'B' WHERE id = 2");
    reader_caught_up(&w, &r);
    assert_eq!(
        q(&mut rs, "SELECT id, v FROM t ORDER BY id"),
        rows(&[&["1", "a"], &["2", "b"], &["3", "c"]])
    );
    ok(&mut ws, "COMMIT");
    reader_caught_up(&w, &r);
    assert_eq!(
        q(&mut rs, "SELECT id, v FROM t ORDER BY id"),
        rows(&[&["1", "a"], &["2", "B"], &["3", "c"], &["4", "d"]])
    );

    // A rolled back one never is.
    ok(&mut ws, "BEGIN");
    ok(&mut ws, "DELETE FROM t");
    ok(&mut ws, "ROLLBACK");
    reader_caught_up(&w, &r);
    assert_eq!(q(&mut rs, "SELECT count(*) FROM t"), rows(&[&["4"]]));

    // A block under snapshot isolation keeps its snapshot while the
    // reader replays on; DDL of the writer arrives like data.
    ok(&mut rs, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(q(&mut rs, "SELECT count(*) FROM t"), rows(&[&["4"]]));
    ok(&mut ws, "DELETE FROM t WHERE id = 1");
    ok(&mut ws, "CREATE TABLE u (k int)");
    ok(&mut ws, "INSERT INTO u VALUES (7)");
    reader_caught_up(&w, &r);
    assert_eq!(q(&mut rs, "SELECT count(*) FROM t"), rows(&[&["4"]]));
    assert_eq!(
        fails(&mut rs, "SELECT * FROM u").code,
        code::UNDEFINED_TABLE
    );
    ok(&mut rs, "ROLLBACK");
    assert_eq!(q(&mut rs, "SELECT count(*) FROM t"), rows(&[&["3"]]));
    assert_eq!(q(&mut rs, "SELECT k FROM u"), rows(&[&["7"]]));
    assert_eq!(r.future_reads(), 0);
}

#[test]
fn a_reader_refuses_to_change_anything() {
    let (w, r, rdb) = writer_and_reader();
    let mut ws = w.session();
    ok(&mut ws, "CREATE TABLE t (id int PRIMARY KEY, v text)");
    ok(&mut ws, "INSERT INTO t VALUES (1, 'a')");
    reader_attached(&w, &r);

    let mut rs = rdb.session();
    for (sql, what) in [
        ("INSERT INTO t VALUES (2, 'b')", "INSERT"),
        ("UPDATE t SET v = 'x'", "UPDATE"),
        ("DELETE FROM t", "DELETE"),
        ("CREATE TABLE u (k int)", "CREATE TABLE"),
        ("DROP TABLE t", "DROP TABLE"),
        ("CREATE INDEX t_v ON t (v)", "CREATE INDEX"),
        ("DROP INDEX t_pkey", "DROP INDEX"),
        ("VACUUM t", "VACUUM"),
        ("SELECT pg_switch_wal()", "pg_switch_wal()"),
        ("SELECT tidemark_base_backup('b')", "tidemark_base_backup()"),
        ("CREATE USER u", "CREATE ROLE"),
        ("ALTER ROLE tidemark PASSWORD 'p'", "ALTER ROLE"),
        ("DROP ROLE IF EXISTS u", "DROP ROLE"),
    ] {
        let e = fails(&mut rs, sql);
        assert_eq!(e.code, code::READ_ONLY_SQL_TRANSACTION, "{sql}: {e}");
        assert_eq!(
            e.to_string(),
            format!("cannot execute {what} in a read-only transaction"),
            "{sql}"
        );
    }
    // Session commands and transaction blocks work; a refused statement
    // fails its block.
    ok(&mut rs, "SET lock_timeout = '1s'");
    assert_eq!(q(&mut rs, "SHOW lock_timeout"), rows(&[&["1s"]]));
    ok(&mut rs, "BEGIN");
    assert_eq!(q(&mut rs, "SELECT v FROM t"), rows(&[&["a"]]));
    assert_eq!(
        fails(&mut rs, "INSERT INTO t VALUES (2, 'b')").code,
        code::READ_ONLY_SQL_TRANSACTION
    );
    assert_eq!(
        fails(&mut rs, "SELECT v FROM t").code,
        code::IN_FAILED_SQL_TRANSACTION
    );
    assert_eq!(ok(&mut rs, "COMMIT"), "ROLLBACK");
    assert_eq!(q(&mut rs, "SELECT v FROM t"), rows(&[&["a"]]));
    // Catalog introspection reads.
    assert_eq!(q(&mut rs, "SHOW TABLES"), rows(&[&["t"]]));
    assert_eq!(
        q(&mut rs, "DESCRIBE t"),
        rows(&[&["id", "integer", "t", "NULL"], &["v", "text", "f", "NULL"]])
    );
    assert_eq!(
        q(
            &mut rs,
            "SELECT index_name FROM tm_indexes WHERE table_name = 't'"
        ),
        rows(&[&["t_pkey"]])
    );

    // Nothing reached the writer.
    reader_caught_up(&w, &r);
    assert_eq!(q(&mut ws, "SELECT id, v FROM t"), rows(&[&["1", "a"]]));
}

#[test]
fn a_reader_that_cannot_vouch_for_its_pages_fails_the_query() {
    let (w, r, rdb) = writer_and_reader();
    let mut ws = w.session();
    ok(&mut ws, "CREATE TABLE t (id int)");
    ok(&mut ws, "INSERT INTO t VALUES (1)");
    ok(&mut ws, "CREATE TABLE late (id int)");
    reader_attached(&w, &r);
    let mut rs = rdb.session();

    // Detached (the link went down): the open block fails, and the
    // session can end it and go on once the reader is back.
    ok(&mut rs, "BEGIN");
    assert_eq!(q(&mut rs, "SELECT id FROM t"), rows(&[&["1"]]));
    r.detached();
    let e = fails(&mut rs, "SELECT id FROM t");
    assert_eq!(e.code, code::CANNOT_CONNECT_NOW);
    assert_eq!(rs.status(), 'E');
    assert_eq!(ok(&mut rs, "ROLLBACK"), "ROLLBACK");
    assert_eq!(rdb.accepting(), Err(crate::reader::NotServing::NotSafe));
    reader_attached(&w, &r);
    assert_eq!(q(&mut rs, "SELECT id FROM t"), rows(&[&["1"]]));

    // A reader that stopped following without knowing it is detached
    // (frozen, then woken): the writer, no longer held back, puts a page
    // on disk that the reader has not replayed. The query that reads it
    // fails instead of answering from the reader's future.
    r.freeze();
    std::thread::sleep(Duration::from_millis(300));
    ok(&mut ws, "INSERT INTO late VALUES (1)");
    w.engine().unwrap().checkpoint().unwrap();
    let e = fails(&mut rs, "SELECT id FROM late");
    assert_eq!(e.code, code::CANNOT_CONNECT_NOW);
    assert_eq!(
        e.to_string(),
        "the reader read a page newer than the WAL it has replayed"
    );
    assert_eq!(r.future_reads(), 1);
}

#[test]
fn a_reader_snapshot_whose_rows_vacuum_removed_fails_with_a_conflict() {
    let (w, r, rdb) = writer_and_reader();
    let mut ws = w.session();
    ok(&mut ws, "CREATE TABLE t (id int PRIMARY KEY, v text)");
    ok(&mut ws, "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    reader_attached(&w, &r);

    // Two blocks that have looked at the table: one keeps its snapshot,
    // the other takes a new one per statement.
    let mut kept = rdb.session();
    ok(&mut kept, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(q(&mut kept, "SELECT count(*) FROM t"), rows(&[&["3"]]));
    let mut fresh = rdb.session();
    ok(&mut fresh, "BEGIN");
    assert_eq!(q(&mut fresh, "SELECT count(*) FROM t"), rows(&[&["3"]]));

    // No link here: the writer has not heard of the reader's xmin, as
    // in the moment before the first report arrives. Its vacuum removes
    // a row the kept snapshot still sees.
    ok(&mut ws, "DELETE FROM t WHERE id = 1");
    ok(&mut ws, "VACUUM t");
    reader_caught_up(&w, &r);

    let e = fails(&mut kept, "SELECT count(*) FROM t");
    assert_eq!(e.code, code::SERIALIZATION_FAILURE);
    assert_eq!(
        e.to_string(),
        "canceling statement due to conflict with recovery"
    );
    // The block is over; a new one sees the table as it is now.
    assert_eq!(kept.status(), 'E');
    assert_eq!(
        fails(&mut kept, "SELECT 1").code,
        code::IN_FAILED_SQL_TRANSACTION
    );
    assert_eq!(ok(&mut kept, "ROLLBACK"), "ROLLBACK");
    assert_eq!(
        q(&mut kept, "SELECT id FROM t ORDER BY id"),
        rows(&[&["2"], &["3"]])
    );
    // A new snapshot does not need what was removed.
    assert_eq!(q(&mut fresh, "SELECT count(*) FROM t"), rows(&[&["2"]]));
    assert_eq!(q(&mut fresh, "SELECT v FROM t WHERE id = 1"), rows(&[]));
    ok(&mut fresh, "COMMIT");

    // A snapshot taken after the delete was replayed is not touched by
    // the vacuum that follows.
    ok(&mut ws, "DELETE FROM t WHERE id = 2");
    reader_caught_up(&w, &r);
    ok(&mut kept, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(q(&mut kept, "SELECT count(*) FROM t"), rows(&[&["1"]]));
    ok(&mut ws, "VACUUM t");
    reader_caught_up(&w, &r);
    assert_eq!(q(&mut kept, "SELECT id FROM t"), rows(&[&["3"]]));
    ok(&mut kept, "COMMIT");
    assert_eq!(r.future_reads(), 0);
}

#[test]
fn a_reader_statement_on_a_dropped_table_fails_with_a_conflict() {
    let (w, r, rdb) = writer_and_reader();
    let mut ws = w.session();
    ok(&mut ws, "CREATE TABLE t (id int PRIMARY KEY, v text)");
    for i in 0..200 {
        let v = "x".repeat(200);
        ok(&mut ws, &format!("INSERT INTO t VALUES ({i}, '{v}')"));
    }
    ok(&mut ws, "CREATE TABLE keep (id int)");
    ok(&mut ws, "INSERT INTO keep VALUES (1)");
    reader_attached(&w, &r);
    let file = q(
        &mut ws,
        "SELECT relfilenode FROM sys_class WHERE relname = 't'",
    )[0][0]
        .parse()
        .unwrap();
    let page = |blk| crate::buffer::BufferTag {
        rel: crate::storage::backend::RelFileId(file),
        blk: crate::storage::page::BlockNumber(blk),
    };

    // A block whose snapshot has the table, and a page of it that a
    // statement is looking at when the drop is replayed.
    let mut rs = rdb.session();
    ok(&mut rs, "BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(q(&mut rs, "SELECT count(*) FROM keep"), rows(&[&["1"]]));
    let pin = r.pool().fetch(page(0)).unwrap();
    ok(&mut ws, "DROP TABLE t");
    reader_caught_up(&w, &r);
    // Replay went on past the pinned page, which stays as it was.
    assert_eq!(r.error(), None);
    assert_eq!(r.pool().pin_count(page(0)), Some(1));
    drop(pin);
    assert!(matches!(
        r.pool().fetch(page(1)),
        Err(crate::buffer::BufferError::Dropped { .. })
    ));

    // The snapshot still has the table, its file is gone.
    let e = fails(&mut rs, "SELECT count(*) FROM t");
    assert_eq!(e.code, code::SERIALIZATION_FAILURE);
    assert_eq!(
        e.to_string(),
        "canceling statement due to conflict with recovery"
    );
    assert_eq!(rs.status(), 'E');
    assert_eq!(ok(&mut rs, "ROLLBACK"), "ROLLBACK");
    assert_eq!(
        fails(&mut rs, "SELECT count(*) FROM t").code,
        code::UNDEFINED_TABLE
    );
    assert_eq!(q(&mut rs, "SELECT count(*) FROM keep"), rows(&[&["1"]]));
}

/// sys_user rows as (name, superuser, login, has password).
fn user_rows(s: &mut Session) -> Vec<Vec<String>> {
    q(
        s,
        "SELECT usename, usesuper, usecanlogin, passwd IS NOT NULL FROM sys_user ORDER BY oid",
    )
}

#[test]
fn create_alter_drop_role() {
    use crate::auth::scram::Verifier;
    let db = db();
    let mut s = db.session();
    assert_eq!(ok(&mut s, "CREATE USER alice PASSWORD 'pw'"), "CREATE ROLE");
    assert_eq!(ok(&mut s, "CREATE ROLE readers"), "CREATE ROLE");
    assert_eq!(
        ok(
            &mut s,
            "CREATE ROLE ops WITH LOGIN SUPERUSER INHERIT NOCREATEDB"
        ),
        "CREATE ROLE"
    );
    assert_eq!(
        user_rows(&mut s),
        rows(&[
            &["tidemark", "t", "t", "f"],
            &["alice", "f", "t", "t"],
            &["readers", "f", "f", "f"],
            &["ops", "t", "t", "f"],
        ])
    );
    // The password is stored as a SCRAM verifier of it.
    let v = q(
        &mut s,
        "SELECT passwd FROM sys_user WHERE usename = 'alice'",
    );
    let v = Verifier::parse(&v[0][0]).unwrap();
    assert_eq!(
        v,
        Verifier::with_salt(b"pw", &v.salt, v.iterations).unwrap()
    );
    // A verifier is stored as is.
    let given = Verifier::with_salt(b"other", b"0123456789abcdef", 4096)
        .unwrap()
        .to_string();
    ok(
        &mut s,
        &format!("ALTER USER readers PASSWORD '{given}' LOGIN"),
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT passwd, usecanlogin FROM sys_user WHERE usename = 'readers'"
        ),
        rows(&[&[&given, "t"]])
    );
    // An empty password clears it, with PostgreSQL's notice.
    let r = s.execute("ALTER ROLE alice PASSWORD ''").unwrap();
    assert_eq!(
        r[0].notices,
        ["NOTICE: empty string is not a valid password, clearing password"]
    );
    ok(&mut s, "ALTER ROLE readers PASSWORD NULL NOLOGIN");
    ok(&mut s, "ALTER ROLE ops NOSUPERUSER");
    assert_eq!(
        user_rows(&mut s)[1..],
        rows(&[
            &["alice", "f", "t", "f"],
            &["readers", "f", "f", "f"],
            &["ops", "f", "t", "f"],
        ])
    );

    // Errors, with PostgreSQL's codes.
    assert_eq!(
        fails(&mut s, "CREATE ROLE alice").code,
        code::DUPLICATE_OBJECT
    );
    assert_eq!(
        fails(&mut s, "ALTER ROLE nobody LOGIN").code,
        code::UNDEFINED_OBJECT
    );
    assert_eq!(
        fails(&mut s, "DROP ROLE nobody").code,
        code::UNDEFINED_OBJECT
    );
    let e = fails(&mut s, "DROP ROLE tidemark");
    assert_eq!(
        (e.code, e.message.as_str()),
        (code::OBJECT_IN_USE, "current user cannot be dropped")
    );
    assert_eq!(
        fails(&mut s, "ALTER ROLE tidemark NOSUPERUSER").code,
        code::INSUFFICIENT_PRIVILEGE
    );
    for unsupported in [
        "CREATE ROLE x CREATEDB",
        "CREATE ROLE x REPLICATION",
        "CREATE ROLE x VALID UNTIL '2030-01-01'",
        "CREATE ROLE x IN ROLE readers",
        "ALTER ROLE alice CREATEROLE",
        "ALTER ROLE alice RENAME TO bob",
        "ALTER ROLE alice SET work_mem = 1",
    ] {
        assert_eq!(
            fails(&mut s, unsupported).code,
            code::FEATURE_NOT_SUPPORTED,
            "{unsupported}"
        );
    }

    // DROP, IF EXISTS, and several names.
    let r = s.execute("DROP ROLE IF EXISTS nobody, readers").unwrap();
    assert_eq!(
        r[0].notices,
        ["NOTICE: role \"nobody\" does not exist, skipping"]
    );
    assert_eq!(r[0].tag, "DROP ROLE");
    ok(&mut s, "DROP USER alice, ops");
    assert_eq!(user_rows(&mut s), rows(&[&["tidemark", "t", "t", "f"]]));
}

#[test]
fn roles_are_transactional() {
    let db = db();
    let mut s = db.session();
    ok(&mut s, "BEGIN");
    ok(&mut s, "CREATE USER tmp");
    assert_eq!(user_rows(&mut s).len(), 2);
    ok(&mut s, "ROLLBACK");
    assert_eq!(user_rows(&mut s).len(), 1);
    // A failed statement in a message rolls back the role made before it.
    fails(&mut s, "CREATE USER tmp; SELECT 1/0");
    assert_eq!(user_rows(&mut s).len(), 1);
    ok(&mut s, "CREATE USER tmp; ALTER USER tmp SUPERUSER");
    assert_eq!(user_rows(&mut s)[1], ["tmp", "t", "t", "f"]);
}

#[test]
fn only_superusers_manage_roles() {
    let db = db();
    let mut admin = db.session();
    ok(
        &mut admin,
        "CREATE USER alice PASSWORD 'a'; CREATE USER bob",
    );
    let mut s = db.session();
    s.set_identity("alice", "tidemark");
    let denied = |s: &mut Session, sql: &str| {
        let e = fails(s, sql);
        assert_eq!(e.code, code::INSUFFICIENT_PRIVILEGE, "{sql}: {e}");
        e.message
    };
    assert_eq!(
        denied(&mut s, "CREATE ROLE carol"),
        "permission denied to create role"
    );
    denied(&mut s, "ALTER ROLE alice SUPERUSER");
    denied(&mut s, "ALTER ROLE alice PASSWORD 'b' NOLOGIN");
    denied(&mut s, "ALTER ROLE bob PASSWORD 'b'");
    denied(&mut s, "DROP ROLE bob");
    assert_eq!(
        denied(&mut s, "SELECT count(*) FROM sys_user"),
        "permission denied for table sys_user"
    );
    assert_eq!(
        denied(&mut s, "SELECT pg_switch_wal()"),
        "permission denied for function pg_switch_wal"
    );
    denied(&mut s, "SELECT tidemark_base_backup('b')");
    // The refusal fails an open block, as any error does.
    ok(&mut s, "BEGIN");
    denied(&mut s, "SELECT pg_switch_wal()");
    assert_eq!(s.status(), 'E');
    ok(&mut s, "ROLLBACK");
    // Their own password is all a user may change.
    ok(&mut s, "ALTER USER alice PASSWORD 'new'");
    assert_eq!(
        q(
            &mut admin,
            "SELECT passwd IS NOT NULL FROM sys_user WHERE usename = 'alice'"
        ),
        rows(&[&["t"]])
    );
    // A user unknown to sys_user is no superuser; one made superuser is,
    // from their next statement.
    let mut ghost = db.session();
    ghost.set_identity("ghost", "tidemark");
    denied(&mut ghost, "CREATE ROLE x");
    ok(&mut admin, "ALTER ROLE alice SUPERUSER");
    ok(&mut s, "CREATE ROLE carol");
    assert_eq!(q(&mut s, "SELECT count(*) FROM sys_user"), rows(&[&["4"]]));
}

#[test]
fn create_user_parses_as_create_role_login() {
    let stmt = &super::session::parse("CREATE USER x PASSWORD 'p'").unwrap()[0];
    // CREATE USER is read as CREATE ROLE ... LOGIN.
    assert_eq!(stmt.to_string(), "CREATE ROLE x LOGIN PASSWORD 'p'");
    let stmts = super::session::parse("CREATE USER MAPPING FOR u SERVER s; SELECT 1").unwrap();
    assert_eq!(stmts.len(), 2);
    assert!(super::session::parse("SELECT 1 SELECT 2").is_err());
}
