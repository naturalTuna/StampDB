//! System views computed when queried (no stored rows), with a subset of
//! the columns of PostgreSQL's: pg_stat_user_tables (DESIGN r14),
//! pg_stat_activity and pg_locks (r15), pg_stat_replication (r21).
//! Without a session environment the views are empty.

use super::binder::Env;
use super::error::Result;
use crate::catalog::Catalog;
use crate::lock::LockTag;
use crate::stats::StatsCollector;
use crate::txn::Transaction;
use crate::types::{DataType, Value};
use crate::wal::recovery::FIRST_OID;

/// A view's columns and current rows.
pub struct ViewRows {
    pub columns: Vec<(&'static str, DataType)>,
    pub rows: Vec<Vec<Value>>,
}

/// The rows of system view `name`, or `None` if there is no such view.
pub fn view(
    name: &str,
    cat: &Catalog,
    txn: &mut Transaction,
    env: Option<Env<'_>>,
) -> Result<Option<ViewRows>> {
    let mut v = match name {
        "pg_stat_user_tables" => {
            let empty = StatsCollector::new();
            stat_user_tables(cat, txn, env.map_or(&empty, |e| e.stats))?
        }
        "pg_stat_activity" => stat_activity(env),
        "pg_locks" => locks(env),
        "pg_stat_replication" => stat_replication(env),
        _ => return Ok(None),
    };
    if env.is_none() {
        v.rows.clear();
    }
    Ok(Some(v))
}

fn text(s: &str) -> Value {
    Value::Text(s.to_owned())
}

fn stat_activity(env: Option<Env<'_>>) -> ViewRows {
    use DataType::{Int4, Text, Timestamp};
    let columns = vec![
        ("pid", Int4),
        ("datname", Text),
        ("usename", Text),
        ("application_name", Text),
        ("client_addr", Text),
        ("backend_start", Timestamp),
        ("xact_start", Timestamp),
        ("state", Text),
        ("query", Text),
    ];
    let rows = env
        .map(|e| e.activity.snapshot())
        .unwrap_or_default()
        .into_iter()
        .map(|b| {
            vec![
                Value::Int4(i32::try_from(b.pid).unwrap_or(i32::MAX)),
                text(&b.database),
                text(&b.user),
                text(&b.application_name),
                b.client_addr.as_deref().map_or(Value::Null, text),
                Value::Timestamp(b.backend_start),
                b.xact_start.map_or(Value::Null, Value::Timestamp),
                text(b.state.name()),
                text(&b.query),
            ]
        })
        .collect();
    ViewRows { columns, rows }
}

fn locks(env: Option<Env<'_>>) -> ViewRows {
    use DataType::{Bool, Int4, Int8, Text};
    let columns = vec![
        ("locktype", Text),
        ("relation", Int8),
        ("transactionid", Int8),
        ("mode", Text),
        ("granted", Bool),
        ("pid", Int4),
    ];
    let mut rows = Vec::new();
    if let Some(e) = env {
        let backends = e.activity.snapshot();
        for l in e.locks.snapshot() {
            let (kind, rel, xid) = match &l.tag {
                LockTag::Relation(r) => ("relation", Value::Int8(i64::from(r.0)), Value::Null),
                LockTag::Transaction(x) => (
                    "transactionid",
                    Value::Null,
                    Value::Int8(i64::try_from(x.0).unwrap_or(i64::MAX)),
                ),
                // Foreign key locks on a unique index key (no PostgreSQL
                // counterpart: it uses tuple locks).
                LockTag::Key { index, .. } => ("key", Value::Int8(i64::from(index.0)), Value::Null),
            };
            let pid = backends
                .iter()
                .find(|b| b.txn == Some(l.owner))
                .map_or(Value::Null, |b| {
                    Value::Int4(i32::try_from(b.pid).unwrap_or(i32::MAX))
                });
            rows.push(vec![
                text(kind),
                rel,
                xid,
                text(l.mode.pg_name()),
                Value::Bool(l.granted),
                pid,
            ]);
        }
    }
    ViewRows { columns, rows }
}

fn stat_replication(env: Option<Env<'_>>) -> ViewRows {
    use DataType::{Int4, Text};
    let columns = vec![
        ("pid", Int4),
        ("application_name", Text),
        ("client_addr", Text),
        ("client_port", Int4),
        ("state", Text),
        ("sent_lsn", Text),
        ("write_lsn", Text),
        ("flush_lsn", Text),
        ("replay_lsn", Text),
        ("sync_state", Text),
    ];
    let rows = env
        .and_then(|e| e.replication)
        .map(|r| r.status())
        .unwrap_or_default()
        .into_iter()
        .map(|s| {
            // Before the start request the positions are not known yet.
            let lsn = |l: crate::storage::page::Lsn| {
                if s.streaming {
                    text(&l.to_string())
                } else {
                    Value::Null
                }
            };
            // The receiver reports append and flush together.
            vec![
                Value::Int4(i32::try_from(s.id).unwrap_or(i32::MAX)),
                text(&s.name),
                text(&crate::server::config::canonical(s.peer.ip()).to_string()),
                Value::Int4(i32::from(s.peer.port())),
                text(if s.streaming { "streaming" } else { "startup" }),
                lsn(s.sent),
                lsn(s.flushed),
                lsn(s.flushed),
                lsn(s.replayed),
                text(if s.sync { "sync" } else { "async" }),
            ]
        })
        .collect();
    ViewRows { columns, rows }
}

fn stat_user_tables(
    cat: &Catalog,
    txn: &mut Transaction,
    stats: &StatsCollector,
) -> Result<ViewRows> {
    use DataType::{Int8, Text, Timestamp};
    let columns = vec![
        ("relid", Int8),
        ("relname", Text),
        ("n_tup_ins", Int8),
        ("n_tup_upd", Int8),
        ("n_tup_del", Int8),
        ("n_live_tup", Int8),
        ("n_dead_tup", Int8),
        ("last_vacuum", Timestamp),
        ("last_autovacuum", Timestamp),
        ("vacuum_count", Int8),
        ("autovacuum_count", Int8),
    ];
    let count = |n: u64| Value::Int8(i64::try_from(n).unwrap_or(i64::MAX));
    let time = |t: Option<i64>| t.map_or(Value::Null, Value::Timestamp);
    let mut rows = Vec::new();
    for t in cat.tables(txn)? {
        if t.oid < FIRST_OID {
            continue;
        }
        let s = stats.get(t.oid);
        rows.push(vec![
            Value::Int8(i64::from(t.oid)),
            Value::Text(t.name),
            count(s.n_tup_ins),
            count(s.n_tup_upd),
            count(s.n_tup_del),
            count(s.n_live_tup),
            count(s.n_dead_tup),
            time(s.last_vacuum),
            time(s.last_autovacuum),
            count(s.vacuum_count),
            count(s.autovacuum_count),
        ]);
    }
    Ok(ViewRows { columns, rows })
}
