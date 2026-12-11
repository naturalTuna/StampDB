//! System views computed when queried (no stored rows), with a subset of
//! the columns of PostgreSQL's: pg_stat_user_tables (DESIGN r14),
//! pg_stat_activity and pg_locks (r15), pg_stat_replication (r21); and
//! the catalog views under Tidemark's own names (step 26): tm_tables,
//! tm_columns, tm_indexes, tm_constraints, tm_users. The sys_* tables are
//! the storage layout; the tm_* views are what users and tools read.
//! Without a session environment the views are empty.

use super::binder::Env;
use super::error::Result;
use crate::catalog::{Catalog, ConstraintInfo, FkAction, RelationInfo};
use crate::lock::LockTag;
use crate::stats::StatsCollector;
use crate::storage::page::PAGE_SIZE;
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
        "tm_tables" => tm_tables(cat, txn)?,
        "tm_columns" => tm_columns(cat, txn)?,
        "tm_indexes" => tm_indexes(cat, txn)?,
        "tm_constraints" => tm_constraints(cat, txn)?,
        "tm_users" => tm_users(cat, txn)?,
        _ => return Ok(None),
    };
    if env.is_none() {
        v.rows.clear();
    }
    Ok(Some(v))
}

/// Names of the system views, which no table or index may take.
pub const VIEW_NAMES: [&str; 9] = [
    "pg_stat_user_tables",
    "pg_stat_activity",
    "pg_locks",
    "pg_stat_replication",
    "tm_tables",
    "tm_columns",
    "tm_indexes",
    "tm_constraints",
    "tm_users",
];

/// Whether `name` is a system view.
pub fn is_view(name: &str) -> bool {
    VIEW_NAMES.contains(&name)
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

/// Size on disk of `rel`, or NULL if it cannot be read (a file another
/// transaction is creating or the writer dropped).
fn size_bytes(cat: &Catalog, rel: crate::storage::backend::RelFileId) -> Value {
    cat.pool().nblocks(rel).map_or(Value::Null, |n| {
        Value::Int8(i64::from(n) * i64::try_from(PAGE_SIZE).unwrap_or(i64::MAX))
    })
}

/// Column names of `table` at 1-based positions, joined with ", ".
fn column_list(table: &RelationInfo, positions: &[u16]) -> String {
    positions
        .iter()
        .map(|&p| {
            table
                .columns
                .get(usize::from(p).wrapping_sub(1))
                .map_or("?", |c| c.name.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// tm_tables: every table, system tables included (`system`).
fn tm_tables(cat: &Catalog, txn: &mut Transaction) -> Result<ViewRows> {
    use DataType::{Bool, Int4, Int8, Text};
    let columns = vec![
        ("table_oid", Int8),
        ("table_name", Text),
        ("system", Bool),
        ("column_count", Int4),
        ("size_bytes", Int8),
    ];
    let rows = cat
        .tables(txn)?
        .into_iter()
        .map(|t| {
            vec![
                Value::Int8(i64::from(t.oid)),
                text(&t.name),
                Value::Bool(t.oid < FIRST_OID),
                Value::Int4(i32::try_from(t.columns.len()).unwrap_or(i32::MAX)),
                size_bytes(cat, t.rel),
            ]
        })
        .collect();
    Ok(ViewRows { columns, rows })
}

/// tm_columns: the columns of every table, in table and position order.
fn tm_columns(cat: &Catalog, txn: &mut Transaction) -> Result<ViewRows> {
    use DataType::{Bool, Int4, Text};
    let columns = vec![
        ("table_name", Text),
        ("position", Int4),
        ("column_name", Text),
        ("data_type", Text),
        ("not_null", Bool),
        ("default_value", Text),
    ];
    let mut rows = Vec::new();
    for t in cat.tables(txn)? {
        rows.extend(column_rows(&t).into_iter().map(|(pos, mut r)| {
            r.insert(0, Value::Int4(pos));
            r.insert(0, text(&t.name));
            r
        }));
    }
    Ok(ViewRows { columns, rows })
}

/// (position, [column_name, data_type, not_null, default_value]) of each
/// column of `t` (tm_columns and DESCRIBE).
pub fn column_rows(t: &RelationInfo) -> Vec<(i32, Vec<Value>)> {
    t.columns
        .iter()
        .zip(1..)
        .map(|(c, pos)| {
            (
                pos,
                vec![
                    text(&c.name),
                    text(&c.ty.to_string()),
                    Value::Bool(c.not_null),
                    c.default.as_deref().map_or(Value::Null, text),
                ],
            )
        })
        .collect()
}

/// tm_indexes: every index with its table and key columns.
fn tm_indexes(cat: &Catalog, txn: &mut Transaction) -> Result<ViewRows> {
    use DataType::{Bool, Int8, Text};
    let columns = vec![
        ("index_oid", Int8),
        ("index_name", Text),
        ("table_name", Text),
        ("columns", Text),
        ("is_unique", Bool),
        ("is_primary", Bool),
        ("size_bytes", Int8),
    ];
    let mut rows = Vec::new();
    for t in cat.tables(txn)? {
        for i in cat.indexes_of(txn, t.oid)? {
            rows.push(vec![
                Value::Int8(i64::from(i.oid)),
                text(&i.name),
                text(&t.name),
                text(&column_list(&t, &i.columns)),
                Value::Bool(i.unique),
                Value::Bool(i.primary),
                size_bytes(cat, i.rel),
            ]);
        }
    }
    rows.sort_by_key(|r| match r[0] {
        Value::Int8(o) => o,
        _ => 0,
    });
    Ok(ViewRows { columns, rows })
}

fn action_sql(a: FkAction) -> &'static str {
    match a {
        FkAction::NoAction => "NO ACTION",
        FkAction::Restrict => "RESTRICT",
        FkAction::Cascade => "CASCADE",
        FkAction::SetNull => "SET NULL",
        FkAction::SetDefault => "SET DEFAULT",
    }
}

/// tm_constraints: every table constraint with its definition as SQL
/// (the form CREATE TABLE ... CONSTRAINT name <definition> takes).
/// NOT NULL is a column property (tm_columns.not_null), as in
/// PostgreSQL before 18.
fn tm_constraints(cat: &Catalog, txn: &mut Transaction) -> Result<ViewRows> {
    use DataType::Text;
    let columns = vec![
        ("constraint_name", Text),
        ("table_name", Text),
        ("constraint_type", Text),
        ("columns", Text),
        ("definition", Text),
    ];
    let mut rows = Vec::new();
    for t in cat.tables(txn)? {
        let mut cons = cat.constraints_of(txn, t.oid)?;
        cons.sort_by(|a, b| a.name.cmp(&b.name));
        for c in cons {
            let (kind, def) = constraint_def(cat, txn, &t, &c)?;
            let cols = if c.columns.is_empty() {
                Value::Null
            } else {
                text(&column_list(&t, &c.columns))
            };
            rows.push(vec![
                text(&c.name),
                text(&t.name),
                text(kind),
                cols,
                text(&def),
            ]);
        }
    }
    Ok(ViewRows { columns, rows })
}

fn constraint_def(
    cat: &Catalog,
    txn: &mut Transaction,
    t: &RelationInfo,
    c: &ConstraintInfo,
) -> Result<(&'static str, String)> {
    let cols = column_list(t, &c.columns);
    if let Some(f) = &c.foreign {
        let (parent, parent_cols) = match cat.lookup_oid(txn, f.parent)? {
            Some(p) => {
                let cols = column_list(&p, &f.parent_columns);
                (p.name, cols)
            }
            None => (format!("<oid {}>", f.parent), String::new()),
        };
        let mut def = format!("FOREIGN KEY ({cols}) REFERENCES {parent}({parent_cols})");
        if f.on_update != FkAction::NoAction {
            def.push_str(" ON UPDATE ");
            def.push_str(action_sql(f.on_update));
        }
        if f.on_delete != FkAction::NoAction {
            def.push_str(" ON DELETE ");
            def.push_str(action_sql(f.on_delete));
        }
        return Ok(("FOREIGN KEY", def));
    }
    if let Some(check) = &c.check {
        return Ok(("CHECK", format!("CHECK ({check})")));
    }
    if c.primary {
        return Ok(("PRIMARY KEY", format!("PRIMARY KEY ({cols})")));
    }
    Ok(("UNIQUE", format!("UNIQUE ({cols})")))
}

/// tm_users: every user without the password verifier (sys_user, which
/// holds it, stays superuser-only; as PostgreSQL's pg_roles over
/// pg_authid).
fn tm_users(cat: &Catalog, txn: &mut Transaction) -> Result<ViewRows> {
    use DataType::{Bool, Int8, Text};
    let columns = vec![
        ("user_oid", Int8),
        ("user_name", Text),
        ("superuser", Bool),
        ("can_login", Bool),
        ("has_password", Bool),
    ];
    let rows = cat
        .users(txn)?
        .into_iter()
        .map(|u| {
            vec![
                Value::Int8(i64::from(u.oid)),
                text(&u.name),
                Value::Bool(u.superuser),
                Value::Bool(u.can_login),
                Value::Bool(u.password.is_some()),
            ]
        })
        .collect();
    Ok(ViewRows { columns, rows })
}
