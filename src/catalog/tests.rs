use super::*;
use crate::buffer::SingleModeFlush;
use crate::lock::{LockManager, WaitPolicy};
use crate::storage::backend::FenceToken;
use crate::storage::mem::MemBackend;
use crate::txn::Isolation;
use std::ops::Bound;

const FENCE: FenceToken = FenceToken::new(1);

pub(super) fn cfg() -> WalConfig {
    WalConfig {
        timeline: 1,
        segment_size: 256 * 1024,
    }
}

pub(super) struct Env {
    pub mem: Arc<MemBackend>,
    pub cat: Catalog,
    pub locks: Arc<LockManager>,
}

impl Env {
    pub fn begin(&self) -> Transaction {
        let tm = self.cat.txn_manager().clone();
        Transaction::begin(
            tm,
            self.locks.clone(),
            Isolation::ReadCommitted,
            WaitPolicy {
                lock_timeout: Some(std::time::Duration::from_secs(10)),
                deadlock_timeout: std::time::Duration::from_millis(100),
            },
        )
    }
}

pub(super) fn start(mem: &Arc<MemBackend>) -> Env {
    let engine = Arc::new(
        Engine::start(
            mem.clone(),
            Arc::new(SingleModeFlush::new(FENCE)),
            cfg(),
            64,
        )
        .unwrap(),
    );
    Env {
        mem: mem.clone(),
        cat: Catalog::open(engine).unwrap(),
        locks: Arc::new(LockManager::new()),
    }
}

pub(super) fn fresh() -> Env {
    let mem = Arc::new(MemBackend::default());
    initdb(mem.clone(), Arc::new(SingleModeFlush::new(FENCE)), cfg()).unwrap();
    start(&mem)
}

#[test]
fn bootstrap_describes_the_catalogs() {
    let e = fresh();
    let mut t = e.begin();
    let class = e.cat.lookup_relation(&mut t, "sys_class").unwrap().unwrap();
    assert_eq!(class.oid, SYS_CLASS.0);
    assert_eq!(class.kind, RelKind::Table);
    let names: Vec<&str> = class.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        ["oid", "relname", "relkind", "relfilenode", "relnatts"]
    );
    assert_eq!(class.desc(), class_desc());

    let attr = e.cat.lookup_oid(&mut t, SYS_ATTRIBUTE.0).unwrap().unwrap();
    assert_eq!(attr.name, "sys_attribute");
    assert_eq!(attr.desc(), attribute_desc());

    let idx = e
        .cat
        .lookup_relation(&mut t, "sys_class_relname_index")
        .unwrap()
        .unwrap();
    assert_eq!(idx.kind, RelKind::Index);
    assert!(idx.columns.is_empty());

    let class_indexes = e.cat.indexes_of(&mut t, SYS_CLASS.0).unwrap();
    assert_eq!(class_indexes.len(), 2);
    assert_eq!(class_indexes[0].rel, SYS_CLASS_OID_INDEX);
    assert_eq!(class_indexes[1].columns, vec![2]);
    assert!(class_indexes.iter().all(|i| i.unique));

    assert!(e.cat.lookup_relation(&mut t, "nope").unwrap().is_none());
}

#[test]
fn catalogs_survive_restart() {
    let e = fresh();
    let mem = e.mem.clone();
    drop(e);
    let e = start(&mem);
    let mut t = e.begin();
    assert!(
        e.cat
            .lookup_relation(&mut t, "sys_index")
            .unwrap()
            .is_some()
    );
}

fn cols() -> Vec<Column> {
    vec![
        Column {
            name: "id".into(),
            ty: DataType::Int4,
            not_null: true,
            default: None,
        },
        Column {
            name: "name".into(),
            ty: DataType::Varchar(Some(10)),
            not_null: false,
            default: None,
        },
    ]
}

fn file_exists(e: &Env, rel: RelFileId) -> bool {
    use crate::storage::backend::FileKey;
    e.mem.file_len(FileKey::Relation(rel)).is_ok()
}

#[test]
fn create_table_is_transactional() {
    let e = fresh();
    let mut t1 = e.begin();
    let info = e.cat.create_table(&mut t1, "t", &cols()).unwrap();
    assert!(info.oid >= crate::wal::recovery::FIRST_OID);
    assert_eq!(e.cat.lookup_relation(&mut t1, "t").unwrap().unwrap(), info);
    let mut t2 = e.begin();
    assert!(e.cat.lookup_relation(&mut t2, "t").unwrap().is_none());
    t1.commit().unwrap();
    t2.statement_snapshot();
    let seen = e.cat.lookup_relation(&mut t2, "t").unwrap().unwrap();
    assert_eq!(seen.columns, cols());
    assert!(file_exists(&e, info.rel));
}

#[test]
fn rolled_back_create_disappears() {
    let e = fresh();
    let mut t = e.begin();
    let info = e.cat.create_table(&mut t, "gone", &cols()).unwrap();
    t.abort().unwrap();
    let mut r = e.begin();
    assert!(e.cat.lookup_relation(&mut r, "gone").unwrap().is_none());
    assert!(!file_exists(&e, info.rel));
}

#[test]
fn duplicate_name_is_rejected() {
    let e = fresh();
    let mut t = e.begin();
    e.cat.create_table(&mut t, "a", &cols()).unwrap();
    t.commit().unwrap();
    let mut t = e.begin();
    assert!(matches!(
        e.cat.create_table(&mut t, "a", &cols()),
        Err(CatalogError::DuplicateRelation(n)) if n == "a"
    ));
    t.abort().unwrap();
    let mut t = e.begin();
    assert!(matches!(
        e.cat.create_table(&mut t, "sys_class", &cols()),
        Err(CatalogError::DuplicateRelation(_))
    ));
}

#[test]
fn concurrent_create_waits_for_the_other_transaction() {
    for first_commits in [true, false] {
        let e = fresh();
        let mut t1 = e.begin();
        e.cat.create_table(&mut t1, "x", &cols()).unwrap();
        let r = std::thread::scope(|s| {
            let h = s.spawn(|| {
                let mut t2 = e.begin();
                let r = e.cat.create_table(&mut t2, "x", &cols()).map(|_| ());
                match &r {
                    Ok(()) => t2.commit().unwrap(),
                    Err(_) => t2.abort().unwrap(),
                }
                r
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            if first_commits {
                t1.commit().unwrap();
            } else {
                t1.abort().unwrap();
            }
            h.join().unwrap()
        });
        if first_commits {
            assert!(matches!(r, Err(CatalogError::DuplicateRelation(_))));
        } else {
            assert!(r.is_ok(), "{r:?}");
        }
        let mut t = e.begin();
        assert!(e.cat.lookup_relation(&mut t, "x").unwrap().is_some());
    }
}

#[test]
fn drop_table_is_transactional() {
    let e = fresh();
    let mut t = e.begin();
    let info = e.cat.create_table(&mut t, "d", &cols()).unwrap();
    t.commit().unwrap();

    let mut t = e.begin();
    e.cat.drop_table(&mut t, "d").unwrap();
    assert!(e.cat.lookup_relation(&mut t, "d").unwrap().is_none());
    t.abort().unwrap();
    let mut r = e.begin();
    assert!(
        e.cat.lookup_relation(&mut r, "d").unwrap().is_some(),
        "drop rolled back"
    );
    assert!(file_exists(&e, info.rel));
    drop(r);

    let mut t = e.begin();
    e.cat.drop_table(&mut t, "d").unwrap();
    t.commit().unwrap();
    assert!(!file_exists(&e, info.rel));
    let mut r = e.begin();
    assert!(e.cat.lookup_relation(&mut r, "d").unwrap().is_none());
    assert!(matches!(
        e.cat.drop_table(&mut r, "d"),
        Err(CatalogError::UndefinedRelation(_))
    ));
    drop(r);

    // The name can be reused.
    let mut t = e.begin();
    let again = e.cat.create_table(&mut t, "d", &cols()).unwrap();
    assert_ne!(again.oid, info.oid);
    t.commit().unwrap();
}

#[test]
fn drop_waits_for_readers() {
    let e = fresh();
    let mut t = e.begin();
    let info = e.cat.create_table(&mut t, "busy", &cols()).unwrap();
    t.commit().unwrap();
    let reader = e.begin();
    reader
        .lock_relation(RelFileId(info.oid), LockMode::AccessShare)
        .unwrap();
    let dropped = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut t = e.begin();
            e.cat.drop_table(&mut t, "busy").unwrap();
            t.commit().unwrap();
            dropped.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !dropped.load(std::sync::atomic::Ordering::SeqCst),
            "blocked by the reader"
        );
        reader.commit().unwrap();
    });
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn ddl_after_crash() {
    let e = fresh();
    let mut t = e.begin();
    e.cat.create_table(&mut t, "kept", &cols()).unwrap();
    t.commit().unwrap();
    let mut open = e.begin();
    e.cat.create_table(&mut open, "lost", &cols()).unwrap();
    let mem = e.mem.clone();
    std::mem::forget(open); // crash with the CREATE uncommitted
    drop(e);
    let e = start(&mem);
    let mut r = e.begin();
    assert!(e.cat.lookup_relation(&mut r, "kept").unwrap().is_some());
    assert!(e.cat.lookup_relation(&mut r, "lost").unwrap().is_none());
    // The name is free again (the crashed creator counts as aborted).
    drop(r);
    let mut t = e.begin();
    e.cat.create_table(&mut t, "lost", &cols()).unwrap();
    t.commit().unwrap();
}

fn people() -> Vec<Column> {
    vec![
        Column {
            name: "id".into(),
            ty: DataType::Int4,
            not_null: true,
            default: None,
        },
        Column {
            name: "email".into(),
            ty: DataType::Text,
            not_null: false,
            default: None,
        },
    ]
}

/// Inserts a row into `table` and its indexes.
fn put(
    e: &Env,
    t: &mut Transaction,
    table: &RelationInfo,
    id: i32,
    email: Option<&str>,
) -> Result<Tid> {
    let xid = t.write_xid()?;
    let row = vec![
        Value::Int4(id),
        email.map_or(Value::Null, |s| Value::Text(s.into())),
    ];
    let tuple = form_tuple(&table.desc(), &row, xid, t.command_id())?;
    let heap = HeapFile::open(table.rel, e.cat.pool().clone())?;
    let tid = heap.insert(&tuple)?;
    e.cat.insert_index_entries(t, table, &row, tid)?;
    Ok(tid)
}

fn index_entries(e: &Env, idx: &IndexInfo) -> usize {
    BTree::open(idx.rel, e.cat.pool().clone())
        .unwrap()
        .scan(Bound::Unbounded, Bound::Unbounded)
        .unwrap()
        .count()
}

#[test]
fn create_index_indexes_existing_rows() {
    let e = fresh();
    let mut t = e.begin();
    let tab = e.cat.create_table(&mut t, "people", &people()).unwrap();
    for i in 0..300 {
        put(&e, &mut t, &tab, i, Some(&format!("u{i}@x"))).unwrap();
    }
    t.commit().unwrap();
    let mut t = e.begin();
    let idx = e
        .cat
        .create_index(&mut t, "people_email", "people", &["email"], false)
        .unwrap();
    t.commit().unwrap();
    assert_eq!(index_entries(&e, &idx), 300);
    let mut r = e.begin();
    let found = e.cat.indexes_of(&mut r, tab.oid).unwrap();
    assert_eq!(found, vec![idx]);
    assert!(matches!(
        e.cat
            .create_index(&mut r, "bad", "people", &["nope"], false),
        Err(CatalogError::UndefinedColumn(_))
    ));
}

#[test]
fn unique_indexes_reject_duplicates() {
    let e = fresh();
    let mut t = e.begin();
    let tab = e.cat.create_table(&mut t, "people", &people()).unwrap();
    put(&e, &mut t, &tab, 1, Some("a@x")).unwrap();
    put(&e, &mut t, &tab, 2, Some("a@x")).unwrap();
    t.commit().unwrap();

    // Building over duplicate data fails, and leaves nothing behind.
    let mut t = e.begin();
    assert!(matches!(
        e.cat.create_index(&mut t, "people_email_key", "people", &["email"], true),
        Err(CatalogError::UniqueViolation(n)) if n == "people_email_key"
    ));
    t.abort().unwrap();
    let mut r = e.begin();
    assert!(
        e.cat
            .lookup_relation(&mut r, "people_email_key")
            .unwrap()
            .is_none()
    );
    drop(r);

    let mut t = e.begin();
    let idx = e
        .cat
        .create_index(&mut t, "people_id_key", "people", &["id"], true)
        .unwrap();
    t.commit().unwrap();

    let mut t = e.begin();
    let dup = put(&e, &mut t, &tab, 1, Some("b@x"));
    assert!(matches!(dup, Err(CatalogError::UniqueViolation(n)) if n == "people_id_key"));
    t.abort().unwrap();

    // NULLs never conflict; a deleted (committed) row frees its key.
    let mut t = e.begin();
    let heap = HeapFile::open(tab.rel, e.cat.pool().clone()).unwrap();
    let mut snap_t = e.begin();
    let me = Me {
        xid: None,
        cid: snap_t.command_id(),
    };
    let snap = snap_t.snapshot();
    let first = heap
        .scan_mvcc(snap, me, snap_t.tm())
        .unwrap()
        .map(|r| r.unwrap())
        .find(|(_, row)| deform_tuple(&tab.desc(), row).unwrap()[0] == Value::Int4(1))
        .unwrap()
        .0;
    drop(snap_t);
    heap.delete_mvcc(first, &mut t).unwrap();
    t.commit().unwrap();
    let mut t = e.begin();
    put(&e, &mut t, &tab, 1, None).unwrap();
    t.commit().unwrap();
    assert_eq!(
        index_entries(&e, &idx),
        3,
        "old dead entry stays until vacuum"
    );
}

#[test]
fn drop_table_drops_its_indexes_and_drop_index_works() {
    let e = fresh();
    let mut t = e.begin();
    let tab = e.cat.create_table(&mut t, "people", &people()).unwrap();
    let i1 = e
        .cat
        .create_index(&mut t, "p_id", "people", &["id"], true)
        .unwrap();
    let i2 = e
        .cat
        .create_index(&mut t, "p_email", "people", &["email"], false)
        .unwrap();
    t.commit().unwrap();

    let mut t = e.begin();
    e.cat.drop_index(&mut t, "p_email").unwrap();
    t.commit().unwrap();
    assert!(!file_exists(&e, i2.rel));
    let mut r = e.begin();
    assert_eq!(e.cat.indexes_of(&mut r, tab.oid).unwrap(), vec![i1.clone()]);
    drop(r);

    let mut t = e.begin();
    e.cat.drop_table(&mut t, "people").unwrap();
    t.commit().unwrap();
    assert!(!file_exists(&e, tab.rel) && !file_exists(&e, i1.rel));
    let mut r = e.begin();
    assert!(e.cat.lookup_relation(&mut r, "p_id").unwrap().is_none());
}

#[test]
fn create_index_waits_for_writers() {
    let e = fresh();
    let mut t = e.begin();
    let tab = e.cat.create_table(&mut t, "w", &people()).unwrap();
    t.commit().unwrap();
    let mut writer = e.begin();
    writer
        .lock_relation(RelFileId(tab.oid), LockMode::RowExclusive)
        .unwrap();
    put(&e, &mut writer, &tab, 7, Some("w@x")).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    let idx = std::thread::scope(|s| {
        let h = s.spawn(|| {
            let mut t = e.begin();
            let idx = e
                .cat
                .create_index(&mut t, "w_id", "w", &["id"], true)
                .unwrap();
            t.commit().unwrap();
            done.store(true, std::sync::atomic::Ordering::SeqCst);
            idx
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!done.load(std::sync::atomic::Ordering::SeqCst));
        writer.commit().unwrap();
        h.join().unwrap()
    });
    assert_eq!(index_entries(&e, &idx), 1, "the committed row is indexed");
}

#[test]
fn constraints_are_stored_and_enforced_by_indexes() {
    let e = fresh();
    let mut t = e.begin();
    let mut cols = vec![
        Column::new("id", DataType::Int4),
        Column::new("code", DataType::Text),
        Column::new("qty", DataType::Int4),
    ];
    cols[2].default = Some("1 + 1".to_owned());
    let cons = [
        NewConstraint {
            name: "t_pkey".into(),
            kind: ConstraintKind::PrimaryKey(vec!["id".into()]),
        },
        NewConstraint {
            name: "t_code_key".into(),
            kind: ConstraintKind::Unique(vec!["code".into(), "qty".into()]),
        },
        NewConstraint {
            name: "t_qty_check".into(),
            kind: ConstraintKind::Check("qty > 0".into()),
        },
    ];
    let info = e.cat.create_table_with(&mut t, "t", &cols, &cons).unwrap();
    assert!(info.columns[0].not_null, "primary key columns are NOT NULL");
    t.commit().unwrap();

    let mut t = e.begin();
    let info = e.cat.lookup_relation(&mut t, "t").unwrap().unwrap();
    assert!(info.columns[0].not_null);
    assert_eq!(info.columns[2].default.as_deref(), Some("1 + 1"));
    let cs = e.cat.constraints_of(&mut t, info.oid).unwrap();
    let idx = e.cat.indexes_of(&mut t, info.oid).unwrap();
    assert_eq!(cs.len(), 3);
    assert_eq!(idx.len(), 2);
    assert!(cs[0].primary && cs[0].index == Some(idx[0].oid) && cs[0].columns == [1]);
    assert!(idx[0].primary && idx[0].unique && idx[0].name == "t_pkey");
    assert_eq!((cs[1].columns.clone(), cs[1].primary), (vec![2, 3], false));
    assert_eq!(cs[2].check.as_deref(), Some("qty > 0"));
    assert!(matches!(
        e.cat.drop_index(&mut t, "t_pkey"),
        Err(CatalogError::IndexRequiredByConstraint { .. })
    ));
    drop(t);

    // Definition errors.
    let mut t = e.begin();
    let pk = |c: &str| NewConstraint {
        name: format!("{c}_pk"),
        kind: ConstraintKind::PrimaryKey(vec![c.into()]),
    };
    assert!(matches!(
        e.cat
            .create_table_with(&mut t, "u", &cols, &[pk("id"), pk("code")]),
        Err(CatalogError::MultiplePrimaryKeys(_))
    ));
    assert!(matches!(
        e.cat.create_table_with(&mut t, "u", &cols, &[pk("nope")]),
        Err(CatalogError::KeyColumnMissing(_))
    ));
    assert!(matches!(
        e.cat
            .create_table_with(&mut t, "u", &cols, &[pk("id"), pk("id")]),
        Err(CatalogError::DuplicateConstraint { .. })
    ));
    drop(t);

    // Dropping the table removes its constraints.
    let mut t = e.begin();
    e.cat.drop_table(&mut t, "t").unwrap();
    assert!(e.cat.constraints_of(&mut t, info.oid).unwrap().is_empty());
    t.commit().unwrap();
    assert_eq!(
        e.cat
            .choose_relation_name(&mut e.begin(), "t_pkey")
            .unwrap(),
        "t_pkey"
    );
}

#[test]
fn foreign_keys_resolve_the_referenced_unique_index() {
    let e = fresh();
    let mut t = e.begin();
    let pcols = vec![
        Column::new("a", DataType::Int4),
        Column::new("b", DataType::Text),
        Column::new("c", DataType::Int8),
    ];
    let unique = |n: &str, cols: &[&str]| NewConstraint {
        name: n.into(),
        kind: ConstraintKind::Unique(cols.iter().map(|c| c.to_string()).collect()),
    };
    let pk = NewConstraint {
        name: "p_pkey".into(),
        kind: ConstraintKind::PrimaryKey(vec!["c".into()]),
    };
    let p = e
        .cat
        .create_table_with(&mut t, "p", &pcols, &[pk, unique("p_ab", &["a", "b"])])
        .unwrap();
    let fk = |name: &str, cols: &[&str], pc: Option<&[&str]>| NewConstraint {
        name: name.into(),
        kind: ConstraintKind::ForeignKey {
            columns: cols.iter().map(|c| c.to_string()).collect(),
            parent: "p".into(),
            parent_columns: pc.map(|v| v.iter().map(|c| c.to_string()).collect()),
            on_delete: FkAction::Cascade,
            on_update: FkAction::Restrict,
        },
    };
    let ccols = vec![
        Column::new("x", DataType::Text),
        Column::new("y", DataType::Int8),
        Column::new("z", DataType::Int4),
    ];
    // References (b, a) in the order of index p_ab (a, b).
    let c = e
        .cat
        .create_table_with(
            &mut t,
            "c",
            &ccols,
            &[
                fk("c_pk_fk", &["y"], None),
                fk("c_ab_fk", &["x", "z"], Some(&["b", "a"])),
            ],
        )
        .unwrap();
    let cs = e.cat.constraints_of(&mut t, c.oid).unwrap();
    let pidx = e.cat.indexes_of(&mut t, p.oid).unwrap();
    assert_eq!(cs[0].columns, [2]);
    assert_eq!(cs[0].index, Some(pidx[0].oid));
    assert_eq!(cs[1].columns, [3, 1], "child columns in index order");
    let f = cs[1].foreign.clone().unwrap();
    assert_eq!((f.parent, f.parent_columns.clone()), (p.oid, vec![1, 2]));
    assert_eq!(
        (f.on_delete, f.on_update),
        (FkAction::Cascade, FkAction::Restrict)
    );
    assert_eq!(e.cat.referencing(&mut t, p.oid).unwrap().len(), 2);

    t.commit().unwrap();

    // Errors (each aborts its transaction).
    let bad = |cons: &[NewConstraint]| {
        let mut t = e.begin();
        e.cat
            .create_table_with(&mut t, "bad", &ccols, cons)
            .unwrap_err()
    };
    assert!(matches!(
        bad(&[fk("f", &["z"], Some(&["a"]))]),
        CatalogError::InvalidForeignKey(_)
    ));
    assert!(matches!(
        bad(&[fk("f", &["z", "y"], None)]),
        CatalogError::InvalidForeignKey(_)
    ));
    assert!(matches!(
        bad(&[fk("f", &["x"], None)]),
        CatalogError::ForeignKeyTypes { .. }
    ));

    // The parent cannot be dropped while referenced; its index neither.
    let mut t = e.begin();
    assert!(matches!(
        e.cat.drop_table(&mut t, "p"),
        Err(CatalogError::DependentObjects { .. })
    ));
    drop(t);
    let mut t = e.begin();
    assert!(matches!(
        e.cat.drop_index(&mut t, "p_ab"),
        Err(CatalogError::IndexRequiredByConstraint { .. })
    ));
    drop(t);
    let mut t = e.begin();
    e.cat.drop_table(&mut t, "c").unwrap();
    e.cat.drop_table(&mut t, "p").unwrap();
    t.commit().unwrap();

    // A table may reference itself.
    let mut t = e.begin();
    let cols = vec![
        Column::new("id", DataType::Int4),
        Column::new("up", DataType::Int4),
    ];
    let me = NewConstraint {
        name: "s_up_fkey".into(),
        kind: ConstraintKind::ForeignKey {
            columns: vec!["up".into()],
            parent: "s".into(),
            parent_columns: None,
            on_delete: FkAction::NoAction,
            on_update: FkAction::NoAction,
        },
    };
    let pk = NewConstraint {
        name: "s_pkey".into(),
        kind: ConstraintKind::PrimaryKey(vec!["id".into()]),
    };
    let s = e
        .cat
        .create_table_with(&mut t, "s", &cols, &[pk, me])
        .unwrap();
    assert_eq!(e.cat.referencing(&mut t, s.oid).unwrap().len(), 1);
    e.cat.drop_table(&mut t, "s").unwrap();
    t.commit().unwrap();
}

fn user(name: &str) -> UserInfo {
    UserInfo {
        oid: 0,
        name: name.to_owned(),
        superuser: false,
        can_login: true,
        password: Some("SCRAM-SHA-256$4096:c2FsdA==$AAAA:BBBB".to_owned()),
    }
}

#[test]
fn bootstrap_user_is_a_superuser() {
    let e = fresh();
    let mut t = e.begin();
    let u = e.cat.lookup_user(&mut t, "tidemark").unwrap().unwrap();
    assert_eq!(u.oid, BOOTSTRAP_USER_OID);
    assert!(u.superuser && u.can_login);
    assert_eq!(u.password, None);
    assert!(e.cat.lookup_user(&mut t, "nobody").unwrap().is_none());
    let rel = e.cat.lookup_relation(&mut t, "sys_user").unwrap().unwrap();
    assert_eq!(rel.desc(), user_desc());

    // A named bootstrap user with a password.
    let mem = Arc::new(MemBackend::default());
    let boot = BootstrapUser {
        name: "admin".to_owned(),
        password: Some("v".to_owned()),
    };
    initdb_with(
        mem.clone(),
        Arc::new(SingleModeFlush::new(FENCE)),
        cfg(),
        &boot,
    )
    .unwrap();
    let e = start(&mem);
    let mut t = e.begin();
    let users = e.cat.users(&mut t).unwrap();
    assert_eq!(users.len(), 1);
    assert_eq!(users[0].name, "admin");
    assert_eq!(users[0].password.as_deref(), Some("v"));
}

#[test]
fn users_are_created_altered_and_dropped_transactionally() {
    let e = fresh();
    let mut t = e.begin();
    let oid = e.cat.create_user(&mut t, &user("alice")).unwrap();
    assert!(oid > BOOTSTRAP_USER_OID);
    // Visible to its own transaction only.
    assert!(e.cat.lookup_user(&mut t, "alice").unwrap().is_some());
    let mut other = e.begin();
    assert!(e.cat.lookup_user(&mut other, "alice").unwrap().is_none());
    t.commit().unwrap();

    let mut t = e.begin();
    let change = UserChange {
        superuser: Some(true),
        password: Some(None),
        ..Default::default()
    };
    let u = e.cat.alter_user(&mut t, "alice", &change).unwrap();
    assert!(u.superuser && u.can_login && u.password.is_none() && u.oid == oid);
    // Altering twice in one transaction works on the new row.
    let u = e
        .cat
        .alter_user(
            &mut t,
            "alice",
            &UserChange {
                can_login: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(u.superuser && !u.can_login);
    t.abort().unwrap();
    let mut t = e.begin();
    assert_eq!(
        e.cat.lookup_user(&mut t, "alice").unwrap().unwrap(),
        UserInfo {
            oid,
            ..user("alice")
        }
    );

    assert!(matches!(
        e.cat.create_user(&mut t, &user("alice")),
        Err(CatalogError::DuplicateUser(_))
    ));
    t.abort().unwrap();
    let mut t = e.begin();
    assert!(matches!(
        e.cat.alter_user(&mut t, "bob", &UserChange::default()),
        Err(CatalogError::UndefinedUser(_))
    ));
    assert!(matches!(
        e.cat.drop_user(&mut t, "tidemark"),
        Err(CatalogError::RequiredUser(_))
    ));
    e.cat.drop_user(&mut t, "alice").unwrap();
    assert!(e.cat.lookup_user(&mut t, "alice").unwrap().is_none());
    // The name is free again within the same transaction.
    e.cat.create_user(&mut t, &user("alice")).unwrap();
    t.commit().unwrap();

    // Survives a restart (WAL-logged like any catalog row).
    let mem = e.mem.clone();
    drop(e);
    let e = start(&mem);
    let mut t = e.begin();
    let names: Vec<String> = e
        .cat
        .users(&mut t)
        .unwrap()
        .into_iter()
        .map(|u| u.name)
        .collect();
    assert_eq!(names, ["tidemark", "alice"]);
}

#[test]
fn concurrent_user_changes() {
    // Creating a name another transaction is creating waits for it.
    for first_commits in [true, false] {
        let e = fresh();
        let mut t1 = e.begin();
        e.cat.create_user(&mut t1, &user("x")).unwrap();
        let r = std::thread::scope(|s| {
            let h = s.spawn(|| {
                let mut t2 = e.begin();
                let r = e.cat.create_user(&mut t2, &user("x")).map(|_| ());
                match &r {
                    Ok(()) => t2.commit().unwrap(),
                    Err(_) => t2.abort().unwrap(),
                }
                r
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            if first_commits {
                t1.commit().unwrap();
            } else {
                t1.abort().unwrap();
            }
            h.join().unwrap()
        });
        if first_commits {
            assert!(matches!(r, Err(CatalogError::DuplicateUser(_))), "{r:?}");
        } else {
            assert!(r.is_ok(), "{r:?}");
        }
    }

    // Two transactions altering one user: the second fails once the
    // first commits.
    let e = fresh();
    let mut t1 = e.begin();
    let change = UserChange {
        superuser: Some(true),
        ..Default::default()
    };
    e.cat.alter_user(&mut t1, "tidemark", &change).unwrap();
    let r = std::thread::scope(|s| {
        let h = s.spawn(|| {
            let mut t2 = e.begin();
            let r = e.cat.alter_user(&mut t2, "tidemark", &change).map(|_| ());
            t2.abort().unwrap();
            r
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        t1.commit().unwrap();
        h.join().unwrap()
    });
    assert!(matches!(r, Err(CatalogError::ConcurrentUpdate)), "{r:?}");
}
