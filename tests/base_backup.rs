//! Base backup into a real directory (O_DIRECT), DESIGN r16.
//!
//! Uses Cargo's target tmpdir rather than /tmp, which may be tmpfs.

use std::fs;
use std::sync::Arc;

use tidemark::backup::base::{ACCESS_FILE, CONFIG_FILE, LABEL_FILE};
use tidemark::backup::{BackupError, BaseBackups};
use tidemark::buffer::SingleModeFlush;
use tidemark::storage::backend::{FenceToken, FixedFence, RelFileId};
use tidemark::storage::local::LocalDirBackend;
use tidemark::wal::{Engine, WalConfig, initdb};

const FENCE: FenceToken = FenceToken::new(1);

fn cfg() -> WalConfig {
    WalConfig {
        timeline: 1,
        segment_size: 64 * 1024,
    }
}

fn start(dir: &std::path::Path) -> Engine {
    let be = Arc::new(LocalDirBackend::open(dir).unwrap());
    Engine::start(be, Arc::new(SingleModeFlush::new(FENCE)), cfg(), 64).unwrap()
}

#[test]
fn backup_directory_is_complete_and_starts() {
    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = t.path().join("data");
    let root = t.path().join("backups");
    fs::create_dir(&data).unwrap();
    fs::create_dir(&root).unwrap();
    initdb(
        Arc::new(LocalDirBackend::open(&data).unwrap()),
        Arc::new(FixedFence(FENCE)),
        cfg(),
    )
    .unwrap();
    let e = start(&data);
    let rel = RelFileId(16384);
    e.create_relation(rel).unwrap();
    let conf = data.join("tidemark.conf");
    fs::write(&conf, "port = 5433\n").unwrap();
    fs::write(data.join(ACCESS_FILE), "all all trust\n").unwrap();

    let backups = BaseBackups::new();
    let info = backups.run(&e, &root, "b1", Some(&conf)).unwrap();
    assert_eq!(info.path, root.join("b1"));
    let label = fs::read_to_string(info.path.join(LABEL_FILE)).unwrap();
    assert!(
        label.contains(&format!("end_lsn: {}", info.wal.end)),
        "{label}"
    );
    assert_eq!(
        fs::read_to_string(info.path.join(CONFIG_FILE)).unwrap(),
        "port = 5433\n"
    );
    assert_eq!(
        fs::read_to_string(info.path.join(ACCESS_FILE)).unwrap(),
        "all all trust\n"
    );
    assert!(matches!(
        backups.run(&e, &root, "b1", None),
        Err(BackupError::Exists(_))
    ));
    assert!(matches!(
        backups.run(&e, &root, "../x", None),
        Err(BackupError::BadLabel(_))
    ));
    // A failed backup leaves nothing behind.
    assert!(matches!(
        backups.run(&e, &root, "b2", Some(&data.join("missing.conf"))),
        Err(BackupError::Io { .. })
    ));
    assert!(!root.join("b2").exists());
    e.shutdown().unwrap();

    // The backup starts on its own, on a new timeline.
    let r = start(&info.path);
    let ri = r.recovery_info().unwrap();
    assert!(ri.stop >= info.wal.end);
    assert_eq!(ri.timeline, 2);
    assert!(
        r.backend()
            .file_len(tidemark::storage::backend::FileKey::Relation(rel))
            .is_ok()
    );
    r.shutdown().unwrap();
}

#[test]
fn sql_base_backup_restores_rows() {
    use std::time::Duration;
    use tidemark::lock::WaitPolicy;
    use tidemark::sql::{Database, DbOptions};

    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = t.path().join("data");
    fs::create_dir(&data).unwrap();
    let backend = || Arc::new(LocalDirBackend::open(&data).unwrap());
    tidemark::catalog::initdb(backend(), Arc::new(SingleModeFlush::new(FENCE)), cfg()).unwrap();
    let open = |dir: &std::path::Path, backups: Option<std::path::PathBuf>| {
        let engine = Arc::new(start(dir));
        let db = Database::open(
            engine.clone(),
            DbOptions {
                policy: WaitPolicy {
                    lock_timeout: Some(Duration::from_secs(10)),
                    deadlock_timeout: Duration::from_millis(100),
                },
                statement_timeout: None,
                max_connections: 10,
                max_key_locks: 1000,
                backup_directory: backups,
                config_file: None,
            },
        )
        .unwrap();
        (engine, db)
    };
    let (engine, db) = open(&data, Some(t.path().join("backups")));
    let mut s = db.session();
    s.execute("CREATE TABLE t (id int PRIMARY KEY, v text)")
        .unwrap();
    s.execute("INSERT INTO t SELECT 1, 'a'").unwrap();
    let r = s
        .execute("SELECT * FROM tidemark_base_backup('nightly')")
        .unwrap();
    let row = &r[0].rows[0];
    assert_eq!(row[0], tidemark::types::Value::Text("nightly".into()));
    let err = s
        .execute("SELECT tidemark_base_backup('nightly')")
        .unwrap_err();
    assert_eq!(err.code, "58P02");
    s.execute("INSERT INTO t SELECT 2, 'b'").unwrap();
    drop(s);
    drop(db);
    engine.shutdown().unwrap();
    drop(engine);

    // The backup has the row from before it, not the one after.
    let (engine, db) = open(&t.path().join("backups/nightly"), None);
    assert_eq!(engine.recovery_info().unwrap().timeline, 2);
    let mut s = db.session();
    let r = s.execute("SELECT id, v FROM t").unwrap();
    assert_eq!(r[0].rows.len(), 1);
    s.execute("INSERT INTO t SELECT 2, 'c'").unwrap();
}

#[test]
fn restore_prepare_checks_and_requests_recovery() {
    use tidemark::backup::restore::{parse_target, prepare};

    let t = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let data = t.path().join("data");
    fs::create_dir(&data).unwrap();
    initdb(
        Arc::new(LocalDirBackend::open(&data).unwrap()),
        Arc::new(FixedFence(FENCE)),
        cfg(),
    )
    .unwrap();
    let e = start(&data);
    let info = BaseBackups::new()
        .run(&e, &t.path().join("bk"), "b1", None)
        .unwrap();
    e.shutdown().unwrap();
    let end = parse_target(None, None, None).unwrap();

    assert!(matches!(
        prepare(&data, &t.path().join("x"), None, end, None),
        Err(BackupError::NotABackup(_))
    ));
    assert!(matches!(
        prepare(
            &info.path,
            &t.path().join("x"),
            Some(&t.path().join("none")),
            end,
            None
        ),
        Err(BackupError::NoArchive(_))
    ));
    assert!(matches!(
        prepare(&info.path, &data, None, end, None),
        Err(BackupError::NotEmpty(_))
    ));

    // An empty existing directory is fine; the request is carried out at
    // the next start and then cleared.
    let dest = t.path().join("r");
    fs::create_dir(&dest).unwrap();
    prepare(&info.path, &dest, Some(&t.path().join("bk")), end, None).unwrap();
    let r = start(&dest);
    assert_eq!(r.recovery_info().unwrap().timeline, 2);
    assert_eq!(r.control_data().recovery, None);
    r.shutdown().unwrap();
    drop(r);
    assert_eq!(start(&dest).recovery_info(), None);
}
