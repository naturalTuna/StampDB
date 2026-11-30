//! Base backup into a real directory (O_DIRECT), DESIGN r16.
//!
//! Uses Cargo's target tmpdir rather than /tmp, which may be tmpfs.

use std::fs;
use std::sync::Arc;

use mydb::backup::base::{CONFIG_FILE, LABEL_FILE};
use mydb::backup::{BackupError, BaseBackups};
use mydb::buffer::SingleModeFlush;
use mydb::storage::backend::{FenceToken, FixedFence, RelFileId};
use mydb::storage::local::LocalDirBackend;
use mydb::wal::{Engine, WalConfig, initdb};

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
    let conf = data.join("mydb.conf");
    fs::write(&conf, "port = 5433\n").unwrap();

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
            .file_len(mydb::storage::backend::FileKey::Relation(rel))
            .is_ok()
    );
    r.shutdown().unwrap();
}
