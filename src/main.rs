//! `tidemark`: one binary with subcommands (DESIGN r15).
//!
//! ```text
//! tidemark initdb -D <dir>
//! tidemark server -D <dir> [-c name=value]...
//! tidemark restore -B <backup> -D <dir> [--archive <dir>]
//!              [--target-lsn X/Y | --target-xid N | --target-time 'YYYY-MM-DD HH:MM:SS']
//! ```

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tidemark::backup::Archiver;
use tidemark::buffer::SingleModeFlush;
use tidemark::lock::WaitPolicy;
use tidemark::replication::auth::read_secret_file;
use tidemark::replication::sender::{SenderConfig, WalSenders};
use tidemark::server::config::{CONFIG_FILE, Config, DEFAULT_FILE};
use tidemark::server::log::log;
use tidemark::server::{Server, socket_addrs};
use tidemark::sql::{Autovacuum, Database, DbOptions};
use tidemark::storage::backend::FenceToken;
use tidemark::storage::local::LocalDirBackend;
use tidemark::wal::{ArchiveDir, Background, Engine, StartOptions, WalConfig};

/// The fencing token of a single-mode server (DESIGN: ignored there).
const FENCE: FenceToken = FenceToken::new(1);

const USAGE: &str = "\
usage:
  tidemark initdb -D <dir>                      create a database cluster
  tidemark server -D <dir> [-c name=value]...   run the server
  tidemark restore -B <backup> -D <dir> [--archive <dir>]
       [--target-lsn X/Y | --target-xid N | --target-time 'YYYY-MM-DD HH:MM:SS[.ffffff]']
                                            restore a base backup into a new directory
                                            (point-in-time recovery; times are UTC)
  tidemark --version";

/// Set by SIGINT / SIGTERM.
static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn on_signal(_: libc::c_int) {
    // Only an atomic store: async-signal-safe.
    STOP.store(true, Ordering::SeqCst);
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let r = match args.first().map(String::as_str) {
        Some("initdb") => parse_args(&args[1..]).and_then(|(dir, _)| initdb(&dir)),
        Some("server") => parse_args(&args[1..]).and_then(|(dir, opts)| server(&dir, &opts)),
        Some("restore") => restore(&args[1..]),
        Some("--version" | "-V") => {
            println!("tidemark {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => Err(USAGE.to_owned()),
    };
    match r {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            log("FATAL", None, &e);
            ExitCode::FAILURE
        }
    }
}

/// `-D <dir>` and the `-c` options.
fn parse_args(args: &[String]) -> Result<(PathBuf, Vec<String>), String> {
    let mut dir = None;
    let mut opts = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-D" => dir = it.next().map(PathBuf::from),
            "-c" => opts.push(it.next().ok_or("-c needs name=value")?.clone()),
            other => return Err(format!("unexpected argument \"{other}\"\n{USAGE}")),
        }
    }
    Ok((
        dir.ok_or_else(|| format!("no data directory (-D)\n{USAGE}"))?,
        opts,
    ))
}

/// `tidemark restore`: copies the backup, records the recovery request, runs
/// the recovery, and shuts down cleanly (DESIGN r16).
fn restore(args: &[String]) -> Result<(), String> {
    let mut backup = None;
    let mut dir = None;
    let mut archive = None;
    let (mut lsn, mut xid, mut time) = (None, None, None);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let slot = match a.as_str() {
            "-B" => &mut backup,
            "-D" => &mut dir,
            "--archive" => &mut archive,
            "--target-lsn" => &mut lsn,
            "--target-xid" => &mut xid,
            "--target-time" => &mut time,
            other => return Err(format!("unexpected argument \"{other}\"\n{USAGE}")),
        };
        *slot = Some(
            it.next()
                .ok_or_else(|| format!("{a} needs a value"))?
                .clone(),
        );
    }
    let backup = backup.ok_or_else(|| format!("no backup directory (-B)\n{USAGE}"))?;
    let dir = PathBuf::from(dir.ok_or_else(|| format!("no data directory (-D)\n{USAGE}"))?);
    let target =
        tidemark::backup::restore::parse_target(lsn.as_deref(), xid.as_deref(), time.as_deref())?;
    tidemark::backup::restore::prepare(
        Path::new(&backup),
        &dir,
        archive.as_deref().map(Path::new),
        target,
    )
    .map_err(|e| e.to_string())?;
    log(
        "LOG",
        None,
        &format!("backup copied into {}, starting recovery", dir.display()),
    );
    let cfg = load_config(&dir, &[])?;
    let backend = Arc::new(LocalDirBackend::open(&dir).map_err(|e| e.to_string())?);
    let engine = Engine::start(
        backend,
        Arc::new(SingleModeFlush::new(FENCE)),
        WalConfig::default(),
        cfg.shared_buffers,
    )
    .map_err(|e| {
        format!(
            "recovery failed: {e}\n(the request stays in the control file: fix the cause and run \
             tidemark server -D {}, or restore again into a new directory)",
            dir.display()
        )
    })?;
    engine.shutdown().map_err(|e| e.to_string())?;
    match engine.recovery_info() {
        Some(info) => println!(
            "restore complete: recovery stopped at {}, the cluster continues on timeline {}",
            info.stop, info.timeline
        ),
        None => println!("restore complete"),
    }
    Ok(())
}

fn initdb(dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("could not create {}: {e}", dir.display()))?;
    let empty = std::fs::read_dir(dir)
        .map_err(|e| format!("could not read {}: {e}", dir.display()))?
        .next()
        .is_none();
    if !empty {
        return Err(format!(
            "directory {} exists but is not empty",
            dir.display()
        ));
    }
    let backend = Arc::new(LocalDirBackend::open(dir).map_err(|e| e.to_string())?);
    tidemark::catalog::initdb(
        backend,
        Arc::new(SingleModeFlush::new(FENCE)),
        WalConfig::default(),
    )
    .map_err(|e| e.to_string())?;
    std::fs::write(dir.join(CONFIG_FILE), DEFAULT_FILE)
        .map_err(|e| format!("could not write {CONFIG_FILE}: {e}"))?;
    println!("database cluster created in {}", dir.display());
    Ok(())
}

fn load_config(dir: &Path, opts: &[String]) -> Result<Config, String> {
    let mut cfg = Config::default();
    let path = dir.join(CONFIG_FILE);
    if path.exists() {
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("could not read {}: {e}", path.display()))?;
        cfg.apply_file(&text)
            .map_err(|e| format!("{}: {e}", path.display()))?;
    }
    for o in opts {
        cfg.apply_option(o).map_err(|e| e.to_string())?;
    }
    cfg.validate().map_err(|e| e.to_string())?;
    Ok(cfg)
}

fn server(dir: &Path, opts: &[String]) -> Result<(), String> {
    let cfg = load_config(dir, opts)?;
    let backend = Arc::new(LocalDirBackend::open(dir).map_err(|e| e.to_string())?);
    log("LOG", None, "starting (recovering from WAL if needed)");
    // Relative paths in the settings are under the data directory.
    let archive = match &cfg.archive_dir {
        Some(d) if cfg.archive_mode => Some(
            ArchiveDir::open(dir.join(d))
                .map_err(|e| format!("archive directory {}: {e}", dir.join(d).display()))?,
        ),
        _ => None,
    };
    let engine = Arc::new(
        Engine::start_with(
            backend,
            Arc::new(SingleModeFlush::new(FENCE)),
            WalConfig::default(),
            cfg.shared_buffers,
            StartOptions {
                keep_wal: archive.is_some(),
            },
        )
        .map_err(|e| e.to_string())?,
    );
    if let Some(info) = engine.recovery_info() {
        log(
            "LOG",
            None,
            &format!(
                "archive recovery complete: stopped at {}, new timeline {}",
                info.stop, info.timeline
            ),
        );
    }
    let background = Background::start(&engine, cfg.background)
        .map_err(|e| format!("background threads: {e}"))?;
    let archiver = match archive {
        Some(a) => Some(
            Archiver::start(&engine, a, cfg.archive_timeout)
                .map_err(|e| format!("archiver: {e}"))?,
        ),
        None => None,
    };
    let config_file = dir.join(CONFIG_FILE);
    let db = Database::open(
        engine.clone(),
        DbOptions {
            policy: WaitPolicy {
                lock_timeout: cfg.lock_timeout,
                deadlock_timeout: cfg.deadlock_timeout,
            },
            max_connections: cfg.max_connections,
            max_key_locks: cfg.max_key_locks,
            backup_directory: cfg.backup_directory.as_ref().map(|d| dir.join(d)),
            config_file: config_file.exists().then_some(config_file),
        },
    )
    .map_err(|e| e.to_string())?;
    let autovacuum = if cfg.autovacuum {
        Some(
            Autovacuum::start(&db, cfg.autovacuum_config)
                .map_err(|e| format!("autovacuum: {e}"))?,
        )
    } else {
        None
    };
    for sig in [libc::SIGINT, libc::SIGTERM] {
        // SAFETY: the handler only stores to an atomic, which is
        // async-signal-safe; the function pointer has the signature
        // signal(2) expects.
        unsafe {
            libc::signal(
                sig,
                on_signal as extern "C" fn(libc::c_int) as libc::sighandler_t,
            );
        }
    }
    let senders = start_senders(dir, &engine, &cfg)?;
    let server = Server::bind(db, cfg).map_err(|e| e.to_string())?;
    log("LOG", None, "ready to accept connections");
    server.run(&STOP).map_err(|e| e.to_string())?;
    log("LOG", None, "shutting down");
    drop(autovacuum);
    if let Some(a) = archiver {
        // Switches to a new segment and archives the last one.
        a.stop();
    }
    background.stop();
    engine
        .checkpoint()
        .map_err(|e| format!("shutdown checkpoint: {e}"))?;
    if let Some(s) = senders {
        // After the shutdown checkpoint, so that the standbys get it.
        s.stop();
    }
    log("LOG", None, "database system is shut down");
    Ok(())
}

/// Starts the WAL senders when max_wal_senders > 0 (DESIGN r19).
fn start_senders(
    dir: &Path,
    engine: &Arc<Engine>,
    cfg: &Config,
) -> Result<Option<WalSenders>, String> {
    if cfg.max_wal_senders == 0 {
        return Ok(None);
    }
    let Some(file) = &cfg.replication_secret_file else {
        return Err("max_wal_senders > 0 requires replication_secret_file".into());
    };
    let path = dir.join(file);
    let secret = read_secret_file(&path)
        .map_err(|e| format!("replication secret {}: {e}", path.display()))?;
    let timeout = cfg.wal_sender_timeout;
    let senders = WalSenders::start(
        engine,
        SenderConfig {
            addrs: socket_addrs(cfg, cfg.replication_port).map_err(|e| e.to_string())?,
            secret,
            max_senders: cfg.max_wal_senders,
            allowed: cfg.allowed_standbys.clone(),
            timeout,
            // A standby answers every keepalive, so half the timeout
            // leaves room for one lost round (PostgreSQL does the same).
            keepalive: if timeout.is_zero() {
                std::time::Duration::from_secs(10)
            } else {
                timeout / 2
            },
        },
    )
    .map_err(|e| format!("replication listener: {e}"))?;
    Ok(Some(senders))
}
