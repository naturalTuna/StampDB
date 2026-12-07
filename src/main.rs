//! `tidemark`: one binary with subcommands (DESIGN r15).
//!
//! ```text
//! tidemark initdb -D <dir>
//! tidemark server -D <dir> [-c name=value]...
//! tidemark restore -B <backup> -D <dir> [--archive <dir>]
//!              [--target-lsn X/Y | --target-xid N | --target-time 'YYYY-MM-DD HH:MM:SS']
//!              [--target-timeline N|latest]
//! tidemark restore -B <backup> -D <dir> [--archive <dir>] --standby
//! tidemark promote -D <dir>
//! tidemark make-standby -D <dir> [--archive <dir>]
//! tidemark witness -D <dir> [-c name=value]...
//! ```
//!
//! `tidemark server` on a cluster made with `--standby` runs as a standby
//! (DESIGN r19): it replays the WAL streamed from primary_address and
//! refuses clients, until `tidemark promote` makes it a primary on a new
//! timeline in the same process (DESIGN r22).
//!
//! `tidemark witness` is the process that grants the writer lease and
//! decides automatic failover (DESIGN r25); its directory holds
//! `witness.conf` and the state file, not a database. A server with
//! witness_address set runs as a primary only under that lease: it gets
//! it before recovery writes anything, renews it while it runs, and
//! every write to its storage is checked against it.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tidemark::backup::Archiver;
use tidemark::buffer::{FlushControl, SingleModeFlush};
use tidemark::cluster::node::{self, NodeError};
use tidemark::cluster::witness::{self, Witness, WitnessConfig};
use tidemark::cluster::{FencedBackend, LeaseFlush, LeaseKeeper, WitnessClient};
use tidemark::lock::WaitPolicy;
use tidemark::replication::auth::read_secret_file;
use tidemark::replication::receiver::{ReceiverConfig, WalReceiver};
use tidemark::replication::sender::{SenderConfig, WalSenders};
use tidemark::server::config::{CONFIG_FILE, Config, DEFAULT_FILE};
use tidemark::server::log::log;
use tidemark::server::{Server, socket_addrs};
use tidemark::sql::{Autovacuum, Database, DbOptions};
use tidemark::storage::backend::{FenceSource, FenceToken, FixedFence, StorageBackend};
use tidemark::storage::local::LocalDirBackend;
use tidemark::storage::page::Lsn;
use tidemark::wal::control::RecoveryTarget;
use tidemark::wal::standby::PROMOTE_FILE;
use tidemark::wal::{
    ArchiveDir, Background, ControlData, ControlFile, Engine, Standby, StartOptions, WalConfig,
};

/// The fencing token of a single-mode server (DESIGN: ignored there).
const FENCE: FenceToken = FenceToken::new(1);

const USAGE: &str = "\
usage:
  tidemark initdb -D <dir>                      create a database cluster
  tidemark server -D <dir> [-c name=value]...   run the server
  tidemark restore -B <backup> -D <dir> [--archive <dir>]
       [--target-lsn X/Y | --target-xid N | --target-time 'YYYY-MM-DD HH:MM:SS[.ffffff]']
       [--target-timeline N|latest]
                                            restore a base backup into a new directory
                                            (point-in-time recovery; times are UTC;
                                            the timeline defaults to the latest)
  tidemark restore -B <backup> -D <dir> [--archive <dir>] --standby
                                            make a standby from a base backup
                                            (then set primary_address and run the server)
  tidemark promote -D <dir>                     promote the running standby to a primary
                                            (waits up to 60 seconds for it)
  tidemark make-standby -D <dir> [--archive <dir>]
                                            make a cleanly shut down cluster a standby
                                            (the old primary after a switchover)
  tidemark witness -D <dir> [-c name=value]...  run the witness (writer lease, automatic failover;
                                            settings in <dir>/witness.conf)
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
        Some("promote") => parse_args(&args[1..]).and_then(|(dir, opts)| match opts.is_empty() {
            true => promote(&dir),
            false => Err(format!("promote takes no -c options\n{USAGE}")),
        }),
        Some("make-standby") => make_standby(&args[1..]),
        Some("witness") => parse_args(&args[1..]).and_then(|(dir, opts)| witness(&dir, &opts)),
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
    let mut timeline = None;
    let mut standby = false;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let slot = match a.as_str() {
            "--standby" => {
                standby = true;
                continue;
            }
            "-B" => &mut backup,
            "-D" => &mut dir,
            "--archive" => &mut archive,
            "--target-lsn" => &mut lsn,
            "--target-xid" => &mut xid,
            "--target-time" => &mut time,
            "--target-timeline" => &mut timeline,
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
    let timeline = tidemark::backup::restore::parse_timeline(timeline.as_deref())?;
    let target = if standby {
        if lsn.is_some() || xid.is_some() || time.is_some() || timeline.is_some() {
            return Err("a standby has no recovery target".to_owned());
        }
        RecoveryTarget::Standby
    } else {
        tidemark::backup::restore::parse_target(lsn.as_deref(), xid.as_deref(), time.as_deref())?
    };
    tidemark::backup::restore::prepare(
        Path::new(&backup),
        &dir,
        archive.as_deref().map(Path::new),
        target,
        timeline,
    )
    .map_err(|e| e.to_string())?;
    if standby {
        // Recovery is the standby's job: it starts with tidemark server.
        println!(
            "standby created in {}: set primary_address (and replication_secret_file) in its \
             {CONFIG_FILE}, then run tidemark server -D {}",
            dir.display(),
            dir.display()
        );
        return Ok(());
    }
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

/// `tidemark witness` (DESIGN r25): serves leases until SIGINT/SIGTERM.
/// The directory is created if missing, with a default `witness.conf`.
fn witness(dir: &Path, opts: &[String]) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("could not create {}: {e}", dir.display()))?;
    let path = dir.join(witness::CONFIG_FILE);
    let mut cfg = WitnessConfig::default();
    if path.exists() {
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("could not read {}: {e}", path.display()))?;
        cfg.apply_file(&text)
            .map_err(|e| format!("{}: {e}", path.display()))?;
    } else {
        std::fs::write(&path, witness::DEFAULT_FILE)
            .map_err(|e| format!("could not write {}: {e}", path.display()))?;
    }
    for o in opts {
        cfg.apply_option(o).map_err(|e| e.to_string())?;
    }
    let Some(file) = &cfg.secret_file else {
        return Err("the witness requires secret_file".into());
    };
    let secret_path = dir.join(file);
    let secret = read_secret_file(&secret_path)
        .map_err(|e| format!("witness secret {}: {e}", secret_path.display()))?;
    install_signal_handlers();
    let w = Witness::start(dir, &cfg, secret).map_err(|e| format!("witness: {e}"))?;
    log(
        "LOG",
        None,
        &format!(
            "witness ready: lease_time {} ms, lease_margin {} ms, failover_allow_data_loss {}",
            cfg.lease_time.as_millis(),
            cfg.lease_margin.as_millis(),
            if cfg.failover_allow_data_loss {
                "on"
            } else {
                "off"
            }
        ),
    );
    while !STOP.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(100));
    }
    w.stop();
    log("LOG", None, "witness shut down");
    Ok(())
}

fn install_signal_handlers() {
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
}

/// `tidemark promote` (DESIGN r22, like pg_ctl promote -w): asks the
/// standby running on `dir` to promote itself by creating the promote
/// file, and waits until the control file shows the finished promotion.
fn promote(dir: &Path) -> Result<(), String> {
    const WAIT: Duration = Duration::from_secs(60);
    let backend = Arc::new(LocalDirBackend::open(dir).map_err(|e| e.to_string())?);
    let control =
        || ControlFile::open(backend.clone(), Arc::new(FixedFence(FENCE))).map(|(_, data)| data);
    let is_standby =
        |d: &ControlData| matches!(&d.recovery, Some(r) if r.target == RecoveryTarget::Standby);
    if !is_standby(&control().map_err(|e| e.to_string())?) {
        return Err(format!(
            "cannot promote: the cluster in {} is not a standby",
            dir.display()
        ));
    }
    let file = dir.join(PROMOTE_FILE);
    std::fs::write(&file, b"").map_err(|e| format!("could not create {}: {e}", file.display()))?;
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
        // The server is writing the control file meanwhile: a read that
        // fails is tried again.
        if let Ok(d) = control()
            && d.recovery.is_none()
        {
            println!(
                "server promoted: the cluster continues on timeline {}",
                d.timeline
            );
            return Ok(());
        }
    }
    Err(format!(
        "the server did not promote within {} seconds (is a standby running on {}? \
         a server start removes the promote file)",
        WAIT.as_secs(),
        dir.display()
    ))
}

/// `tidemark make-standby` (DESIGN r22): records the standby request in
/// the control file of a cleanly shut down cluster, which then follows the
/// promoted standby like any other standby.
fn make_standby(args: &[String]) -> Result<(), String> {
    let mut dir = None;
    let mut archive = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let slot = match a.as_str() {
            "-D" => &mut dir,
            "--archive" => &mut archive,
            other => return Err(format!("unexpected argument \"{other}\"\n{USAGE}")),
        };
        *slot = Some(
            it.next()
                .ok_or_else(|| format!("{a} needs a value"))?
                .clone(),
        );
    }
    let dir = PathBuf::from(dir.ok_or_else(|| format!("no data directory (-D)\n{USAGE}"))?);
    tidemark::backup::restore::make_standby(&dir, archive.as_deref().map(Path::new))
        .map_err(|e| e.to_string())?;
    println!(
        "{} is now a standby: set primary_address (and replication_secret_file) in its \
         {CONFIG_FILE}, then run tidemark server -D {}",
        dir.display(),
        dir.display()
    );
    Ok(())
}

fn server(dir: &Path, opts: &[String]) -> Result<(), String> {
    let cfg = load_config(dir, opts)?;
    let backend = Arc::new(LocalDirBackend::open(dir).map_err(|e| e.to_string())?);
    // A promote file from before this start is stale (PostgreSQL removes
    // its promote signal file at startup as well).
    remove_promote_file(dir)?;
    let is_standby = Standby::requested(backend.clone(), Arc::new(FixedFence(FENCE)))
        .map_err(|e| e.to_string())?;
    if is_standby {
        // Each run ends by a stop, a promotion, or a switch to the
        // primary's new timeline, after which the standby starts again in
        // this process (DESIGN r22).
        let mut follow = None;
        loop {
            match standby(dir, backend.clone(), &cfg, follow)? {
                StandbyRun::Stopped => return Ok(()),
                StandbyRun::Promoted => break,
                StandbyRun::Switched(timeline) => follow = Some(timeline),
            }
        }
    }
    // A promoted standby continues here: its control file now asks for a
    // recovery to the end of the WAL, which the normal start runs (DESIGN
    // r22).
    primary(dir, backend, cfg)
}

fn remove_promote_file(dir: &Path) -> Result<(), String> {
    let file = dir.join(PROMOTE_FILE);
    match std::fs::remove_file(&file) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("could not remove {}: {e}", file.display())),
    }
}

/// Why a standby's run ends.
enum StandbyEnd {
    Stop,
    Promote,
    /// The primary is on this newer timeline (with its history file).
    Switch(u32, String),
    Failed(String),
}

/// What follows a standby's run.
enum StandbyRun {
    /// Shut down.
    Stopped,
    /// Standby mode has ended: start as a primary.
    Promoted,
    /// The primary's new timeline's history is in place: start as a
    /// standby again, which follows it.
    Switched(u32),
}

/// What a primary writes through.
struct Writer {
    backend: Arc<dyn StorageBackend>,
    flush: Arc<dyn FlushControl>,
    /// In ha mode: the thread renewing the writer lease.
    keeper: Option<LeaseKeeper>,
}

/// The storage and fencing token of a primary. Without witness_address
/// that is the plain directory and a fixed token. With it (ha mode,
/// DESIGN r25) the node first gets the writer lease from the witness,
/// which may take until the witness is up, and from then on every write
/// is checked against that lease. `None` if a signal ended the wait.
fn writer(
    dir: &Path,
    backend: Arc<LocalDirBackend>,
    cfg: &Config,
) -> Result<Option<Writer>, String> {
    let Some(addr) = &cfg.witness_address else {
        return Ok(Some(Writer {
            backend,
            flush: Arc::new(SingleModeFlush::new(FENCE)),
            keeper: None,
        }));
    };
    // Config::validate has checked both.
    let name = cfg
        .cluster_name
        .clone()
        .ok_or("witness_address requires cluster_name")?;
    let file = cfg
        .replication_secret_file
        .as_ref()
        .ok_or("witness_address requires replication_secret_file")?;
    let path = dir.join(file);
    let secret = read_secret_file(&path)
        .map_err(|e| format!("replication secret {}: {e}", path.display()))?;
    let (_, data) = ControlFile::open(backend.clone(), Arc::new(FixedFence(FENCE)))
        .map_err(|e| e.to_string())?;
    install_signal_handlers();
    log(
        "LOG",
        None,
        &format!("asking the witness at {addr} for the writer lease as \"{name}\""),
    );
    let mut client = WitnessClient::new(addr, secret, Duration::from_secs(5));
    let (lease, time) = match node::acquire(&mut client, &name, data.epoch, &STOP) {
        Ok(granted) => granted,
        Err(NodeError::Stopped) => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    let epoch = lease.epoch();
    // Renewed from here on: recovery may take longer than one lease.
    let keeper = LeaseKeeper::start(client, name, lease.clone(), time, |reason| {
        log("FATAL", None, &format!("lost the writer lease: {reason}"));
        std::process::abort();
    })
    .map_err(|e| format!("lease keeper thread: {e}"))?;
    let fenced: Arc<dyn StorageBackend> = Arc::new(FencedBackend::new(backend, lease.clone()));
    if epoch != data.epoch {
        // The first write under the lease: the epoch this node now leads.
        let fence: Arc<dyn FenceSource> = lease.clone();
        let (mut cf, mut data) =
            ControlFile::open(fenced.clone(), fence).map_err(|e| e.to_string())?;
        data.epoch = epoch;
        cf.write(&data);
    }
    log(
        "LOG",
        None,
        &format!(
            "writer lease of epoch {epoch} granted (lease time {} ms)",
            time.as_millis()
        ),
    );
    Ok(Some(Writer {
        backend: fenced,
        flush: Arc::new(LeaseFlush(lease)),
        keeper: Some(keeper),
    }))
}

fn primary(dir: &Path, backend: Arc<LocalDirBackend>, cfg: Config) -> Result<(), String> {
    let Some(Writer {
        backend,
        flush,
        keeper,
    }) = writer(dir, backend, &cfg)?
    else {
        log("LOG", None, "stopped before the writer lease was granted");
        return Ok(());
    };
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
            flush,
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
    install_signal_handlers();
    let senders = start_senders(dir, &engine, &cfg)?;
    if let Some(s) = &senders {
        db.set_replication(s.status_source());
        // From here on commits wait for a standby's flush as the mode
        // asks (DESIGN r24); a shutdown releases them.
        let sync = engine.wal().sync_rep();
        sync.release_on(&STOP);
        sync.configure(cfg.replication_mode, cfg.sync_timeout);
        log(
            "LOG",
            None,
            &format!("replication_mode is {}", cfg.replication_mode.as_str()),
        );
    }
    if let Some(k) = &keeper {
        // Each renewal names the standbys commits wait for: the only
        // ones the witness promotes on its own (DESIGN r25).
        let wal = engine.wal().clone();
        k.report_sync(Box::new(move || wal.sync_rep().sync_standbys()));
    }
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
    // Marks the control file cleanly shut down, which is what
    // tidemark make-standby asks for (DESIGN r22).
    engine
        .shutdown()
        .map_err(|e| format!("shutdown checkpoint: {e}"))?;
    if let Some(s) = senders {
        // After the shutdown checkpoint, so that the standbys get it.
        s.stop();
    }
    if let Some(k) = keeper {
        // Nothing is written after this.
        k.stop();
    }
    log("LOG", None, "database system is shut down");
    Ok(())
}

/// A standby (DESIGN r19): replays the local WAL, streams the primary's
/// WAL from primary_address, keeps replaying it, and refuses clients.
/// Stops on SIGINT/SIGTERM with a restartpoint, or with an error when
/// replay fails (like PostgreSQL's startup process failing).
///
/// `follow` is the timeline a previous run switched to.
///
/// Ends promoted when the promote file appeared (DESIGN r22): standby
/// mode has ended, the listener is closed, and the caller starts the
/// cluster as a primary. Ends switched when the primary turned out to be
/// on a newer timeline that this standby can follow: the history file is
/// written and the caller starts the standby again, which follows it.
fn standby(
    dir: &Path,
    backend: Arc<LocalDirBackend>,
    cfg: &Config,
    follow: Option<u32>,
) -> Result<StandbyRun, String> {
    let primary = cfg
        .primary_address
        .clone()
        .ok_or("a standby needs primary_address")?;
    let file = cfg
        .replication_secret_file
        .as_ref()
        .ok_or("a standby needs replication_secret_file")?;
    let path = dir.join(file);
    let secret = read_secret_file(&path)
        .map_err(|e| format!("replication secret {}: {e}", path.display()))?;
    if cfg.archive_mode {
        log(
            "LOG",
            None,
            "archive_mode is ignored on a standby (the primary archives)",
        );
    }
    if cfg.max_wal_senders > 0 {
        log(
            "LOG",
            None,
            "max_wal_senders is ignored on a standby (no cascading replication)",
        );
    }
    log("LOG", None, "entering standby mode");
    let standby = Standby::start(
        backend,
        Arc::new(SingleModeFlush::new(FENCE)),
        WalConfig::default(),
        cfg.shared_buffers,
        cfg.background.checkpoint_timeout,
    )
    .map_err(|e| e.to_string())?;
    // After a switch the standby must be on the primary's timeline, or
    // the primary would send the same history again, forever.
    let timeline = standby.wal().config().timeline;
    if let Some(t) = follow.filter(|&t| t != timeline) {
        return Err(format!(
            "the standby is on timeline {timeline} after switching to the primary's timeline {t}"
        ));
    }
    let receiver = WalReceiver::start(
        standby.wal().clone(),
        ReceiverConfig {
            primary,
            secret,
            name: cfg
                .cluster_name
                .clone()
                .unwrap_or_else(|| "walreceiver".to_owned()),
            retry: cfg.wal_retrieve_retry_interval,
            timeout: cfg.wal_receiver_timeout,
        },
        standby.replayed(),
    )
    .map_err(|e| format!("WAL receiver: {e}"))?;
    install_signal_handlers();
    let server = Server::bind_standby(cfg.clone()).map_err(|e| e.to_string())?;
    let promote_file = dir.join(PROMOTE_FILE);
    // Closes the listener: a signal, a promotion, or a replay failure.
    let halt = AtomicBool::new(false);
    let end = std::thread::scope(|s| {
        // Passes the replay position to the receiver's feedback, and
        // watches for the promote file (every 100ms at least).
        let watcher = s.spawn(|| {
            let mut consistent = false;
            let end = loop {
                if STOP.load(Ordering::SeqCst) || halt.load(Ordering::SeqCst) {
                    break StandbyEnd::Stop;
                }
                if promote_file.exists() {
                    break StandbyEnd::Promote;
                }
                if let Some((timeline, text)) = receiver.timeline_switch() {
                    break StandbyEnd::Switch(timeline, text);
                }
                let at = standby.replayed();
                receiver.set_replayed(at);
                if !consistent && standby.consistent() {
                    consistent = true;
                    log(
                        "LOG",
                        None,
                        &format!("consistent recovery state reached at {at}"),
                    );
                }
                if let Some(e) = standby.error() {
                    break StandbyEnd::Failed(e);
                }
                standby.wait_replayed(Lsn(at.0 + 1), Duration::from_millis(100));
            };
            halt.store(true, Ordering::SeqCst);
            end
        });
        let r = server.run(&halt);
        // The watcher ends once halt is set (it may have set it).
        halt.store(true, Ordering::SeqCst);
        let end = watcher.join().unwrap_or(StandbyEnd::Stop);
        r.map(|()| end)
    })
    .map_err(|e| e.to_string())?;
    if matches!(end, StandbyEnd::Promote) {
        log("LOG", None, "received promote request");
        receiver.stop();
        let promoted = standby.promote();
        // Also after a failure: the request is not kept for a restart.
        remove_promote_file(dir)?;
        let at = promoted.map_err(|e| format!("promotion failed: {e}"))?;
        drop(server);
        log(
            "LOG",
            None,
            &format!("standby mode ended, WAL replayed up to {at}"),
        );
        return Ok(StandbyRun::Promoted);
    }
    if let StandbyEnd::Switch(timeline, text) = end {
        receiver.stop();
        standby
            .switch_timeline(timeline, &text)
            .map_err(|e| format!("cannot follow the primary: {e}"))?;
        drop(server);
        log(
            "LOG",
            None,
            &format!("restarting standby mode on timeline {timeline}"),
        );
        return Ok(StandbyRun::Switched(timeline));
    }
    log("LOG", None, "shutting down");
    receiver.stop();
    // A last restartpoint, so that a restart replays little.
    let stopped = standby.stop();
    if let StandbyEnd::Failed(e) = end {
        return Err(format!("standby replay failed: {e}"));
    }
    stopped.map_err(|e| format!("standby: {e}"))?;
    log("LOG", None, "database system is shut down");
    Ok(StandbyRun::Stopped)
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
                Duration::from_secs(10)
            } else {
                timeout / 2
            },
        },
    )
    .map_err(|e| format!("replication listener: {e}"))?;
    Ok(Some(senders))
}
