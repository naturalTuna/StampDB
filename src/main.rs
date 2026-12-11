//! `tidemark`: one binary with subcommands (DESIGN r15).
//!
//! ```text
//! tidemark initdb -D <dir> [-U <user>] [--pwfile <file>] [--auth <method>]
//! tidemark server -D <dir> [-c name=value]...
//! tidemark server -D <dir> --role reader [--config <file>] [-c name=value]...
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
//! `tidemark server --role reader` runs a reader node on the data
//! directory a writer is running on (shared storage, DESIGN: writer/reader
//! coordination): it writes nothing there, follows the writer's WAL, and
//! attaches to the writer at primary_address so that the writer keeps the
//! WAL it needs. Its settings (port, primary_address, cluster_name) come
//! from `--config <file>` instead of the directory's tidemark.conf, which
//! is the writer's. It serves read-only sessions once it is attached, has
//! caught up with the writer, and has snapshots of its transactions;
//! until then, and without primary_address, clients are refused (57P03).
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
use tidemark::cluster::client::Renewal;
use tidemark::cluster::node::{self, NodeError};
use tidemark::cluster::node::{Heartbeats, Promotion};
use tidemark::cluster::witness::{self, Witness, WitnessConfig};
use tidemark::cluster::{FencedBackend, Lease, LeaseFlush, LeaseKeeper, WitnessClient};
use tidemark::lock::WaitPolicy;
use tidemark::reader::Reader;
use tidemark::replication::attach::ReaderLink;
use tidemark::replication::auth::read_secret_file;
use tidemark::replication::receiver::{ReceiverConfig, WalReceiver};
use tidemark::replication::sender::{SenderConfig, WalSenders};
use tidemark::server::access::{ACCESS_FILE, Access, Method};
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
  tidemark initdb -D <dir> [-U <user>] [--pwfile <file>] [--auth trust|scram-sha-256]
                                            create a database cluster; its superuser is
                                            <user> (default: $USER), with the password on
                                            the first line of <file> (default: none);
                                            --auth is the loopback method in access.conf
                                            (default trust; others always need a password)
  tidemark server -D <dir> [-c name=value]...   run the server
  tidemark server -D <dir> --role reader [--config <file>] [-c name=value]...
                                            run a reader node on a running writer's
                                            directory (settings from <file>, not from
                                            the directory's tidemark.conf)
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
        Some("initdb") => initdb(&args[1..]),
        Some("server") => server_args(&args[1..]).and_then(|a| match a.role {
            Role::Writer => server(&a.dir, &a.config, &a.opts),
            Role::Reader => reader(&a.dir, &a.config, &a.opts),
        }),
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

/// What `tidemark server` runs as. A standby is not chosen here: the
/// control file says so (DESIGN r19).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Writer,
    Reader,
}

/// The arguments of `tidemark server`.
struct ServerArgs {
    dir: PathBuf,
    opts: Vec<String>,
    role: Role,
    /// The settings file; by default the data directory's.
    config: PathBuf,
}

fn parse_role(v: &str) -> Result<Role, String> {
    match v {
        "writer" => Ok(Role::Writer),
        "reader" => Ok(Role::Reader),
        other => Err(format!(
            "unknown role \"{other}\" (writer or reader)\n{USAGE}"
        )),
    }
}

/// `-D <dir>`, `--role`, `--config` and the `-c` options.
fn server_args(args: &[String]) -> Result<ServerArgs, String> {
    let (mut dir, mut config, mut role) = (None, None, Role::Writer);
    let mut opts = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-D" => dir = it.next().map(PathBuf::from),
            "-c" => opts.push(it.next().ok_or("-c needs name=value")?.clone()),
            "--role" => role = parse_role(it.next().ok_or("--role needs a role")?)?,
            "--config" => {
                config = Some(PathBuf::from(it.next().ok_or("--config needs a file")?));
            }
            other => match other.strip_prefix("--role=") {
                Some(v) => role = parse_role(v)?,
                None => return Err(format!("unexpected argument \"{other}\"\n{USAGE}")),
            },
        }
    }
    let dir = dir.ok_or_else(|| format!("no data directory (-D)\n{USAGE}"))?;
    if let Some(c) = &config
        && !c.exists()
    {
        return Err(format!("settings file {} does not exist", c.display()));
    }
    let config = config.unwrap_or_else(|| dir.join(CONFIG_FILE));
    Ok(ServerArgs {
        dir,
        opts,
        role,
        config,
    })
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
    let cfg = load_config(&dir.join(CONFIG_FILE), &[])?;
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

/// The bootstrap superuser's name when initdb is given none: the OS user,
/// as in PostgreSQL.
fn default_user() -> String {
    std::env::var("USER")
        .ok()
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| "tidemark".to_owned())
}

/// The password on the first line of `path`, hashed.
fn read_password_file(path: &Path) -> Result<String, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("could not read password file {}: {e}", path.display()))?;
    let pw = text.lines().next().unwrap_or("");
    if pw.is_empty() {
        return Err(format!("password file {} is empty", path.display()));
    }
    tidemark::auth::scram::Verifier::new(pw)
        .map(|v| v.to_string())
        .map_err(|e| format!("could not hash the password: {e}"))
}

fn initdb(args: &[String]) -> Result<(), String> {
    let (mut dir, mut user, mut pwfile, mut auth) = (None, None, None, None);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let slot = match a.as_str() {
            "-D" => &mut dir,
            "-U" | "--username" => &mut user,
            "--pwfile" => &mut pwfile,
            "--auth" => &mut auth,
            other => return Err(format!("unexpected argument \"{other}\"\n{USAGE}")),
        };
        *slot = Some(
            it.next()
                .ok_or_else(|| format!("{a} needs a value"))?
                .clone(),
        );
    }
    let dir = PathBuf::from(dir.ok_or_else(|| format!("no data directory (-D)\n{USAGE}"))?);
    let local = match auth.as_deref() {
        None | Some("trust") => Method::Trust,
        Some("scram-sha-256") if pwfile.is_some() => Method::Scram,
        Some("scram-sha-256") => {
            return Err("--auth scram-sha-256 needs a superuser password (--pwfile)".to_owned());
        }
        Some(other) => {
            return Err(format!(
                "invalid --auth \"{other}\": expected trust or scram-sha-256"
            ));
        }
    };
    let user = tidemark::catalog::BootstrapUser {
        name: user.unwrap_or_else(default_user),
        password: pwfile
            .map(|p| read_password_file(Path::new(&p)))
            .transpose()?,
    };
    if user.name.is_empty() {
        return Err("the superuser name must not be empty".to_owned());
    }
    let dir = dir.as_path();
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
    tidemark::catalog::initdb_with(
        backend,
        Arc::new(SingleModeFlush::new(FENCE)),
        WalConfig::default(),
        &user,
    )
    .map_err(|e| e.to_string())?;
    std::fs::write(dir.join(CONFIG_FILE), DEFAULT_FILE)
        .map_err(|e| format!("could not write {CONFIG_FILE}: {e}"))?;
    std::fs::write(
        dir.join(ACCESS_FILE),
        tidemark::server::access::default_file(local),
    )
    .map_err(|e| format!("could not write {ACCESS_FILE}: {e}"))?;
    println!(
        "database cluster created in {} (superuser \"{}\"{})",
        dir.display(),
        user.name,
        if user.password.is_some() {
            ", with a password"
        } else {
            ", without a password"
        }
    );
    Ok(())
}

fn load_config(path: &Path, opts: &[String]) -> Result<Config, String> {
    let mut cfg = Config::default();
    if path.exists() {
        let text = std::fs::read_to_string(path)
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
    if load_config(&dir.join(CONFIG_FILE), &[])?
        .witness_address
        .is_some()
    {
        return Err(format!(
            "cannot promote: witness_address is set in {}, so the witness decides promotions \
             (for a planned switchover stop the primary: the witness then promotes its \
             synchronous standby)",
            dir.join(CONFIG_FILE).display()
        ));
    }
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

/// `tidemark server --role reader` (DESIGN: writer/reader coordination):
/// follows the WAL of the writer running on `dir` without writing there,
/// until SIGINT/SIGTERM, a replay failure, or the writer having removed
/// WAL the reader still needs.
fn reader(dir: &Path, config: &Path, opts: &[String]) -> Result<(), String> {
    let cfg = load_config(config, opts)?;
    let access = load_access(dir)?;
    let backend = Arc::new(LocalDirBackend::open(dir).map_err(|e| e.to_string())?);
    let is_standby = Standby::requested(backend.clone(), Arc::new(FixedFence(FENCE)))
        .map_err(|e| e.to_string())?;
    if is_standby {
        return Err(format!(
            "the cluster in {} is a standby: a reader node runs on a writer's data directory",
            dir.display()
        ));
    }
    log("LOG", None, "starting as a reader node");
    let reader = Arc::new(
        Reader::start(backend, WalConfig::default(), cfg.shared_buffers)
            .map_err(|e| format!("reader: {e}"))?,
    );
    let link = match &cfg.primary_address {
        Some(primary) => {
            let file = cfg
                .replication_secret_file
                .as_ref()
                .ok_or("primary_address requires replication_secret_file")?;
            let path = dir.join(file);
            let secret = read_secret_file(&path)
                .map_err(|e| format!("replication secret {}: {e}", path.display()))?;
            Some(
                ReaderLink::start(
                    reader.clone(),
                    ReceiverConfig {
                        primary: primary.clone(),
                        secret,
                        name: cfg
                            .cluster_name
                            .clone()
                            .unwrap_or_else(|| "reader".to_owned()),
                        retry: cfg.wal_retrieve_retry_interval,
                        timeout: cfg.wal_receiver_timeout,
                    },
                )
                .map_err(|e| format!("reader link: {e}"))?,
            )
        }
        None => {
            log(
                "WARNING",
                None,
                "primary_address is not set: the writer does not know this reader and may \
                 remove WAL it still needs",
            );
            None
        }
    };
    install_signal_handlers();
    // In ha mode the reader is a candidate to take over from the writer
    // (step 22). From its start: a promotion recovers the shared storage
    // like a writer restart and uses nothing of the reader's state.
    let mut beats = match witness_client(dir, &cfg)? {
        Some((client, name)) => Some(
            Heartbeats::start_reader(client, name, node::HEARTBEAT)
                .map_err(|e| format!("heartbeat thread: {e}"))?,
        ),
        None => None,
    };
    let writer_cfg = cfg.clone();
    // Read-only sessions; clients are turned away (57P03) until the
    // reader is attached, has caught up, and has snapshots.
    let db = Database::open_reader(
        reader.clone(),
        DbOptions {
            policy: WaitPolicy {
                lock_timeout: cfg.lock_timeout,
                deadlock_timeout: cfg.deadlock_timeout,
            },
            statement_timeout: cfg.statement_timeout,
            max_connections: cfg.max_connections,
            max_key_locks: cfg.max_key_locks,
            backup_directory: None,
            config_file: None,
        },
    )
    .map_err(|e| format!("reader: {e}"))?;
    let server = Server::bind(db.clone(), cfg, access).map_err(|e| e.to_string())?;
    let halt = AtomicBool::new(false);
    let end = std::thread::scope(|s| {
        let watcher = s.spawn(|| {
            let end = loop {
                if STOP.load(Ordering::SeqCst) || halt.load(Ordering::SeqCst) {
                    break ReaderEnd::Stop;
                }
                // Before the failures: a reader that lost the writer is
                // exactly the one that may be told to take over.
                if let Some(p) = beats.as_ref().and_then(Heartbeats::promotion) {
                    break ReaderEnd::Elected(p);
                }
                if let Some(e) = reader.error() {
                    break ReaderEnd::Failed(format!("reader replay failed: {e}"));
                }
                if let Some(e) = link.as_ref().and_then(ReaderLink::failed) {
                    break ReaderEnd::Failed(format!("reader cannot follow the writer: {e}"));
                }
                std::thread::sleep(Duration::from_millis(100));
            };
            halt.store(true, Ordering::SeqCst);
            end
        });
        let r = server.run(&halt);
        halt.store(true, Ordering::SeqCst);
        let end = watcher.join().unwrap_or(ReaderEnd::Stop);
        r.map(|()| end)
    })
    .map_err(|e| e.to_string())?;
    if let ReaderEnd::Elected(p) = end {
        log(
            "LOG",
            None,
            &format!(
                "the witness orders this reader to lead epoch {} (lease time {} ms)",
                p.epoch,
                p.time.as_millis()
            ),
        );
        let mut client = beats
            .take()
            .and_then(Heartbeats::stop)
            .ok_or("the witness heartbeat thread failed")?;
        let name = writer_cfg.cluster_name.clone().unwrap_or_default();
        let lease = Arc::new(Lease::new(p.epoch));
        lease.grant(p.epoch, p.requested, p.time);
        // The first renewal, before anything is written: from here on
        // the witness no longer counts the old writer's synchronous
        // standbys as having every commit.
        match client.renew(&name, p.epoch, &[]) {
            Ok(Renewal::Granted {
                epoch,
                requested,
                time,
            }) if epoch == p.epoch => lease.grant(epoch, requested, time),
            Ok(Renewal::Granted { epoch, .. }) => {
                return Err(format!(
                    "promotion failed: the witness answered with a lease of epoch {epoch}"
                ));
            }
            Ok(Renewal::NotLeader { epoch, leader }) => {
                return Err(format!(
                    "promotion failed: \"{leader}\" leads epoch {epoch} now"
                ));
            }
            Err(e) => {
                return Err(format!(
                    "promotion failed: could not confirm the lease at the witness: {e}"
                ));
            }
        }
        // Renewed from here on: the recovery may take longer than one
        // lease.
        let held = hold(client, name, lease, p.time)?;
        if let Some(l) = link {
            l.stop();
        }
        let at = reader.replayed();
        // Ends the reader's sessions and closes its listener.
        drop(server);
        drop(db);
        drop(reader);
        log(
            "LOG",
            None,
            &format!("reader mode ended, WAL followed up to {at}; starting as the writer"),
        );
        // The normal start: crash recovery of the shared storage, on the
        // same timeline, with this node's settings.
        let backend = Arc::new(LocalDirBackend::open(dir).map_err(|e| e.to_string())?);
        return primary(dir, backend, writer_cfg, load_access(dir)?, Some(held));
    }
    drop(beats);
    log("LOG", None, "shutting down");
    if let Some(l) = link {
        l.stop();
    }
    let at = reader.replayed();
    drop(server);
    drop(db);
    drop(reader);
    if let ReaderEnd::Failed(e) = end {
        return Err(e);
    }
    log(
        "LOG",
        None,
        &format!("reader node is shut down, WAL followed up to {at}"),
    );
    Ok(())
}

fn server(dir: &Path, config: &Path, opts: &[String]) -> Result<(), String> {
    let cfg = load_config(config, opts)?;
    let access = load_access(dir)?;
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
        let held = loop {
            match standby(dir, backend.clone(), &cfg, follow)? {
                StandbyRun::Stopped => return Ok(()),
                StandbyRun::Promoted(held) => break held,
                StandbyRun::Switched(timeline) => follow = Some(timeline),
            }
        };
        // A promoted standby continues as a primary: its control file
        // now asks for a recovery to the end of the WAL, which the normal
        // start runs (DESIGN r22).
        return primary(dir, backend, cfg, access, held);
    }
    primary(dir, backend, cfg, access, None)
}

/// The client access rules of the cluster in `dir`.
fn load_access(dir: &Path) -> Result<Access, String> {
    Access::load(&dir.join(ACCESS_FILE)).map_err(|e| e.to_string())
}

fn remove_promote_file(dir: &Path) -> Result<(), String> {
    let file = dir.join(PROMOTE_FILE);
    match std::fs::remove_file(&file) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("could not remove {}: {e}", file.display())),
    }
}

/// Why a reader's run ends.
enum ReaderEnd {
    Stop,
    /// The witness ordered this reader to take over as the writer.
    Elected(Promotion),
    Failed(String),
}

/// Why a standby's run ends.
enum StandbyEnd {
    Stop,
    Promote,
    /// The witness ordered this standby to promote itself (DESIGN r25).
    Elected(Promotion),
    /// The primary is on this newer timeline (with its history file).
    Switch(u32, String),
    Failed(String),
}

/// What follows a standby's run.
enum StandbyRun {
    /// Shut down.
    Stopped,
    /// Standby mode has ended: start as a primary, under the lease that
    /// came with the witness's order if that is what promoted it.
    Promoted(Option<Held>),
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
    /// In ha mode: the epoch of that lease, which the start logs.
    epoch: Option<u64>,
}

/// A writer lease that is being renewed.
struct Held {
    lease: Arc<Lease>,
    keeper: LeaseKeeper,
}

/// This node's connection to the witness and its name there, in ha mode
/// (witness_address set, DESIGN r25).
fn witness_client(dir: &Path, cfg: &Config) -> Result<Option<(WitnessClient, String)>, String> {
    let Some(addr) = &cfg.witness_address else {
        return Ok(None);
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
    Ok(Some((
        WitnessClient::new(addr, secret, Duration::from_secs(5)),
        name,
    )))
}

/// Starts renewing `lease`. A lease lost to another leader ends the
/// process at once.
fn hold(
    client: WitnessClient,
    name: String,
    lease: Arc<Lease>,
    time: Duration,
) -> Result<Held, String> {
    let keeper = LeaseKeeper::start(client, name, lease.clone(), time, |reason| {
        log("FATAL", None, &format!("lost the writer lease: {reason}"));
        std::process::abort();
    })
    .map_err(|e| format!("lease keeper thread: {e}"))?;
    Ok(Held { lease, keeper })
}

/// The storage and fencing token of a primary. Without witness_address
/// that is the plain directory and a fixed token. With it (ha mode,
/// DESIGN r25) every write is checked against the writer lease: the one
/// a promotion ordered by the witness came with (`held`), or else one
/// the node gets from the witness first, which may take until the
/// witness is up. `None` if a signal ended that wait.
fn writer(
    dir: &Path,
    backend: Arc<LocalDirBackend>,
    cfg: &Config,
    held: Option<Held>,
) -> Result<Option<Writer>, String> {
    let Some((mut client, name)) = witness_client(dir, cfg)? else {
        return Ok(Some(Writer {
            backend,
            flush: Arc::new(SingleModeFlush::new(FENCE)),
            keeper: None,
            epoch: None,
        }));
    };
    let (_, data) = ControlFile::open(backend.clone(), Arc::new(FixedFence(FENCE)))
        .map_err(|e| e.to_string())?;
    let Held { lease, keeper } = match held {
        Some(h) => h,
        None => {
            install_signal_handlers();
            log(
                "LOG",
                None,
                &format!(
                    "asking the witness at {} for the writer lease as \"{name}\"",
                    cfg.witness_address.as_deref().unwrap_or_default()
                ),
            );
            let (lease, time) = match node::acquire(&mut client, &name, data.epoch, &STOP) {
                Ok(granted) => granted,
                Err(NodeError::Stopped) => return Ok(None),
                Err(e) => return Err(e.to_string()),
            };
            log(
                "LOG",
                None,
                &format!(
                    "writer lease of epoch {} granted (lease time {} ms)",
                    lease.epoch(),
                    time.as_millis()
                ),
            );
            // Renewed from here on: recovery may take longer than one
            // lease.
            hold(client, name, lease, time)?
        }
    };
    let fenced: Arc<dyn StorageBackend> = Arc::new(FencedBackend::new(backend, lease.clone()));
    if lease.epoch() != data.epoch {
        // The first write under the lease: the epoch this node now leads.
        let fence: Arc<dyn FenceSource> = lease.clone();
        let (mut cf, mut data) =
            ControlFile::open(fenced.clone(), fence).map_err(|e| e.to_string())?;
        data.epoch = lease.epoch();
        cf.write(&data);
    }
    Ok(Some(Writer {
        backend: fenced,
        epoch: Some(lease.epoch()),
        flush: Arc::new(LeaseFlush(lease)),
        keeper: Some(keeper),
    }))
}

fn primary(
    dir: &Path,
    backend: Arc<LocalDirBackend>,
    cfg: Config,
    access: Access,
    held: Option<Held>,
) -> Result<(), String> {
    let Some(Writer {
        backend,
        flush,
        keeper,
        epoch,
    }) = writer(dir, backend, &cfg, held)?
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
                epoch,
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
            statement_timeout: cfg.statement_timeout,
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
        if keeper.is_some() {
            // A commit degraded to async waits until the witness knows
            // that no standby is synchronous (DESIGN r25).
            sync.require_ack();
        }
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
        k.report_sync(Box::new(engine.wal().clone()));
    }
    let server = Server::bind(db, cfg, access).map_err(|e| e.to_string())?;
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
    // Nothing is written after the shutdown checkpoint: the lease is not
    // renewed any more. The synchronous standbys are taken while they
    // are still connected.
    let farewell = keeper.and_then(LeaseKeeper::finish);
    if let Some(s) = senders {
        // After the shutdown checkpoint, so that the standbys get it.
        s.stop();
    }
    if let Some(f) = farewell {
        // The witness need not wait for the lease to run out: it
        // promotes a synchronous standby that has all of the WAL (a
        // planned switchover, DESIGN r25).
        match f.resign(engine.wal().flushed_lsn()) {
            Ok(()) => log("LOG", None, "gave the writer lease up at the witness"),
            Err(e) => log(
                "WARNING",
                None,
                &format!(
                    "could not tell the witness about the shutdown: {e} \
                     (a standby is promoted once the lease has run out)"
                ),
            ),
        }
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
    // In ha mode the witness decides promotions: the standby tells it
    // that it is alive and how much WAL it has (DESIGN r25).
    let mut witness = witness_client(dir, cfg)?;
    let ha = witness.is_some();
    let mut beats: Option<Heartbeats> = None;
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
                    if !ha {
                        break StandbyEnd::Promote;
                    }
                    // The witness would not know the new leader, and
                    // would refuse it the lease.
                    log(
                        "WARNING",
                        None,
                        "promote request ignored: with witness_address set the witness \
                         decides promotions (stop the primary for a planned switchover)",
                    );
                    let _ = std::fs::remove_file(&promote_file);
                }
                if let Some(p) = beats.as_ref().and_then(Heartbeats::promotion) {
                    break StandbyEnd::Elected(p);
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
                    // Only a standby that could be promoted is a
                    // candidate at the witness.
                    if let Some((client, name)) = witness.take() {
                        let wal = standby.wal().clone();
                        match Heartbeats::start(client, name, node::HEARTBEAT, move || {
                            wal.flushed_lsn()
                        }) {
                            Ok(b) => beats = Some(b),
                            Err(e) => break StandbyEnd::Failed(format!("heartbeat thread: {e}")),
                        }
                    }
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
    if let StandbyEnd::Elected(p) = end {
        log(
            "LOG",
            None,
            &format!(
                "the witness orders this standby to lead epoch {} (lease time {} ms)",
                p.epoch,
                p.time.as_millis()
            ),
        );
        let client = beats
            .take()
            .and_then(Heartbeats::stop)
            .ok_or("the witness heartbeat thread failed")?;
        // The lease that came with the order, renewed from here on: the
        // rest of the replay may take longer than one lease.
        let lease = Arc::new(Lease::new(p.epoch));
        lease.grant(p.epoch, p.requested, p.time);
        let name = cfg.cluster_name.clone().unwrap_or_default();
        let held = hold(client, name, lease, p.time)?;
        receiver.stop();
        let at = standby
            .promote(Some(p.epoch))
            .map_err(|e| format!("promotion failed: {e}"))?;
        drop(server);
        log(
            "LOG",
            None,
            &format!("standby mode ended, WAL replayed up to {at}"),
        );
        return Ok(StandbyRun::Promoted(Some(held)));
    }
    drop(beats);
    if matches!(end, StandbyEnd::Promote) {
        log("LOG", None, "received promote request");
        receiver.stop();
        let promoted = standby.promote(None);
        // Also after a failure: the request is not kept for a restart.
        remove_promote_file(dir)?;
        let at = promoted.map_err(|e| format!("promotion failed: {e}"))?;
        drop(server);
        log(
            "LOG",
            None,
            &format!("standby mode ended, WAL replayed up to {at}"),
        );
        return Ok(StandbyRun::Promoted(None));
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
    engine
        .wal()
        .readers()
        .configure(cfg.reader_flush_timeout, cfg.reader_max_lag);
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
