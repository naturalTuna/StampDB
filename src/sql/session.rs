//! Sessions: statement execution and transaction blocks (DESIGN r11).
//!
//! Outside a block the statements of one message group (a simple query
//! message, or the extended protocol's messages up to Sync) share an
//! implicit transaction, committed when the group ends and rolled back by
//! any error in it (DESIGN r32). After BEGIN, statements share one
//! transaction until COMMIT/ROLLBACK; an error puts the block in the failed
//! state where everything but COMMIT/ROLLBACK is refused (25P02).

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sqlparser::ast;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use super::activity::{Activity, BackendState};
use super::binder::{
    Binder, Bound, ConstraintDef, Env as BindEnv, Kind, Rules, Utility, classify, parse_expr,
};
use super::error::{Result, SqlError, code};
use super::exec::{self, ExecEnv};
use super::expr::{Expr, is_true};
use super::plan::{OutCol, Plan};
use super::planner;
use super::settings::{self, Settings};
use super::sysviews;
use super::writer::Writer;
use crate::access::btree::BTree;
use crate::access::heap::{HeapFile, TmResult};
use crate::access::tuple::deform_tuple;
use crate::access::visibility::Me;
use crate::auth::scram::Verifier;
use crate::backup::{BackupError, BaseBackups};
use crate::catalog::schema::BOOTSTRAP_USER_OID;
use crate::catalog::{
    Catalog, CatalogError, Column, ConstraintKind, NewConstraint, RelKind, RelationInfo,
    UserChange, UserInfo,
};
use crate::interrupt::Interrupt;
use crate::lock::LockMode;
use crate::lock::{LockManager, WaitPolicy};
use crate::reader::{NotServing, Reader};
use crate::replication::sender::SenderStatusSource;
use crate::stats::now_micros;
use crate::stats::{StatsCollector, VacuumReport};
use crate::txn::{Isolation, Transaction, TransactionManager};
use crate::types::Value;
use crate::vacuum::{self, VacuumStats};
use crate::wal::Engine;
use crate::wal::recovery::FIRST_OID;

/// Shared state of a running database: catalogs and the lock manager.
#[derive(Debug)]
pub struct Database {
    catalog: Catalog,
    locks: Arc<LockManager>,
    policy: WaitPolicy,
    statement_timeout: Option<Duration>,
    stats: Arc<StatsCollector>,
    max_connections: usize,
    activity: Activity,
    backups: BaseBackups,
    backup_directory: Option<PathBuf>,
    config_file: Option<PathBuf>,
    /// The WAL senders' standbys (pg_stat_replication), once started.
    replication: OnceLock<SenderStatusSource>,
    /// On a reader node: the node whose pool and snapshots the catalogs
    /// are read with. Sessions are read-only there.
    reader: Option<Arc<Reader>>,
}

fn read_only(what: &str) -> SqlError {
    SqlError::new(
        code::READ_ONLY_SQL_TRANSACTION,
        format!("cannot execute {what} in a read-only transaction"),
    )
}

fn not_serving(e: NotServing) -> SqlError {
    SqlError::new(code::CANNOT_CONNECT_NOW, e.to_string())
}

/// What `kind` would change, by the name PostgreSQL's error gives it;
/// `None` for what a reader node can run.
fn write_command(kind: &Kind<'_>) -> Option<&'static str> {
    Some(match kind {
        Kind::Plannable(ast::Statement::Insert(_)) => "INSERT",
        Kind::Plannable(ast::Statement::Update(_)) => "UPDATE",
        Kind::Plannable(ast::Statement::Delete(_)) => "DELETE",
        Kind::Plannable(_) => return None,
        Kind::Utility(u) => match u {
            Utility::Begin(_)
            | Utility::Commit
            | Utility::Rollback
            | Utility::SetTransaction(_)
            | Utility::Set { .. }
            | Utility::Show(_)
            | Utility::Reset(_) => return None,
            Utility::CreateTable { .. } => "CREATE TABLE",
            Utility::DropTable { .. } => "DROP TABLE",
            Utility::CreateIndex { .. } => "CREATE INDEX",
            Utility::DropIndex { .. } => "DROP INDEX",
            Utility::Vacuum { .. } => "VACUUM",
            Utility::SwitchWal { .. } => "pg_switch_wal()",
            Utility::Sleep { .. } | Utility::CancelBackend { .. } => return None,
            Utility::BaseBackup { .. } => "tidemark_base_backup()",
            Utility::CreateRole { .. } => "CREATE ROLE",
            Utility::AlterRole { .. } => "ALTER ROLE",
            Utility::DropRole { .. } => "DROP ROLE",
        },
    })
}

/// Settings of a database instance.
#[derive(Debug, Clone)]
pub struct DbOptions {
    /// Default lock waiting policy of sessions.
    pub policy: WaitPolicy,
    /// Default statement_timeout of sessions (`None`: no timeout).
    pub statement_timeout: Option<Duration>,
    /// Shown by SHOW max_connections (the server enforces it).
    pub max_connections: usize,
    pub max_key_locks: usize,
    /// Where tidemark_base_backup() writes (`None`: disabled, 55000).
    pub backup_directory: Option<PathBuf>,
    /// The server's configuration file, copied into base backups.
    pub config_file: Option<PathBuf>,
}

impl Database {
    pub fn new(engine: Arc<Engine>, policy: WaitPolicy) -> Result<Arc<Self>> {
        Self::open(
            engine,
            DbOptions {
                policy,
                statement_timeout: None,
                max_connections: 100,
                max_key_locks: crate::lock::DEFAULT_MAX_KEY_LOCKS,
                backup_directory: None,
                config_file: None,
            },
        )
    }

    pub fn open(engine: Arc<Engine>, opts: DbOptions) -> Result<Arc<Self>> {
        Self::open_on(Catalog::open(engine)?, None, opts)
    }

    /// The database of a reader node: sessions read the writer's data
    /// through `reader` and change nothing (25006).
    pub fn open_reader(reader: Arc<Reader>, opts: DbOptions) -> Result<Arc<Self>> {
        let tm: Arc<dyn TransactionManager> = reader.txn().clone();
        let catalog = Catalog::open_read_only(reader.pool().clone(), tm)?;
        Self::open_on(catalog, Some(reader), opts)
    }

    fn open_on(
        catalog: Catalog,
        reader: Option<Arc<Reader>>,
        opts: DbOptions,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            catalog,
            reader,
            locks: Arc::new(LockManager::with_key_limit(opts.max_key_locks)),
            policy: opts.policy,
            statement_timeout: opts.statement_timeout,
            stats: Arc::new(StatsCollector::new()),
            max_connections: opts.max_connections,
            activity: Activity::default(),
            backups: BaseBackups::new(),
            backup_directory: opts.backup_directory,
            config_file: opts.config_file,
            replication: OnceLock::new(),
        }))
    }

    /// Shows the standbys of `senders` in pg_stat_replication. Only the
    /// first call has an effect.
    pub fn set_replication(&self, senders: SenderStatusSource) {
        let _ = self.replication.set(senders);
    }

    /// What every session is doing.
    pub fn activity(&self) -> &Activity {
        &self.activity
    }

    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The storage engine of a writer (25006 on a reader node).
    pub fn engine(&self) -> Result<&Arc<Engine>> {
        Ok(self.catalog.engine()?)
    }

    /// The reader node this database runs on, if it does.
    pub fn reader(&self) -> Option<&Arc<Reader>> {
        self.reader.as_ref()
    }

    /// Whether a new client can be served: always on a writer; on a
    /// reader node once it is safe and has snapshots.
    pub fn accepting(&self) -> std::result::Result<(), NotServing> {
        match &self.reader {
            Some(r) => r.begin_read().map(|_| ()),
            None => Ok(()),
        }
    }

    /// Vacuums one table in its own transaction and records the result in
    /// the statistics. Autovacuum (`auto`) does not wait for the table
    /// lock: it fails with 55P03 instead. A table dropped meanwhile is
    /// skipped (`None`).
    pub fn vacuum_table(
        &self,
        table: &RelationInfo,
        auto: bool,
        interrupt: Option<&Interrupt>,
    ) -> Result<Option<VacuumStats>> {
        let policy = if auto {
            WaitPolicy {
                lock_timeout: Some(Duration::ZERO),
                ..self.policy
            }
        } else {
            self.policy
        };
        let pool = self.engine()?.pool().clone();
        let tm = self.catalog.txn_manager().clone();
        let mut t = Transaction::begin(tm, self.locks.clone(), Isolation::ReadCommitted, policy)
            .with_stats(self.stats.clone());
        if let Some(i) = interrupt {
            t.set_interrupt(i.clone());
        }
        t.lock_relation(table.rel, LockMode::ShareUpdateExclusive)?;
        t.statement_snapshot();
        if self.catalog.lookup_oid(&mut t, table.oid)?.is_none() {
            return Ok(None);
        }
        let stats = if table.oid < FIRST_OID {
            self.catalog.vacuum_system_table(&mut t, table.rel)?
        } else {
            let heap = HeapFile::open(table.rel, pool)?;
            let indexes = self.catalog.table_indexes(&mut t, table)?;
            let trees: Vec<&BTree> = indexes.iter().map(|(_, b)| b).collect();
            vacuum::vacuum(&heap, &trees, &mut t)?
        };
        t.commit()?;
        self.stats.report_vacuum(
            table.oid,
            VacuumReport {
                live: stats.live_tuples as u64,
                dead: stats.recently_dead_tuples as u64,
                auto,
            },
        );
        Ok(Some(stats))
    }

    pub fn lock_manager(&self) -> &Arc<LockManager> {
        &self.locks
    }

    /// Table statistics (DESIGN r14).
    pub fn stats(&self) -> &Arc<StatsCollector> {
        &self.stats
    }

    /// The user `name` as of now (connection authentication).
    pub fn lookup_user(&self, name: &str) -> Result<Option<UserInfo>> {
        let mut t = self.begin(Isolation::ReadCommitted, self.policy);
        t.statement_snapshot();
        let r = self.catalog.lookup_user(&mut t, name);
        t.abort()?;
        Ok(r?)
    }

    pub fn session(self: &Arc<Self>) -> Session {
        let pid = self.activity.register("tidemark", "tidemark");
        let interrupt = Interrupt::new();
        let cancel_key = new_cancel_key(pid);
        self.activity
            .set_interrupt(pid, cancel_key, interrupt.clone());
        Session {
            db: self.clone(),
            state: State::Idle,
            settings: self.default_settings(),
            user: "tidemark".to_owned(),
            database: "tidemark".to_owned(),
            pid,
            group: None,
            interrupt,
            cancel_key,
        }
    }

    /// Cancels what session `pid` is running (a cancel request or
    /// pg_cancel_backend); false if there is no such session or it is
    /// idle.
    pub fn cancel_backend(&self, pid: u32) -> bool {
        self.activity
            .interrupt(pid)
            .is_some_and(|i| self.cancel(&i))
    }

    /// A protocol cancel request: cancels session `pid` if `key` is its
    /// cancel key. False if not (wrong key, no such session, idle).
    pub fn cancel_request(&self, pid: u32, key: i32) -> bool {
        self.activity
            .interrupt_with_key(pid, key)
            .is_some_and(|i| self.cancel(&i))
    }

    fn cancel(&self, i: &Interrupt) -> bool {
        if !i.cancel() {
            return false;
        }
        // Lock and commit waits do not poll: wake them to look at it.
        self.locks.wake_all();
        if let Ok(e) = self.engine() {
            e.wal().sync_rep().wake();
        }
        true
    }

    /// Settings a new session starts with.
    pub fn default_settings(&self) -> Settings {
        let mut s = Settings::new(self.policy.lock_timeout, self.policy.deadlock_timeout);
        s.statement_timeout = self.statement_timeout;
        s
    }

    fn begin(&self, isolation: Isolation, policy: WaitPolicy) -> Transaction {
        let tm = self.catalog.txn_manager().clone();
        Transaction::begin(tm, self.locks.clone(), isolation, policy).with_stats(self.stats.clone())
    }
}

/// One boolean row.
fn bool_result(column: String, v: bool) -> QueryResult {
    QueryResult {
        columns: vec![OutCol {
            name: column,
            ty: crate::types::DataType::Bool,
        }],
        rows: vec![vec![Value::Bool(v)]],
        ..QueryResult::tag("SELECT 1")
    }
}

fn text_columns(names: impl IntoIterator<Item = String>) -> Vec<OutCol> {
    names
        .into_iter()
        .map(|name| OutCol {
            name,
            ty: crate::types::DataType::Text,
        })
        .collect()
}

fn backup_error(e: BackupError) -> SqlError {
    let code = match &e {
        BackupError::BadLabel(_) => code::INVALID_PARAMETER_VALUE,
        BackupError::InProgress
        | BackupError::AlreadyStandby(_)
        | BackupError::RecoveryPending(_)
        | BackupError::NotShutDown(_) => code::OBJECT_NOT_IN_PREREQUISITE_STATE,
        BackupError::Exists(_) | BackupError::NotEmpty(_) => code::DUPLICATE_FILE,
        BackupError::NotABackup(_) | BackupError::NoArchive(_) => code::INVALID_PARAMETER_VALUE,
        BackupError::Io { .. } | BackupError::Storage(_) => code::IO_ERROR,
        BackupError::Wal(_) | BackupError::Recovery(_) => code::INTERNAL_ERROR,
    };
    SqlError::new(code, e.to_string())
}

/// Result of one statement.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryResult {
    /// Result columns (empty for statements returning no rows).
    pub columns: Vec<OutCol>,
    pub rows: Vec<Vec<Value>>,
    /// Command tag (CommandComplete), e.g. `SELECT 2`, `INSERT 0 1`.
    pub tag: String,
    /// NOTICE/WARNING messages raised by the statement.
    pub notices: Vec<String>,
    /// Reported parameters whose value changed (ParameterStatus).
    pub reports: Vec<(String, String)>,
}

impl QueryResult {
    fn tag(tag: impl Into<String>) -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            tag: tag.into(),
            notices: Vec::new(),
            reports: Vec::new(),
        }
    }

    fn with_notice(mut self, n: impl Into<String>) -> Self {
        self.notices.push(n.into());
        self
    }
}

#[derive(Debug)]
enum State {
    Idle,
    /// The implicit transaction of the open message group: ends with the
    /// group (commit) or at the first error (rollback, back to `Idle`).
    Implicit(Box<Transaction>),
    Block(Box<Transaction>),
    /// A block whose transaction failed (and was already aborted, which
    /// released its locks); waits for COMMIT or ROLLBACK.
    Failed,
}

/// One client's session.
#[derive(Debug)]
pub struct Session {
    db: Arc<Database>,
    state: State,
    settings: Settings,
    user: String,
    database: String,
    /// The session's number (pg_stat_activity.pid, BackendKeyData).
    pid: u32,
    /// The open message group, if any (see [`Session::begin_group`]).
    group: Option<Group>,
    /// Cancel requests and statement_timeout.
    interrupt: Interrupt,
    /// The secret a cancel request must show (BackendKeyData).
    cancel_key: i32,
}

/// A random cancel key. /dev/urandom should not fail; if it does, a
/// per-process random hash still keeps keys unguessable across restarts.
fn new_cancel_key(pid: u32) -> i32 {
    let mut b = [0u8; 4];
    if crate::auth::random_bytes(&mut b).is_ok() {
        return i32::from_ne_bytes(b);
    }
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u32(pid);
    h.finish() as i32
}

/// A message group: statements outside a block share an implicit
/// transaction until the group ends.
#[derive(Debug, Clone, Copy)]
struct Group {
    /// A simple query message with several statements: commands that
    /// cannot run in a transaction block are refused even as the first.
    multi: bool,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.db.activity.remove(self.pid);
    }
}

/// Parses SQL text (PostgreSQL dialect).
///
/// As `Parser::parse_statements`, except that `CREATE USER` is read as
/// PostgreSQL does (`CREATE ROLE ... LOGIN`): sqlparser reads it in
/// Snowflake's syntax under every dialect.
pub fn parse(sql: &str) -> Result<Vec<ast::Statement>> {
    let dialect = PostgreSqlDialect {};
    let mut p = Parser::new(&dialect).try_with_sql(sql)?;
    let mut stmts = Vec::new();
    let mut expecting_delimiter = false;
    loop {
        while p.consume_token(&Token::SemiColon) {
            expecting_delimiter = false;
        }
        match &p.peek_token_ref().token {
            Token::EOF => break,
            Token::Word(w) if expecting_delimiter && w.keyword == Keyword::END => break,
            _ => {}
        }
        if expecting_delimiter {
            p.expected_ref::<()>("end of statement", p.peek_token_ref())?;
        }
        let is_kw = |n: usize, k: Keyword| matches!(&p.peek_nth_token_ref(n).token, Token::Word(w) if w.keyword == k);
        let create_user =
            is_kw(0, Keyword::CREATE) && is_kw(1, Keyword::USER) && !is_kw(2, Keyword::MAPPING);
        let stmt = if create_user {
            let _ = p.parse_keywords(&[Keyword::CREATE, Keyword::USER]);
            let mut role = p.parse_create_role(ast::RoleKeyword::Role)?;
            role.login.get_or_insert(true);
            ast::Statement::CreateRole(role)
        } else {
            p.parse_statement()?
        };
        stmts.push(stmt);
        expecting_delimiter = true;
    }
    Ok(stmts)
}

impl Session {
    /// Whether a transaction is open (`T`: a block, or the implicit
    /// transaction of an open message group) or a block failed (`E`),
    /// else idle (`I`) — ReadyForQuery's status byte. A group's implicit
    /// transaction ends with the group, so ReadyForQuery never shows it.
    pub fn status(&self) -> char {
        match self.state {
            State::Idle => 'I',
            State::Implicit(_) | State::Block(_) => 'T',
            State::Failed => 'E',
        }
    }

    /// Opens a message group (DESIGN r32): until [`Session::end_group`],
    /// statements outside a block share one implicit transaction. `multi`:
    /// a simple query message with several statements. Opening an open
    /// group does nothing.
    pub fn begin_group(&mut self, multi: bool) {
        if self.group.is_none() {
            self.group = Some(Group { multi });
        }
    }

    /// Ends the message group: commits its implicit transaction if `ok`,
    /// else rolls it back. An explicit block stays as it is.
    pub fn end_group(&mut self, ok: bool) -> Result<()> {
        self.group = None;
        match std::mem::replace(&mut self.state, State::Idle) {
            State::Implicit(t) if ok => {
                // The commit may wait for a standby: let a cancel reach it
                // also at an extended protocol Sync, outside any Execute,
                // and time it like a statement (PostgreSQL's timeout also
                // covers the implicit commit).
                let opened = !self.interrupt.is_active();
                if opened {
                    self.interrupt.begin();
                }
                self.interrupt.arm(self.settings.statement_timeout);
                let r = t.commit();
                self.interrupt.disarm();
                if opened {
                    self.interrupt.end();
                }
                Ok(r?)
            }
            State::Implicit(t) => Ok(t.abort()?),
            other => {
                self.state = other;
                Ok(())
            }
        }
    }

    /// Whether a command that cannot run in a transaction block may run
    /// now: outside any block, implicit or explicit.
    fn outside_block(&self) -> bool {
        matches!(self.state, State::Idle) && !self.group.is_some_and(|g| g.multi)
    }

    /// Sets who is connected (startup message `user` and `database`).
    pub fn set_identity(&mut self, user: &str, database: &str) {
        self.user = user.to_owned();
        self.database = database.to_owned();
        self.db.activity.update(self.pid, |b| {
            b.user = user.to_owned();
            b.database = database.to_owned();
        });
    }

    /// Records the client's network address (pg_stat_activity).
    pub fn set_client_addr(&self, addr: &str) {
        self.db
            .activity
            .update(self.pid, |b| b.client_addr = Some(addr.to_owned()));
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// The key a cancel request for this session must show.
    pub fn cancel_key(&self) -> i32 {
        self.cancel_key
    }

    /// Marks the session active running `query` (pg_stat_activity).
    pub fn begin_statement(&self, query: &str) {
        // From here to end_statement a cancel request applies.
        self.interrupt.begin();
        let in_block = self.status() != 'I';
        self.db.activity.update(self.pid, |b| {
            b.state = BackendState::Active;
            b.query = query.to_owned();
            if !in_block || b.xact_start.is_none() {
                b.xact_start = Some(now_micros());
            }
        });
    }

    /// Marks the session idle again after a statement.
    pub fn end_statement(&self) {
        self.interrupt.end();
        let status = self.status();
        self.db.activity.update(self.pid, |b| {
            b.state = BackendState::from_status(status);
            if status == 'I' {
                b.xact_start = None;
            }
        });
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    fn env_for_binder(&self) -> BindEnv<'_> {
        BindEnv {
            stats: &self.db.stats,
            activity: &self.db.activity,
            locks: &self.db.locks,
            user: &self.user,
            database: &self.database,
            pid: self.pid,
            wal_lsn: match (&self.db.reader, self.db.catalog.engine()) {
                // A reader node has no WAL of its own: the position it
                // has replayed.
                (Some(r), _) => r.replayed(),
                (None, Ok(e)) => e.wal().flushed_lsn(),
                (None, Err(_)) => crate::storage::page::Lsn::INVALID,
            },
            replication: self.db.replication.get(),
        }
    }

    /// The lock waiting policy of this session's transactions.
    fn policy(&self) -> WaitPolicy {
        WaitPolicy {
            lock_timeout: self.settings.lock_timeout,
            deadlock_timeout: self.settings.deadlock_timeout,
        }
    }

    fn begin(&self, isolation: Option<Isolation>) -> Transaction {
        let mut t = self.db.begin(
            isolation.unwrap_or(self.settings.default_isolation),
            self.policy(),
        );
        t.set_interrupt(self.interrupt.clone());
        let id = t.id();
        self.db.activity.update(self.pid, |b| b.txn = Some(id));
        t
    }

    /// SET, SHOW, and RESET (`txn`: the open block's transaction, which
    /// picks up a new lock_timeout at once).
    fn session_command(
        &mut self,
        txn: Option<&mut Transaction>,
        u: &Utility,
    ) -> Result<QueryResult> {
        let defaults = self.db.default_settings();
        let r = match u {
            Utility::Set { name, value } => {
                let name = self.settings.set(name, value.as_deref(), &defaults)?;
                let app = self.settings.application_name.clone();
                self.db
                    .activity
                    .update(self.pid, |b| b.application_name = app);
                let mut r = QueryResult::tag("SET");
                if settings::is_reported(name) {
                    let (n, v) = self.settings.show(name, None, 0)?;
                    r.reports.push((n.to_owned(), v));
                }
                r
            }
            Utility::Reset(name) => {
                let mut r = QueryResult::tag("RESET");
                match name {
                    Some(n) => {
                        let name = self.settings.set(n, None, &defaults)?;
                        if settings::is_reported(name) {
                            let (n, v) = self.settings.show(name, None, 0)?;
                            r.reports.push((n.to_owned(), v));
                        }
                    }
                    None => {
                        self.settings = defaults;
                        self.db
                            .activity
                            .update(self.pid, |b| b.application_name = String::new());
                        let (n, v) = self.settings.show("application_name", None, 0)?;
                        r.reports.push((n.to_owned(), v));
                    }
                }
                r
            }
            Utility::Show(name) => {
                let iso = txn.as_ref().map(|t| t.isolation());
                let (n, v) = self.settings.show(name, iso, self.db.max_connections())?;
                QueryResult {
                    columns: vec![OutCol {
                        name: n.to_ascii_lowercase(),
                        ty: crate::types::DataType::Text,
                    }],
                    rows: vec![vec![Value::Text(v)]],
                    ..QueryResult::tag("SHOW")
                }
            }
            _ => return Err(SqlError::internal("not a session command")),
        };
        if let Some(t) = txn {
            t.set_policy(self.policy());
        }
        Ok(r)
    }

    /// Parses `sql`; a syntax error fails an open block, as running it
    /// would.
    pub fn parse_statements(&mut self, sql: &str) -> Result<Vec<ast::Statement>> {
        match parse(sql) {
            Ok(s) => Ok(s),
            Err(e) => {
                self.fail()?;
                Err(e)
            }
        }
    }

    /// Fails an open block (an error outside statement execution, such as
    /// a bad Bind message).
    pub fn fail_block(&mut self) -> Result<()> {
        self.fail()
    }

    /// Sets a parameter given in the startup message.
    pub fn set_parameter(&mut self, name: &str, value: &str) -> Result<()> {
        let defaults = self.db.default_settings();
        self.settings.set(name, Some(value), &defaults)?;
        let app = self.settings.application_name.clone();
        self.db
            .activity
            .update(self.pid, |b| b.application_name = app);
        Ok(())
    }

    /// Runs every statement in `sql` as one message group (as a simple
    /// query message), stopping at the first error.
    pub fn execute(&mut self, sql: &str) -> Result<Vec<QueryResult>> {
        let stmts = match parse(sql) {
            Ok(s) => s,
            Err(e) => {
                self.fail()?;
                return Err(e);
            }
        };
        self.begin_statement(sql);
        self.begin_group(stmts.len() > 1);
        let r: Result<Vec<QueryResult>> = stmts.iter().map(|s| self.run(s)).collect();
        let ended = self.end_group(r.is_ok());
        self.end_statement();
        let mut r = r?;
        ended?;
        if let Some(last) = r.last_mut() {
            last.notices.extend(self.take_warnings());
        }
        Ok(r)
    }

    /// The result columns of `stmt` without running it (`None`: it
    /// returns no rows), for the extended protocol's Describe. Queries are
    /// bound in the open block's transaction (an error fails the block)
    /// or in a throwaway one.
    pub fn describe(&mut self, stmt: &ast::Statement) -> Result<Option<Vec<OutCol>>> {
        let kind = match classify(stmt) {
            Ok(k) => k,
            Err(e) => {
                self.fail()?;
                return Err(e);
            }
        };
        if matches!(self.state, State::Failed) {
            return Err(SqlError::new(
                code::IN_FAILED_SQL_TRANSACTION,
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        let stmt = match kind {
            Kind::Utility(Utility::Show(name)) => {
                let (n, _) = self.settings.show(&name, None, 0)?;
                return Ok(Some(vec![OutCol {
                    name: n.to_ascii_lowercase(),
                    ty: crate::types::DataType::Text,
                }]));
            }
            Kind::Utility(Utility::SwitchWal { columns }) => {
                return Ok(Some(text_columns(columns)));
            }
            Kind::Utility(Utility::Sleep { column, .. }) => {
                return Ok(Some(text_columns([column])));
            }
            Kind::Utility(Utility::CancelBackend { column, .. }) => {
                return Ok(Some(vec![OutCol {
                    name: column,
                    ty: crate::types::DataType::Bool,
                }]));
            }
            Kind::Utility(Utility::BaseBackup { columns, .. }) => {
                return Ok(Some(text_columns(columns.into_iter().map(|(_, n)| n))));
            }
            Kind::Plannable(
                stmt @ (ast::Statement::Query(_)
                | ast::Statement::ShowTables { .. }
                | ast::Statement::ShowColumns { .. }
                | ast::Statement::ExplainTable { .. }),
            ) => stmt,
            _ => return Ok(None),
        };
        let bind = |s: &Session, t: &mut Transaction| -> Result<Vec<OutCol>> {
            t.statement_snapshot();
            match Binder::new(&s.db.catalog, t)
                .with_env(s.env_for_binder())
                .bind(stmt)?
            {
                Bound::Query { columns, .. } => Ok(columns),
                _ => Err(SqlError::internal("query bound as DML")),
            }
        };
        match std::mem::replace(&mut self.state, State::Idle) {
            State::Block(mut t) => {
                let r = bind(self, &mut t);
                self.state = State::Block(t);
                if r.is_err() {
                    self.fail()?;
                }
                r.map(Some)
            }
            State::Implicit(mut t) => {
                let r = bind(self, &mut t);
                self.state = State::Implicit(t);
                if r.is_err() {
                    self.fail()?;
                }
                r.map(Some)
            }
            other => {
                self.state = other;
                let mut t = self.begin(None);
                let r = bind(self, &mut t);
                t.abort()?;
                r.map(Some)
            }
        }
    }

    /// The optimized plan of one query or DML statement, bound in a
    /// throwaway transaction (for EXPLAIN and tests).
    pub fn plan(&mut self, sql: &str) -> Result<Plan> {
        let stmts = parse(sql)?;
        let [stmt] = stmts.as_slice() else {
            return Err(SqlError::new(code::SYNTAX_ERROR, "expected one statement"));
        };
        let mut t = self.begin(None);
        t.statement_snapshot();
        let plan = match Binder::new(&self.db.catalog, &mut t)
            .with_env(self.env_for_binder())
            .bind(stmt)
        {
            Ok(Bound::Query { plan, .. }) => self.optimize(&mut t, plan),
            Ok(Bound::Insert { source, .. }) => self.optimize(&mut t, source),
            Ok(Bound::Update { scan, .. } | Bound::Delete { scan, .. }) => {
                self.optimize(&mut t, scan)
            }
            Err(e) => Err(e),
        };
        t.abort()?;
        plan
    }

    /// Runs one statement.
    ///
    /// On a reader node, statements that would change something fail
    /// with 25006, and a query runs only while the reader can vouch for
    /// its pages (57P03 otherwise, also for a query during which that
    /// stopped being true); either failure fails an open block.
    pub fn run(&mut self, stmt: &ast::Statement) -> Result<QueryResult> {
        // statement_timeout runs per statement, also within a message
        // of several (PostgreSQL 13+).
        self.interrupt.arm(self.settings.statement_timeout);
        let mut r = self.run_statement(stmt);
        self.interrupt.disarm();
        if let Ok(q) = &mut r {
            q.notices.extend(self.interrupt.take_warnings());
        }
        r
    }

    /// Warnings left after the last statement's result: a group's
    /// implicit commit that stopped waiting for a standby.
    pub fn take_warnings(&self) -> Vec<String> {
        self.interrupt.take_warnings()
    }

    fn run_statement(&mut self, stmt: &ast::Statement) -> Result<QueryResult> {
        let kind = match classify(stmt) {
            Ok(k) => k,
            Err(e) => {
                self.fail()?;
                return Err(e);
            }
        };
        let Some(reader) = self.db.reader.clone() else {
            return self.run_kind(kind);
        };
        if matches!(self.state, State::Failed) {
            return self.run_kind(kind);
        }
        if let Some(what) = write_command(&kind) {
            self.fail()?;
            return Err(read_only(what));
        }
        if !matches!(kind, Kind::Plannable(_)) {
            return self.run_kind(kind);
        }
        let mark = match reader.begin_read() {
            Ok(m) => m,
            Err(e) => {
                self.fail()?;
                return Err(not_serving(e));
            }
        };
        let r = self.run_kind(kind);
        if r.is_ok()
            && let Err(e) = reader.end_read(mark)
        {
            self.fail()?;
            return Err(not_serving(e));
        }
        r
    }

    fn run_kind(&mut self, kind: Kind<'_>) -> Result<QueryResult> {
        let state = std::mem::replace(&mut self.state, State::Idle);
        let (state, kind) = match (state, kind) {
            (State::Implicit(t), kind) => return self.run_implicit(t, kind),
            (
                State::Idle,
                kind @ Kind::Utility(Utility::Vacuum { .. } | Utility::BaseBackup { .. }),
            ) if !self.outside_block() => {
                return Err(cannot_run_in_block(kind));
            }
            (State::Idle, Kind::Utility(Utility::SetTransaction(iso)))
                if self.group.is_some_and(|g| g.multi) =>
            {
                // The implicit transaction of a multi-statement message
                // starts with it, so SET TRANSACTION applies to it.
                self.state = State::Implicit(Box::new(self.begin(Some(iso))));
                return Ok(QueryResult::tag("SET"));
            }
            (State::Idle, kind) if self.group.is_some() && starts_implicit(&kind) => {
                let mut t = self.begin(None);
                let r = self.run_in(&mut t, &kind);
                return match self.checked_for_conflict(&t, r) {
                    Ok(r) => {
                        t.next_command();
                        self.state = State::Implicit(Box::new(t));
                        Ok(r)
                    }
                    Err(e) => {
                        t.abort()?;
                        Err(e)
                    }
                };
            }
            (state, kind) => (state, kind),
        };
        self.run_explicit(state, kind)
    }

    /// A statement in the implicit transaction `t` of the open message
    /// group. Any error rolls it back and leaves the session idle.
    fn run_implicit(&mut self, t: Box<Transaction>, kind: Kind<'_>) -> Result<QueryResult> {
        match kind {
            Kind::Utility(Utility::Begin(iso)) => {
                // BEGIN turns the implicit transaction into a block.
                let mut t = t;
                let ok = iso.is_none_or(|iso| t.set_isolation(iso));
                self.state = State::Block(t);
                if ok {
                    Ok(QueryResult::tag("BEGIN"))
                } else {
                    self.fail()?;
                    Err(SqlError::new(
                        code::ACTIVE_SQL_TRANSACTION,
                        "SET TRANSACTION ISOLATION LEVEL must be called before any query",
                    ))
                }
            }
            Kind::Utility(Utility::Commit) => {
                t.commit()?;
                Ok(QueryResult::tag("COMMIT")
                    .with_notice("WARNING: there is no transaction in progress"))
            }
            Kind::Utility(Utility::Rollback) => {
                t.abort()?;
                Ok(QueryResult::tag("ROLLBACK")
                    .with_notice("WARNING: there is no transaction in progress"))
            }
            Kind::Utility(Utility::Vacuum { .. } | Utility::BaseBackup { .. }) => {
                t.abort()?;
                Err(cannot_run_in_block(kind))
            }
            kind => {
                // Otherwise as in a block, except that a failure ends it.
                let r = self.run_explicit(State::Block(t), kind);
                self.state = match std::mem::replace(&mut self.state, State::Idle) {
                    State::Block(t) => State::Implicit(t),
                    State::Failed | State::Idle => State::Idle,
                    State::Implicit(t) => State::Implicit(t),
                };
                r
            }
        }
    }

    fn run_explicit(&mut self, state: State, kind: Kind<'_>) -> Result<QueryResult> {
        match (state, kind) {
            (State::Implicit(t), kind) => self.run_implicit(t, kind),
            (State::Failed, Kind::Utility(Utility::Commit | Utility::Rollback)) => {
                Ok(QueryResult::tag("ROLLBACK"))
            }
            (State::Failed, _) => {
                self.state = State::Failed;
                Err(SqlError::new(
                    code::IN_FAILED_SQL_TRANSACTION,
                    "current transaction is aborted, commands ignored until end of transaction block",
                ))
            }
            (State::Idle, Kind::Utility(Utility::Begin(iso))) => {
                let t = self.begin(iso);
                self.state = State::Block(Box::new(t));
                Ok(QueryResult::tag("BEGIN"))
            }
            (State::Block(t), Kind::Utility(Utility::Begin(_))) => {
                self.state = State::Block(t);
                Ok(QueryResult::tag("BEGIN")
                    .with_notice("WARNING: there is already a transaction in progress"))
            }
            (State::Block(t), Kind::Utility(Utility::Commit)) => {
                t.commit()?;
                Ok(QueryResult::tag("COMMIT"))
            }
            (State::Idle, Kind::Utility(Utility::Commit)) => Ok(QueryResult::tag("COMMIT")
                .with_notice("WARNING: there is no transaction in progress")),
            (State::Block(t), Kind::Utility(Utility::Rollback)) => {
                t.abort()?;
                Ok(QueryResult::tag("ROLLBACK"))
            }
            (State::Idle, Kind::Utility(Utility::Rollback)) => Ok(QueryResult::tag("ROLLBACK")
                .with_notice("WARNING: there is no transaction in progress")),
            (State::Block(mut t), Kind::Utility(Utility::SetTransaction(iso))) => {
                let ok = t.set_isolation(iso);
                self.state = State::Block(t);
                if ok {
                    Ok(QueryResult::tag("SET"))
                } else {
                    self.fail()?;
                    Err(SqlError::new(
                        code::ACTIVE_SQL_TRANSACTION,
                        "SET TRANSACTION ISOLATION LEVEL must be called before any query",
                    ))
                }
            }
            (State::Idle, Kind::Utility(Utility::SetTransaction(_))) => Ok(QueryResult::tag("SET")
                .with_notice("WARNING: SET TRANSACTION can only be used in transaction blocks")),
            (
                State::Block(mut t),
                Kind::Utility(u @ (Utility::Set { .. } | Utility::Show(_) | Utility::Reset(_))),
            ) => {
                let r = self.session_command(Some(&mut t), &u);
                self.state = State::Block(t);
                if r.is_err() {
                    self.fail()?;
                }
                r
            }
            (
                State::Idle,
                Kind::Utility(u @ (Utility::Set { .. } | Utility::Show(_) | Utility::Reset(_))),
            ) => self.session_command(None, &u),
            (State::Block(t), Kind::Utility(Utility::Vacuum { .. })) => {
                self.state = State::Block(t);
                self.fail()?;
                Err(SqlError::new(
                    code::ACTIVE_SQL_TRANSACTION,
                    "VACUUM cannot run inside a transaction block",
                ))
            }
            (State::Idle, Kind::Utility(Utility::Vacuum { table })) => {
                self.vacuum(table.as_deref())
            }
            (state, Kind::Utility(Utility::SwitchWal { columns })) => {
                // Not transactional: allowed in a block, which it leaves
                // as it is (as in PostgreSQL).
                self.state = state;
                let r = self.switch_wal(columns);
                if r.is_err() {
                    self.fail()?;
                }
                r
            }
            (state, Kind::Utility(Utility::Sleep { seconds, column })) => {
                // Holds no lock and changes nothing, but like any
                // statement a failure (cancel, timeout) fails the block.
                self.state = state;
                let r = self.sleep(seconds, column);
                if r.is_err() {
                    self.fail()?;
                }
                r
            }
            (state, Kind::Utility(Utility::CancelBackend { pid, column })) => {
                // Not transactional, like pg_switch_wal().
                self.state = state;
                let r = self.cancel_backend(pid, column);
                if r.is_err() {
                    self.fail()?;
                }
                r
            }
            (State::Block(t), Kind::Utility(Utility::BaseBackup { .. })) => {
                self.state = State::Block(t);
                self.fail()?;
                Err(SqlError::new(
                    code::ACTIVE_SQL_TRANSACTION,
                    "tidemark_base_backup() cannot run inside a transaction block",
                ))
            }
            (State::Idle, Kind::Utility(Utility::BaseBackup { label, columns })) => {
                self.base_backup(&label, columns)
            }
            (State::Block(mut t), kind) => {
                let r = self.run_in(&mut t, &kind);
                let r = self.checked_for_conflict(&t, r);
                t.next_command();
                match &r {
                    Ok(_) => self.state = State::Block(t),
                    Err(_) => {
                        t.abort()?;
                        self.state = State::Failed;
                    }
                }
                r
            }
            (State::Idle, kind) => {
                let mut t = self.begin(None);
                let r = self.run_in(&mut t, &kind);
                match self.checked_for_conflict(&t, r) {
                    Ok(r) => {
                        t.commit()?;
                        Ok(r)
                    }
                    Err(e) => {
                        t.abort()?;
                        Err(e)
                    }
                }
            }
        }
    }

    /// On a reader node: the outcome of a statement run in `t`, unless
    /// replay removed rows that the snapshot of `t` may need since it
    /// was taken. Then whatever the statement found or failed with
    /// cannot be trusted and it fails with 40001 (PostgreSQL cancels
    /// such a statement while it runs; here its result is held back,
    /// nothing has been sent yet).
    fn checked_for_conflict(&self, t: &Transaction, r: Result<QueryResult>) -> Result<QueryResult> {
        match &self.db.reader {
            Some(reader) if reader.txn().known().has_conflict(t.id()) => {
                Err(SqlError::recovery_conflict())
            }
            _ => r,
        }
    }

    /// VACUUM of table `name`, or of every table; each table is vacuumed
    /// in its own transaction.
    fn vacuum(&self, name: Option<&str>) -> Result<QueryResult> {
        let cat = &self.db.catalog;
        let mut t = self.begin(None);
        t.statement_snapshot();
        let mut r = QueryResult::tag("VACUUM");
        let targets = match name {
            None => cat.tables(&mut t),
            Some(n) => match cat.lookup_relation(&mut t, n) {
                Ok(None) => Err(SqlError::new(
                    code::UNDEFINED_TABLE,
                    format!("relation \"{n}\" does not exist"),
                ))?,
                Ok(Some(info)) if info.kind != RelKind::Table => {
                    r = r.with_notice(format!(
                        "WARNING: skipping \"{n}\" --- cannot vacuum non-tables or special system tables"
                    ));
                    Ok(Vec::new())
                }
                Ok(Some(info)) => Ok(vec![info]),
                Err(e) => Err(e),
            },
        };
        t.abort()?;
        for info in targets? {
            self.db.vacuum_table(&info, false, Some(&self.interrupt))?;
        }
        Ok(r)
    }

    /// pg_switch_wal(): ends the current WAL segment so it can be
    /// archived. Returns the end of the switch record, or the current
    /// position if the segment was empty.
    fn switch_wal(&self, columns: Vec<String>) -> Result<QueryResult> {
        self.require_superuser_for("pg_switch_wal")?;
        let wal = self.db.engine()?.wal();
        let lsn = match wal.switch_segment() {
            Ok(Some(end)) => end,
            Ok(None) => wal.insert_lsn(),
            Err(e) => return Err(SqlError::new(code::IO_ERROR, e.to_string())),
        };
        let row = vec![Value::Text(lsn.to_string()); columns.len()];
        Ok(QueryResult {
            columns: text_columns(columns),
            rows: vec![row],
            ..QueryResult::tag("SELECT 1")
        })
    }

    /// pg_sleep(seconds): void, shown as an empty string as PostgreSQL
    /// does (negative or NaN seconds do not sleep).
    fn sleep(&self, seconds: f64, column: String) -> Result<QueryResult> {
        // Capped so that the deadline stays representable.
        let max = Duration::from_secs(u64::from(u32::MAX));
        let d = Duration::try_from_secs_f64(seconds.max(0.0)).map_or(max, |d| d.min(max));
        self.interrupt.sleep(d)?;
        Ok(QueryResult {
            columns: text_columns([column]),
            rows: vec![vec![Value::Text(String::new())]],
            ..QueryResult::tag("SELECT 1")
        })
    }

    /// pg_cancel_backend(pid): a superuser cancels any session, others
    /// only sessions of their own user (PostgreSQL also lets members of
    /// pg_signal_backend; there are no role memberships here). True if
    /// the session exists, also when it is idle and there is nothing to
    /// cancel (as PostgreSQL, which reports that the signal was sent).
    fn cancel_backend(&self, pid: i64, column: String) -> Result<QueryResult> {
        let target = u32::try_from(pid)
            .ok()
            .and_then(|p| Some((p, self.db.activity.user_of(p)?)));
        let done = match target {
            None => {
                return Ok(bool_result(column, false).with_notice(format!(
                    "WARNING: PID {pid} is not a PostgreSQL backend process"
                )));
            }
            Some((p, user)) => {
                if user != self.user {
                    let mut t = self.begin(None);
                    t.statement_snapshot();
                    let su = self.is_superuser(&mut t);
                    t.abort()?;
                    if !su? {
                        return Err(SqlError::new(
                            code::INSUFFICIENT_PRIVILEGE,
                            "permission denied to cancel query",
                        ));
                    }
                }
                self.db.cancel_backend(p);
                true
            }
        };
        Ok(bool_result(column, done))
    }

    /// tidemark_base_backup(label) (DESIGN r16).
    fn base_backup(&self, label: &str, columns: Vec<(usize, String)>) -> Result<QueryResult> {
        self.require_superuser_for("tidemark_base_backup")?;
        let Some(root) = &self.db.backup_directory else {
            return Err(SqlError::new(
                code::OBJECT_NOT_IN_PREREQUISITE_STATE,
                "base backups are disabled: backup_directory is not set",
            ));
        };
        let info = self
            .db
            .backups
            .run(
                self.db.engine()?,
                root,
                label,
                self.db.config_file.as_deref(),
            )
            .map_err(backup_error)?;
        let all = [
            info.label,
            info.wal.start.to_string(),
            info.wal.end.to_string(),
        ];
        let row = columns
            .iter()
            .map(|(i, _)| Value::Text(all[*i].clone()))
            .collect();
        Ok(QueryResult {
            columns: text_columns(columns.into_iter().map(|(_, n)| n)),
            rows: vec![row],
            ..QueryResult::tag("SELECT 1")
        })
    }

    /// Whether the session's user is a superuser, as `txn` sees sys_user
    /// (a user missing from it is not).
    fn is_superuser(&self, txn: &mut Transaction) -> Result<bool> {
        Ok(self
            .db
            .catalog
            .lookup_user(txn, &self.user)?
            .is_some_and(|u| u.superuser))
    }

    /// 42501 unless the session's user is a superuser now: for functions
    /// that run outside the statement's transaction.
    fn require_superuser_for(&self, function: &str) -> Result<()> {
        let mut t = self.begin(None);
        t.statement_snapshot();
        let r = self.is_superuser(&mut t);
        t.abort()?;
        if r? {
            Ok(())
        } else {
            Err(SqlError::new(
                code::INSUFFICIENT_PRIVILEGE,
                format!("permission denied for function {function}"),
            ))
        }
    }

    /// Aborts an open block's transaction, leaving the block failed, or
    /// rolls back the group's implicit transaction (back to idle).
    fn fail(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Idle) {
            State::Block(t) => {
                self.state = State::Failed;
                t.abort()?;
            }
            State::Implicit(t) => t.abort()?,
            other => self.state = other,
        }
        Ok(())
    }

    fn run_in(&self, txn: &mut Transaction, kind: &Kind<'_>) -> Result<QueryResult> {
        txn.statement_snapshot();
        match kind {
            Kind::Utility(u) => self.utility(txn, u),
            Kind::Plannable(stmt) => {
                let bound = Binder::new(&self.db.catalog, txn)
                    .with_env(self.env_for_binder())
                    .bind(stmt)?;
                self.execute_bound(txn, bound)
            }
        }
    }

    fn utility(&self, txn: &mut Transaction, u: &Utility) -> Result<QueryResult> {
        let cat = &self.db.catalog;
        match u {
            Utility::CreateTable {
                name,
                columns,
                constraints,
                if_not_exists,
            } => {
                if *if_not_exists
                    && (sysviews::is_view(name) || cat.lookup_relation(txn, name)?.is_some())
                {
                    return Ok(QueryResult::tag("CREATE TABLE").with_notice(format!(
                        "NOTICE: relation \"{name}\" already exists, skipping"
                    )));
                }
                check_not_view(name)?;
                let constraints = self.name_constraints(txn, name, columns, constraints)?;
                cat.create_table_with(txn, name, columns, &constraints)?;
                Ok(QueryResult::tag("CREATE TABLE"))
            }
            Utility::DropTable { names, if_exists } => {
                let mut r = QueryResult::tag("DROP TABLE");
                for name in names {
                    match cat.lookup_relation(txn, name)? {
                        None if *if_exists => {
                            r = r.with_notice(format!(
                                "NOTICE: table \"{name}\" does not exist, skipping"
                            ));
                        }
                        None => {
                            return Err(SqlError::new(
                                code::UNDEFINED_TABLE,
                                format!("table \"{name}\" does not exist"),
                            ));
                        }
                        Some(info) => {
                            check_user_relation(info.oid, name)?;
                            if info.kind != RelKind::Table {
                                return Err(SqlError::new(
                                    code::WRONG_OBJECT_TYPE,
                                    format!("\"{name}\" is not a table"),
                                ));
                            }
                            cat.drop_table(txn, name)?;
                        }
                    }
                }
                Ok(r)
            }
            Utility::CreateIndex {
                name,
                table,
                columns,
                unique,
                if_not_exists,
            } => {
                if let Some(t) = cat.lookup_relation(txn, table)? {
                    check_user_relation(t.oid, table)?;
                }
                let name = match name {
                    Some(n) => {
                        if *if_not_exists
                            && (sysviews::is_view(n) || cat.lookup_relation(txn, n)?.is_some())
                        {
                            return Ok(QueryResult::tag("CREATE INDEX").with_notice(format!(
                                "NOTICE: relation \"{n}\" already exists, skipping"
                            )));
                        }
                        check_not_view(n)?;
                        n.clone()
                    }
                    None => {
                        // PostgreSQL's ChooseRelationName: table_cols_idx[N].
                        let base = format!("{table}_{}_idx", columns.join("_"));
                        let mut n = base.clone();
                        let mut k = 0;
                        while cat.lookup_relation(txn, &n)?.is_some() {
                            k += 1;
                            n = format!("{base}{k}");
                        }
                        n
                    }
                };
                let cols: Vec<&str> = columns.iter().map(String::as_str).collect();
                cat.create_index(txn, &name, table, &cols, *unique)?;
                Ok(QueryResult::tag("CREATE INDEX"))
            }
            Utility::DropIndex { names, if_exists } => {
                let mut r = QueryResult::tag("DROP INDEX");
                for name in names {
                    match cat.lookup_relation(txn, name)? {
                        Some(info) if info.kind == RelKind::Index => {
                            check_user_relation(info.oid, name)?;
                            cat.drop_index(txn, name)?;
                        }
                        Some(_) => {
                            return Err(SqlError::new(
                                code::WRONG_OBJECT_TYPE,
                                format!("\"{name}\" is not an index"),
                            ));
                        }
                        None if *if_exists => {
                            r = r.with_notice(format!(
                                "NOTICE: index \"{name}\" does not exist, skipping"
                            ));
                        }
                        None => {
                            return Err(SqlError::new(
                                code::UNDEFINED_OBJECT,
                                format!("index \"{name}\" does not exist"),
                            ));
                        }
                    }
                }
                Ok(r)
            }
            Utility::CreateRole {
                name,
                superuser,
                login,
                password,
            } => {
                if !self.is_superuser(txn)? {
                    return Err(SqlError::new(
                        code::INSUFFICIENT_PRIVILEGE,
                        "permission denied to create role",
                    ));
                }
                let (password, notice) = stored_password(password.as_deref())?;
                cat.create_user(
                    txn,
                    &UserInfo {
                        oid: 0,
                        name: name.clone(),
                        superuser: *superuser,
                        can_login: *login,
                        password,
                    },
                )?;
                let r = QueryResult::tag("CREATE ROLE");
                Ok(match notice {
                    Some(n) => r.with_notice(n),
                    None => r,
                })
            }
            Utility::AlterRole {
                name,
                superuser,
                login,
                password,
            } => {
                let target = cat
                    .lookup_user(txn, name)?
                    .ok_or_else(|| CatalogError::UndefinedUser(name.clone()))?;
                if !self.is_superuser(txn)? {
                    // A user may change their own password, nothing else.
                    let own_password = *name == self.user && superuser.is_none() && login.is_none();
                    if !own_password {
                        return Err(SqlError::new(
                            code::INSUFFICIENT_PRIVILEGE,
                            "permission denied to alter role",
                        ));
                    }
                }
                if target.oid == BOOTSTRAP_USER_OID && *superuser == Some(false) {
                    return Err(SqlError::new(
                        code::INSUFFICIENT_PRIVILEGE,
                        "permission denied to alter role: the bootstrap user must have the SUPERUSER attribute",
                    ));
                }
                let mut notice = None;
                let password = match password {
                    Some(p) => {
                        let (v, n) = stored_password(p.as_deref())?;
                        notice = n;
                        Some(v)
                    }
                    None => None,
                };
                cat.alter_user(
                    txn,
                    name,
                    &UserChange {
                        superuser: *superuser,
                        can_login: *login,
                        password,
                    },
                )?;
                let r = QueryResult::tag("ALTER ROLE");
                Ok(match notice {
                    Some(n) => r.with_notice(n),
                    None => r,
                })
            }
            Utility::DropRole { names, if_exists } => {
                if !self.is_superuser(txn)? {
                    return Err(SqlError::new(
                        code::INSUFFICIENT_PRIVILEGE,
                        "permission denied to drop role",
                    ));
                }
                let mut r = QueryResult::tag("DROP ROLE");
                for name in names {
                    if cat.lookup_user(txn, name)?.is_none() {
                        if *if_exists {
                            r = r.with_notice(format!(
                                "NOTICE: role \"{name}\" does not exist, skipping"
                            ));
                            continue;
                        }
                        return Err(CatalogError::UndefinedUser(name.clone()).into());
                    }
                    if *name == self.user {
                        return Err(SqlError::new(
                            code::OBJECT_IN_USE,
                            "current user cannot be dropped",
                        ));
                    }
                    cat.drop_user(txn, name)?;
                }
                Ok(r)
            }
            Utility::Begin(_)
            | Utility::Commit
            | Utility::Rollback
            | Utility::SetTransaction(_)
            | Utility::Vacuum { .. }
            | Utility::SwitchWal { .. }
            | Utility::Sleep { .. }
            | Utility::CancelBackend { .. }
            | Utility::BaseBackup { .. }
            | Utility::Set { .. }
            | Utility::Show(_)
            | Utility::Reset(_) => Err(SqlError::internal(
                "transaction control or VACUUM inside a statement",
            )),
        }
    }

    /// Validates DEFAULT and CHECK expressions and names the constraints
    /// the way PostgreSQL does: t_pkey, t_a_b_key, t_a_check (one
    /// referenced column) or t_check, with numbers appended on collisions.
    fn name_constraints(
        &self,
        txn: &mut Transaction,
        table: &str,
        columns: &[Column],
        defs: &[ConstraintDef],
    ) -> Result<Vec<NewConstraint>> {
        let cat = &self.db.catalog;
        for c in columns {
            if let Some(text) = &c.default {
                Binder::new(cat, txn).bind_default(c, &parse_expr(text)?)?;
            }
        }
        // Explicit names are reserved first.
        let mut taken: Vec<String> = defs
            .iter()
            .filter_map(|d| match d {
                ConstraintDef::PrimaryKey { name, .. }
                | ConstraintDef::Unique { name, .. }
                | ConstraintDef::Check { name, .. }
                | ConstraintDef::ForeignKey { name, .. } => name.clone(),
            })
            .collect();
        for (i, n) in taken.iter().enumerate() {
            if taken[..i].contains(n) {
                return Err(SqlError::new(
                    code::DUPLICATE_OBJECT,
                    format!("check constraint \"{n}\" already exists"),
                ));
            }
        }
        let mut out = Vec::new();
        for d in defs {
            let (name, kind) = match d {
                ConstraintDef::PrimaryKey { name, columns } => {
                    (name.clone(), ConstraintKind::PrimaryKey(columns.clone()))
                }
                ConstraintDef::Unique { name, columns } => {
                    (name.clone(), ConstraintKind::Unique(columns.clone()))
                }
                ConstraintDef::ForeignKey {
                    name,
                    columns,
                    parent,
                    parent_columns,
                    on_delete,
                    on_update,
                } => {
                    if parent != table
                        && let Some(p) = cat.lookup_relation(txn, parent)?
                    {
                        check_user_relation(p.oid, parent)?;
                    }
                    let base = format!("{table}_{}_fkey", columns.join("_"));
                    let name = name.clone().unwrap_or_else(|| {
                        let mut n = base.clone();
                        let mut k = 0;
                        while taken.contains(&n) {
                            k += 1;
                            n = format!("{base}{k}");
                        }
                        taken.push(n.clone());
                        n
                    });
                    out.push(NewConstraint {
                        name,
                        kind: ConstraintKind::ForeignKey {
                            columns: columns.clone(),
                            parent: parent.clone(),
                            parent_columns: parent_columns.clone(),
                            on_delete: *on_delete,
                            on_update: *on_update,
                        },
                    });
                    continue;
                }
                ConstraintDef::Check { name, expr } => {
                    let bound = Binder::new(cat, txn).bind_check(table, columns, expr)?;
                    let mut used = Vec::new();
                    bound.walk(&mut |e| {
                        if let Expr::Column(c) = e
                            && !used.contains(c)
                        {
                            used.push(*c);
                        }
                    });
                    let base = match used.as_slice() {
                        [c] => format!("{table}_{}_check", columns[*c].name),
                        _ => format!("{table}_check"),
                    };
                    let name = name.clone().unwrap_or_else(|| {
                        let mut n = base.clone();
                        let mut k = 0;
                        while taken.contains(&n) {
                            k += 1;
                            n = format!("{base}{k}");
                        }
                        taken.push(n.clone());
                        n
                    });
                    out.push(NewConstraint {
                        name,
                        kind: ConstraintKind::Check(expr.to_string()),
                    });
                    continue;
                }
            };
            let name = match name {
                Some(n) => n,
                None => {
                    let base = match &kind {
                        ConstraintKind::PrimaryKey(_) => format!("{table}_pkey"),
                        ConstraintKind::Unique(cols) => format!("{table}_{}_key", cols.join("_")),
                        ConstraintKind::Check(_) => format!("{table}_check"),
                        ConstraintKind::ForeignKey { columns, .. } => {
                            format!("{table}_{}_fkey", columns.join("_"))
                        }
                    };
                    let mut n = cat.choose_relation_name(txn, &base)?;
                    let mut k = 0;
                    while taken.contains(&n) {
                        k += 1;
                        n = cat.choose_relation_name(txn, &format!("{base}{k}"))?;
                    }
                    taken.push(n.clone());
                    n
                }
            };
            out.push(NewConstraint { name, kind });
        }
        Ok(out)
    }

    fn optimize(&self, txn: &mut Transaction, plan: Plan) -> Result<Plan> {
        let cat = &self.db.catalog;
        planner::optimize(plan, &mut |t| Ok(cat.indexes_of(txn, t.oid)?))
    }

    fn env(&self, txn: &mut Transaction) -> Arc<ExecEnv> {
        Arc::new(ExecEnv {
            pool: self.db.catalog.pool().clone(),
            tm: self.db.catalog.txn_manager().clone(),
            snap: txn.snapshot(),
            me: Me {
                xid: txn.xid(),
                cid: txn.command_id(),
            },
            interrupt: txn.interrupt().cloned(),
        })
    }

    fn execute_bound(&self, txn: &mut Transaction, bound: Bound) -> Result<QueryResult> {
        match bound {
            Bound::Query { plan, columns } => {
                let plan = self.optimize(txn, plan)?;
                let env = self.env(txn);
                let rows = exec::run(&plan, &env)?;
                Ok(QueryResult {
                    tag: format!("SELECT {}", rows.len()),
                    columns,
                    rows,
                    notices: Vec::new(),
                    reports: Vec::new(),
                })
            }
            Bound::Insert {
                table,
                source,
                rules,
            } => {
                let plan = self.optimize(txn, source)?;
                let env = self.env(txn);
                let rows = exec::run(&plan, &env)?;
                let mut w = Writer::new(&self.db.catalog);
                let tw = w.table(txn, &table, Some(rules))?;
                for row in &rows {
                    w.insert(txn, &tw, row)?;
                }
                Ok(QueryResult::tag(format!("INSERT 0 {}", rows.len())))
            }
            Bound::Update {
                table,
                scan,
                assignments,
                rules,
            } => {
                let n = self.modify(txn, &table, scan, rules, Some(&assignments))?;
                Ok(QueryResult::tag(format!("UPDATE {n}")))
            }
            Bound::Delete { table, scan, rules } => {
                let n = self.modify(txn, &table, scan, rules, None)?;
                Ok(QueryResult::tag(format!("DELETE {n}")))
            }
        }
    }

    /// UPDATE (with `assignments`) or DELETE of the rows `scan` finds.
    ///
    /// A row changed by a concurrent transaction is waited for; under Read
    /// Committed, if that transaction committed an update, the newest
    /// version is fetched and the WHERE clause re-evaluated on it before
    /// retrying (EvalPlanQual). Under Snapshot Isolation the heap returns a
    /// serialization failure instead.
    fn modify(
        &self,
        txn: &mut Transaction,
        table: &RelationInfo,
        scan: Plan,
        rules: Rules,
        assignments: Option<&[(usize, Expr)]>,
    ) -> Result<u64> {
        let plan = self.optimize(txn, scan)?;
        let filter = match &plan {
            Plan::Scan { filter, .. } | Plan::IndexScan { filter, .. } => filter.clone(),
            _ => return Err(SqlError::internal("DML plan is not a scan")),
        };
        let env = self.env(txn);
        let mut rows = exec::table_scan(&plan, &env)?;
        let heap = HeapFile::open(table.rel, self.db.catalog.pool().clone())?;
        let mut w = Writer::new(&self.db.catalog);
        let tw = w.table(txn, table, Some(rules))?;
        let desc = table.desc();
        let mut count = 0;
        while let Some((first_tid, first_row)) = rows.next_with_tid()? {
            let (mut tid, mut row) = (first_tid, first_row);
            loop {
                let result = match assignments {
                    Some(set) => {
                        let mut new_row = row.clone();
                        for (col, e) in set {
                            new_row[*col] = e.eval(&row)?;
                        }
                        w.update(txn, &tw, tid, &row, &new_row)?
                    }
                    None => w.delete(txn, &tw, tid, &row)?,
                };
                match result {
                    TmResult::Ok(_) => {
                        count += 1;
                        break;
                    }
                    TmResult::Updated { ctid, .. } => {
                        // EvalPlanQual: recheck the newest version.
                        let Some(latest) = heap.latest_version(ctid, txn.tm())? else {
                            break; // deleted meanwhile
                        };
                        let Some(t) = heap.fetch(latest)? else {
                            break;
                        };
                        let r = deform_tuple(&desc, &t)?;
                        let passes = match &filter {
                            Some(f) => is_true(&f.eval(&r)?),
                            None => true,
                        };
                        if !passes {
                            break;
                        }
                        (tid, row) = (latest, r);
                    }
                    // Deleted by a committed transaction, or already
                    // changed by this statement: skip it (PostgreSQL does).
                    TmResult::Deleted { .. } | TmResult::SelfModified | TmResult::Invisible => {
                        break;
                    }
                    TmResult::BeingModified(_) => {
                        return Err(SqlError::internal("row still being modified after waiting"));
                    }
                }
            }
        }
        Ok(count)
    }
}

/// Whether `kind`, run outside a block in a message group, opens the
/// group's implicit transaction: everything that needs a transaction.
fn starts_implicit(kind: &Kind<'_>) -> bool {
    match kind {
        Kind::Plannable(_) => true,
        Kind::Utility(u) => matches!(
            u,
            Utility::CreateTable { .. }
                | Utility::DropTable { .. }
                | Utility::CreateIndex { .. }
                | Utility::DropIndex { .. }
                | Utility::CreateRole { .. }
                | Utility::AlterRole { .. }
                | Utility::DropRole { .. }
        ),
    }
}

/// 25001 for a command that cannot run in a transaction block, implicit
/// (a multi-statement message, or after other statements before Sync) or
/// explicit.
fn cannot_run_in_block(kind: Kind<'_>) -> SqlError {
    let what = match kind {
        Kind::Utility(Utility::Vacuum { .. }) => "VACUUM",
        _ => "tidemark_base_backup()",
    };
    SqlError::new(
        code::ACTIVE_SQL_TRANSACTION,
        format!("{what} cannot run inside a transaction block"),
    )
}

/// What sys_user stores for a PASSWORD given in SQL, and a notice: a SCRAM
/// verifier is stored as is (so verifiers move between servers, as in
/// PostgreSQL), any other text is hashed into a new verifier, and an empty
/// password removes the password (PostgreSQL's rule).
fn stored_password(given: Option<&str>) -> Result<(Option<String>, Option<String>)> {
    match given {
        None => Ok((None, None)),
        Some("") => Ok((
            None,
            Some("NOTICE: empty string is not a valid password, clearing password".to_owned()),
        )),
        Some(s) if Verifier::parse(s).is_some() => Ok((Some(s.to_owned()), None)),
        Some(s) => {
            let v = Verifier::new(s).map_err(|e| SqlError::internal(e.to_string()))?;
            Ok((Some(v.to_string()), None))
        }
    }
}

/// A system view's name is taken (the view would hide the relation).
fn check_not_view(name: &str) -> Result<()> {
    if sysviews::is_view(name) {
        return Err(SqlError::new(
            code::DUPLICATE_TABLE,
            format!("relation \"{name}\" already exists"),
        ));
    }
    Ok(())
}

fn check_user_relation(oid: u32, name: &str) -> Result<()> {
    if oid < FIRST_OID {
        return Err(SqlError::new(
            "42501",
            format!("permission denied: \"{name}\" is a system catalog"),
        ));
    }
    Ok(())
}
