//! One client connection (DESIGN r15): the startup handshake, then the
//! simple and extended query protocols on a blocking socket. Messages are
//! encoded and decoded with pgwire's codec; the loop itself is ours.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::{BufMut, BytesMut};
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::data::{
    DataRow, FieldDescription, NoData, ParameterDescription, RowDescription,
};
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Close, CloseComplete, Describe, Execute, Parse, ParseComplete,
    PortalSuspended,
};
use pgwire::messages::response::{
    CommandComplete, EmptyQueryResponse, ErrorResponse, NoticeResponse, ReadyForQuery, SslResponse,
    TransactionStatus,
};
use pgwire::messages::startup::{
    Authentication, BackendKeyData, NegotiateProtocolVersion, ParameterStatus,
    PasswordMessageFamily, SecretKey, Startup,
};
use pgwire::messages::{
    DecodeContext, PgWireBackendMessage as B, PgWireFrontendMessage as F, ProtocolVersion,
    SslNegotiationMetaMessage,
};
use sqlparser::ast;

use super::Shared;
use super::access::Method;
use super::log::log;
use crate::auth::scram::{ScramError, ServerExchange, Verifier};
use crate::catalog::UserInfo;
use crate::sql::datum::format_value;
use crate::sql::error::{SqlError, code};
use crate::sql::params::{self, ParamType};
use crate::sql::plan::OutCol;
use crate::sql::settings::SERVER_VERSION;
use crate::sql::{Database, QueryResult, Session};
use crate::types::{DataType, Value};

/// The only SASL mechanism offered (no -PLUS: no TLS to bind to).
const SCRAM_MECHANISM: &str = "SCRAM-SHA-256";

/// Flush the output buffer once it holds this much.
const FLUSH_AT: usize = 64 * 1024;

/// Why a connection ended abnormally.
#[derive(Debug, thiserror::Error)]
pub enum ConnError {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("protocol violation: {0}")]
    Protocol(String),
}

type Result<T> = std::result::Result<T, ConnError>;

/// A prepared statement (Parse).
struct Prepared {
    sql: String,
    /// `None` for an empty query string.
    stmt: Option<ast::Statement>,
    /// Parameter type OIDs (0: unspecified), one per parameter.
    types: Vec<u32>,
}

/// Rows of a portal not sent yet (Execute with a row limit).
struct Pending {
    rows: VecDeque<Vec<Value>>,
    tag: String,
}

/// A bound statement (Bind).
struct Portal {
    sql: String,
    stmt: Option<ast::Statement>,
    formats: Vec<i16>,
    pending: Option<Pending>,
}

/// Serves one client until it disconnects.
/// Without a database (a standby) every client is refused after startup.
pub fn serve(db: Option<&Arc<Database>>, shared: &Shared, stream: TcpStream, peer: SocketAddr) {
    let mut c = Conn {
        stream,
        input: BytesMut::with_capacity(8192),
        out: BytesMut::with_capacity(8192),
        ctx: DecodeContext::default(),
    };
    match c.startup(db, shared, peer) {
        Ok(Some(mut session)) => {
            let pid = session.pid();
            log("LOG", Some(pid), &format!("connection from {peer}"));
            let r = c.run(&mut session, shared);
            shared.active.fetch_sub(1, Ordering::SeqCst);
            match r {
                Ok(()) => log("LOG", Some(pid), "disconnection"),
                Err(e) => log("LOG", Some(pid), &format!("disconnection: {e}")),
            }
        }
        Ok(None) => {}
        Err(e) => log("LOG", None, &format!("connection from {peer} failed: {e}")),
    }
}

struct Conn {
    stream: TcpStream,
    input: BytesMut,
    out: BytesMut,
    ctx: DecodeContext,
}

impl Conn {
    /// The next message (`None` at end of input).
    fn read(&mut self) -> Result<Option<F>> {
        loop {
            match F::decode(&mut self.input, &self.ctx) {
                Ok(Some(m)) => return Ok(Some(m)),
                Ok(None) => {}
                Err(e) => return Err(ConnError::Protocol(e.to_string())),
            }
            let mut chunk = [0u8; 8192];
            let n = self.stream.read(&mut chunk)?;
            if n == 0 {
                return Ok(None);
            }
            self.input.extend_from_slice(&chunk[..n]);
        }
    }

    fn send(&mut self, m: B) -> Result<()> {
        m.encode(&mut self.out)
            .map_err(|e| ConnError::Protocol(e.to_string()))?;
        if self.out.len() >= FLUSH_AT {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.stream.write_all(&self.out)?;
        self.out.clear();
        self.stream.flush()?;
        Ok(())
    }

    fn fatal(&mut self, code: &str, msg: &str) -> Result<()> {
        self.fatal_detail(code, msg, None)
    }

    fn fatal_detail(&mut self, code: &str, msg: &str, detail: Option<&str>) -> Result<()> {
        let mut fields = vec![
            (b'S', "FATAL".to_owned()),
            (b'V', "FATAL".to_owned()),
            (b'C', code.to_owned()),
            (b'M', msg.to_owned()),
        ];
        if let Some(d) = detail {
            fields.push((b'D', d.to_owned()));
        }
        self.send(B::ErrorResponse(ErrorResponse::new(fields)))?;
        self.flush()
    }

    fn error(&mut self, e: &SqlError) -> Result<()> {
        self.send(B::ErrorResponse(ErrorResponse::new(vec![
            (b'S', "ERROR".to_owned()),
            (b'V', "ERROR".to_owned()),
            (b'C', e.code.to_owned()),
            (b'M', e.message.clone()),
        ])))
    }

    fn ready(&mut self, session: &Session) -> Result<()> {
        let status = match session.status() {
            'T' => TransactionStatus::Transaction,
            'E' => TransactionStatus::Error,
            _ => TransactionStatus::Idle,
        };
        self.send(B::ReadyForQuery(ReadyForQuery::new(status)))?;
        self.flush()
    }

    /// A cancel request (a connection of its own, answered by closing it,
    /// as in PostgreSQL). Not subject to access.conf: the key is the
    /// credential. A wrong key is only logged.
    fn cancel_request(&mut self, db: Option<&Arc<Database>>, c: &CancelRequest) {
        // pgwire decodes the key as bytes; protocol 3.0 keys are 4 bytes
        // in network order, as BackendKeyData sent them.
        let key = match &c.secret_key {
            SecretKey::I32(k) => Some(*k),
            SecretKey::Bytes(b) => <[u8; 4]>::try_from(b.as_ref()).ok().map(i32::from_be_bytes),
        };
        let pid = u32::try_from(c.pid).ok();
        let (Some(db), Some(pid), Some(key)) = (db, pid, key) else {
            return;
        };
        if db.activity().interrupt_with_key(pid, key).is_none() {
            log(
                "LOG",
                None,
                &format!("no process {pid} with the key in a cancel request"),
            );
        } else if db.cancel_request(pid, key) {
            log("LOG", Some(pid), "statement canceled by cancel request");
        }
    }

    /// The startup handshake; `None` if the connection ends during it.
    fn startup(
        &mut self,
        db: Option<&Arc<Database>>,
        shared: &Shared,
        peer: SocketAddr,
    ) -> Result<Option<Session>> {
        let startup = loop {
            let Some(m) = self.read()? else {
                return Ok(None);
            };
            match m {
                F::SslNegotiation(SslNegotiationMetaMessage::PostgresSsl(_)) => {
                    // A one-byte answer, not a framed message.
                    self.send(B::SslResponse(SslResponse::Refuse))?;
                    self.flush()?;
                }
                F::SslNegotiation(SslNegotiationMetaMessage::PostgresGss(_)) => {
                    self.out.put_u8(b'N');
                    self.flush()?;
                }
                F::SslNegotiation(SslNegotiationMetaMessage::None) => {
                    self.ctx.awaiting_frontend_ssl = false;
                }
                F::CancelRequest(c) => {
                    self.cancel_request(db, &c);
                    return Ok(None);
                }
                F::Startup(s) => break s,
                _ => return Err(ConnError::Protocol("expected a startup message".into())),
            }
        };
        self.ctx.awaiting_frontend_startup = false;
        self.ctx.protocol_version = ProtocolVersion::PROTOCOL3_0;
        if startup.protocol_number_minor > 0 {
            let unsupported = startup
                .parameters
                .keys()
                .filter(|k| k.starts_with("_pq_."))
                .cloned()
                .collect();
            self.send(B::NegotiateProtocolVersion(NegotiateProtocolVersion::new(
                0,
                unsupported,
            )))?;
        }
        let params = &startup.parameters;
        let Some(user) = params.get("user").filter(|u| !u.is_empty()).cloned() else {
            self.fatal(
                code::INVALID_AUTHORIZATION,
                "no PostgreSQL user name specified in startup packet",
            )?;
            return Ok(None);
        };
        let database = params
            .get("database")
            .filter(|d| !d.is_empty())
            .cloned()
            .unwrap_or_else(|| user.clone());
        if shared.shutting_down.load(Ordering::SeqCst) {
            self.fatal("57P03", "the database system is shutting down")?;
            return Ok(None);
        }
        let Some(db) = db else {
            // PostgreSQL's wording for a standby with hot_standby = off.
            self.fatal_detail(
                "57P03",
                "the database system is not accepting connections",
                Some("Hot standby mode is disabled."),
            )?;
            return Ok(None);
        };
        if let Err(e) = db.accepting() {
            // A reader node before it can vouch for what it reads.
            self.fatal_detail(
                "57P03",
                "the database system is not yet accepting connections",
                Some(&e.to_string()),
            )?;
            return Ok(None);
        }
        let host = crate::server::config::canonical(peer.ip());
        let scram = match shared.access.rules().method(&user, peer.ip()) {
            Some(Method::Trust) => false,
            Some(Method::Scram) => true,
            found => {
                let what = if found.is_none() {
                    "no access.conf entry for"
                } else {
                    "access.conf rejects connection for"
                };
                self.fatal(
                    code::INVALID_AUTHORIZATION,
                    &format!("{what} host \"{host}\", user \"{user}\", database \"{database}\""),
                )?;
                log("LOG", None, &format!("rejected connection from {peer}"));
                return Ok(None);
            }
        };
        let Some(info) = self.authenticate(db, shared, scram, &user, peer)? else {
            return Ok(None);
        };
        if shared.active.fetch_add(1, Ordering::SeqCst) >= shared.cfg.max_connections {
            shared.active.fetch_sub(1, Ordering::SeqCst);
            self.fatal(
                code::TOO_MANY_CONNECTIONS,
                "sorry, too many clients already",
            )?;
            return Ok(None);
        }
        match self.open_session(db, &startup, &info, &database, peer) {
            Ok(Some(s)) => Ok(Some(s)),
            other => {
                shared.active.fetch_sub(1, Ordering::SeqCst);
                other
            }
        }
    }

    /// Checks the user and, under `scram`, the password; `None` if the
    /// connection was refused or ended.
    fn authenticate(
        &mut self,
        db: &Database,
        shared: &Shared,
        scram: bool,
        user: &str,
        peer: SocketAddr,
    ) -> Result<Option<UserInfo>> {
        let found = match db.lookup_user(user) {
            Ok(u) => u,
            Err(e) => {
                self.fatal(e.code, &e.message)?;
                return Ok(None);
            }
        };
        if scram {
            // An unknown user or one without a password gets a mock
            // exchange that fails like a wrong password: user names do
            // not leak (PostgreSQL does the same).
            let verifier = found
                .as_ref()
                .and_then(|u| u.password.as_deref())
                .and_then(Verifier::parse);
            let Some(outcome) = self.scram(verifier, user, &shared.mock_secret)? else {
                return Ok(None);
            };
            match outcome {
                Ok(()) => {}
                Err(ScramError::Failed) => {
                    let reason = match &found {
                        None => format!("Role \"{user}\" does not exist."),
                        Some(u) if u.password.is_none() => {
                            format!("User \"{user}\" has no password assigned.")
                        }
                        Some(_) => "Password does not match.".to_owned(),
                    };
                    log(
                        "LOG",
                        None,
                        &format!(
                            "password authentication failed for user \"{user}\" from {peer}: {reason}"
                        ),
                    );
                    self.fatal(
                        code::INVALID_PASSWORD,
                        &format!("password authentication failed for user \"{user}\""),
                    )?;
                    return Ok(None);
                }
                Err(e) => {
                    self.fatal(code::PROTOCOL_VIOLATION, &e.to_string())?;
                    return Ok(None);
                }
            }
        }
        let Some(info) = found else {
            self.fatal(
                code::INVALID_AUTHORIZATION,
                &format!("role \"{user}\" does not exist"),
            )?;
            return Ok(None);
        };
        if !info.can_login {
            self.fatal(
                code::INVALID_AUTHORIZATION,
                &format!("role \"{user}\" is not permitted to log in"),
            )?;
            return Ok(None);
        }
        Ok(Some(info))
    }

    /// The SASL SCRAM-SHA-256 exchange; `None` if the client left or
    /// broke the protocol.
    fn scram(
        &mut self,
        verifier: Option<Verifier>,
        user: &str,
        secret: &[u8],
    ) -> Result<Option<std::result::Result<(), ScramError>>> {
        let mut exchange = ServerExchange::new(verifier, user, secret);
        self.send(B::Authentication(Authentication::SASL(vec![
            SCRAM_MECHANISM.to_owned(),
        ])))?;
        self.flush()?;
        let Some(m) = self.password_message()? else {
            return Ok(None);
        };
        let first = m
            .into_sasl_initial_response()
            .map_err(|e| ConnError::Protocol(e.to_string()))?;
        if first.auth_method != SCRAM_MECHANISM {
            self.fatal(
                code::PROTOCOL_VIOLATION,
                "client selected an invalid SASL authentication mechanism",
            )?;
            return Ok(None);
        }
        let server_first = match exchange.client_first(first.data.as_deref().unwrap_or(&[])) {
            Ok(s) => s,
            Err(e) => return Ok(Some(Err(e))),
        };
        self.send(B::Authentication(Authentication::SASLContinue(
            server_first.into_bytes().into(),
        )))?;
        self.flush()?;
        let Some(m) = self.password_message()? else {
            return Ok(None);
        };
        let last = m
            .into_sasl_response()
            .map_err(|e| ConnError::Protocol(e.to_string()))?;
        match exchange.client_final(&last.data) {
            Ok(server_final) => {
                self.send(B::Authentication(Authentication::SASLFinal(
                    server_final.into_bytes().into(),
                )))?;
                Ok(Some(Ok(())))
            }
            Err(e) => Ok(Some(Err(e))),
        }
    }

    /// The next message, which must be a password-family message; `None`
    /// if the client left (psql does, to ask for the password).
    fn password_message(&mut self) -> Result<Option<PasswordMessageFamily>> {
        match self.read()? {
            None => Ok(None),
            Some(F::PasswordMessageFamily(m)) => Ok(Some(m)),
            Some(_) => {
                self.fatal(code::PROTOCOL_VIOLATION, "expected SASL response")?;
                Ok(None)
            }
        }
    }

    fn open_session(
        &mut self,
        db: &Arc<Database>,
        startup: &Startup,
        info: &UserInfo,
        database: &str,
        peer: SocketAddr,
    ) -> Result<Option<Session>> {
        let user = info.name.as_str();
        let mut session = db.session();
        session.set_identity(user, database);
        session.set_client_addr(&crate::server::config::canonical(peer.ip()).to_string());
        for (k, v) in &startup.parameters {
            match k.as_str() {
                "user" | "database" => {}
                "options" if v.trim().is_empty() => {}
                "replication" => {
                    self.fatal(
                        code::FEATURE_NOT_SUPPORTED,
                        "replication connections are not supported",
                    )?;
                    return Ok(None);
                }
                k if k.starts_with("_pq_.") => {}
                _ => {
                    if let Err(e) = session.set_parameter(k, v) {
                        self.fatal(e.code, &e.message)?;
                        return Ok(None);
                    }
                }
            }
        }
        self.send(B::Authentication(Authentication::Ok))?;
        let s = session.settings();
        let reported = [
            ("application_name", s.application_name.clone()),
            ("client_encoding", "UTF8".to_owned()),
            ("DateStyle", format!("ISO, {}", s.date_order)),
            ("default_transaction_read_only", "off".to_owned()),
            ("in_hot_standby", "off".to_owned()),
            ("integer_datetimes", "on".to_owned()),
            ("IntervalStyle", "postgres".to_owned()),
            (
                "is_superuser",
                if info.superuser { "on" } else { "off" }.to_owned(),
            ),
            ("server_encoding", "UTF8".to_owned()),
            ("server_version", SERVER_VERSION.to_owned()),
            ("session_authorization", user.to_owned()),
            ("standard_conforming_strings", "on".to_owned()),
            ("TimeZone", "UTC".to_owned()),
        ];
        for (n, v) in reported {
            self.send(B::ParameterStatus(ParameterStatus::new(n.to_owned(), v)))?;
        }
        let pid = i32::try_from(session.pid()).unwrap_or(i32::MAX);
        self.send(B::BackendKeyData(BackendKeyData::new(
            pid,
            SecretKey::I32(session.cancel_key()),
        )))?;
        self.ready(&session)?;
        Ok(Some(session))
    }

    /// The message loop after startup.
    fn run(&mut self, session: &mut Session, shared: &Shared) -> Result<()> {
        let mut statements: HashMap<String, Prepared> = HashMap::new();
        let mut portals: HashMap<String, Portal> = HashMap::new();
        // After an error in the extended protocol, messages up to Sync are
        // ignored.
        let mut skipping = false;
        loop {
            let Some(m) = self.read()? else {
                if shared.shutting_down.load(Ordering::SeqCst) {
                    let _ = self.fatal(
                        code::ADMIN_SHUTDOWN,
                        "terminating connection due to administrator command",
                    );
                }
                return Ok(());
            };
            if skipping && !matches!(m, F::Sync(_) | F::Terminate(_)) {
                continue;
            }
            let r = match m {
                F::Query(q) => {
                    self.simple_query(session, &q.query)?;
                    Ok(())
                }
                F::Parse(p) => self.parse(session, &mut statements, p),
                F::Bind(b) => self.bind(session, &statements, &mut portals, b),
                F::Describe(d) => self.describe(session, &statements, &portals, &d),
                F::Execute(e) => self.execute(session, &mut portals, &e),
                F::Close(c) => {
                    close(&mut statements, &mut portals, &c);
                    self.send(B::CloseComplete(CloseComplete::new()))?;
                    Ok(())
                }
                F::Flush(_) => {
                    self.flush()?;
                    Ok(())
                }
                F::Sync(_) => {
                    // Sync ends the group: its implicit transaction
                    // commits, or rolls back after an error (DESIGN r32).
                    if let Err(e) = session.end_group(!skipping) {
                        self.error(&e)?;
                    }
                    for n in session.take_warnings() {
                        self.notice(&n)?;
                    }
                    // pg_stat_activity: no longer in the implicit
                    // transaction.
                    session.end_statement();
                    skipping = false;
                    portals.remove("");
                    self.ready(session)?;
                    Ok(())
                }
                F::Terminate(_) => return Ok(()),
                other => {
                    let _ = self.fatal(
                        code::PROTOCOL_VIOLATION,
                        &format!("unexpected message {other:?}"),
                    );
                    return Err(ConnError::Protocol("unexpected message".into()));
                }
            };
            if let Err(e) = r {
                // Errors outside a statement (Bind, Describe, ...) also
                // fail the open block or roll back the implicit
                // transaction, as in PostgreSQL.
                if session.status() == 'T' {
                    let _ = session.fail_block();
                }
                self.error(&e)?;
                skipping = true;
            }
        }
    }

    fn simple_query(&mut self, session: &mut Session, sql: &str) -> Result<()> {
        session.begin_statement(sql);
        match session.parse_statements(sql) {
            Err(e) => self.error(&e)?,
            Ok(stmts) if stmts.is_empty() => {
                self.send(B::EmptyQueryResponse(EmptyQueryResponse::new()))?;
            }
            Ok(stmts) => {
                // The message's statements share an implicit transaction
                // (DESIGN r32).
                session.begin_group(stmts.len() > 1);
                let mut ok = true;
                for s in &stmts {
                    match session.run(s) {
                        Ok(r) => self.result(&r, Some(&[]), &[])?,
                        Err(e) => {
                            self.error(&e)?;
                            ok = false;
                            break;
                        }
                    }
                }
                if let Err(e) = session.end_group(ok) {
                    self.error(&e)?;
                }
                for n in session.take_warnings() {
                    self.notice(&n)?;
                }
            }
        }
        session.end_statement();
        self.ready(session)
    }

    /// Sends a statement's notices, rows, and completion. `describe`:
    /// also send RowDescription with these result formats (simple query).
    fn result(&mut self, r: &QueryResult, describe: Option<&[i16]>, formats: &[i16]) -> Result<()> {
        for n in &r.notices {
            self.notice(n)?;
        }
        if let Some(f) = describe
            && returns_rows(r)
        {
            self.send(B::RowDescription(row_description(&r.columns, f)))?;
        }
        for row in &r.rows {
            self.send(B::DataRow(data_row(row, formats)?))?;
        }
        self.send(B::CommandComplete(CommandComplete::new(r.tag.clone())))?;
        for (n, v) in &r.reports {
            self.send(B::ParameterStatus(ParameterStatus::new(
                n.clone(),
                v.clone(),
            )))?;
        }
        Ok(())
    }

    fn notice(&mut self, n: &str) -> Result<()> {
        let (severity, code, msg) = match n.split_once(": ") {
            Some(("WARNING", m)) => ("WARNING", "01000", m),
            Some(("NOTICE", m)) => ("NOTICE", "00000", m),
            _ => ("NOTICE", "00000", n),
        };
        self.send(B::NoticeResponse(NoticeResponse::new(vec![
            (b'S', severity.to_owned()),
            (b'V', severity.to_owned()),
            (b'C', code.to_owned()),
            (b'M', msg.to_owned()),
        ])))
    }

    fn parse(
        &mut self,
        session: &mut Session,
        statements: &mut HashMap<String, Prepared>,
        p: Parse,
    ) -> std::result::Result<(), SqlError> {
        let name = p.name.unwrap_or_default();
        if !name.is_empty() && statements.contains_key(&name) {
            return Err(SqlError::new(
                code::DUPLICATE_PREPARED_STATEMENT,
                format!("prepared statement \"{name}\" already exists"),
            ));
        }
        let mut stmts = session.parse_statements(&p.query)?;
        if stmts.len() > 1 {
            return Err(SqlError::new(
                code::SYNTAX_ERROR,
                "cannot insert multiple commands into a prepared statement",
            ));
        }
        let stmt = stmts.pop();
        let count = match &stmt {
            Some(s) => params::param_count(s)?,
            None => 0,
        };
        let mut types = p.type_oids;
        if types.len() < count {
            types.resize(count, 0);
        }
        statements.insert(
            name,
            Prepared {
                sql: p.query,
                stmt,
                types,
            },
        );
        self.send(B::ParseComplete(ParseComplete::new()))
            .map_err(io_to_sql)
    }

    fn bind(
        &mut self,
        session: &mut Session,
        statements: &HashMap<String, Prepared>,
        portals: &mut HashMap<String, Portal>,
        b: Bind,
    ) -> std::result::Result<(), SqlError> {
        let sname = b.statement_name.unwrap_or_default();
        let Some(p) = statements.get(&sname) else {
            return Err(SqlError::new(
                code::INVALID_SQL_STATEMENT_NAME,
                format!("prepared statement \"{sname}\" does not exist"),
            ));
        };
        if session.status() == 'E' {
            return Err(SqlError::new(
                code::IN_FAILED_SQL_TRANSACTION,
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        if b.parameters.len() != p.types.len() {
            return Err(SqlError::new(
                code::PROTOCOL_VIOLATION,
                format!(
                    "bind message supplies {} parameters, but prepared statement \"{sname}\" requires {}",
                    b.parameters.len(),
                    p.types.len()
                ),
            ));
        }
        let types: Vec<ParamType> = p.types.iter().map(|&o| ParamType::from_oid(o)).collect();
        let mut values = Vec::with_capacity(b.parameters.len());
        for (i, v) in b.parameters.iter().enumerate() {
            values.push(match v {
                None => None,
                Some(bytes) => Some(match format_of(&b.parameter_format_codes, i) {
                    1 => params::decode_binary(types[i], bytes)?,
                    _ => String::from_utf8(bytes.to_vec()).map_err(|_| {
                        SqlError::new(
                            code::CHARACTER_NOT_IN_REPERTOIRE,
                            "invalid byte sequence for encoding \"UTF8\"",
                        )
                    })?,
                }),
            });
        }
        let stmt = match &p.stmt {
            Some(s) => Some(params::substitute(s, &values, &types)?),
            None => None,
        };
        portals.insert(
            b.portal_name.unwrap_or_default(),
            Portal {
                sql: p.sql.clone(),
                stmt,
                formats: b.result_column_format_codes,
                pending: None,
            },
        );
        self.send(B::BindComplete(BindComplete::new()))
            .map_err(io_to_sql)
    }

    fn describe(
        &mut self,
        session: &mut Session,
        statements: &HashMap<String, Prepared>,
        portals: &HashMap<String, Portal>,
        d: &Describe,
    ) -> std::result::Result<(), SqlError> {
        let name = d.name.clone().unwrap_or_default();
        let (stmt, formats) = if d.target_type == b'S' {
            let Some(p) = statements.get(&name) else {
                return Err(SqlError::new(
                    code::INVALID_SQL_STATEMENT_NAME,
                    format!("prepared statement \"{name}\" does not exist"),
                ));
            };
            // Unspecified parameter types are reported as text.
            let oids = p
                .types
                .iter()
                .map(|&o| if o == 0 { 25 } else { o })
                .collect();
            self.send(B::ParameterDescription(ParameterDescription::new(oids)))
                .map_err(io_to_sql)?;
            let types: Vec<ParamType> = p.types.iter().map(|&o| ParamType::from_oid(o)).collect();
            let probe = match &p.stmt {
                Some(s) => Some(params::substitute(s, &vec![None; types.len()], &types)?),
                None => None,
            };
            (probe, Vec::new())
        } else {
            let Some(p) = portals.get(&name) else {
                return Err(SqlError::new(
                    code::INVALID_CURSOR_NAME,
                    format!("portal \"{name}\" does not exist"),
                ));
            };
            (p.stmt.clone(), p.formats.clone())
        };
        let cols = match &stmt {
            Some(s) => session.describe(s)?,
            None => None,
        };
        let m = match cols {
            Some(c) => B::RowDescription(row_description(&c, &formats)),
            None => B::NoData(NoData::new()),
        };
        self.send(m).map_err(io_to_sql)
    }

    fn execute(
        &mut self,
        session: &mut Session,
        portals: &mut HashMap<String, Portal>,
        e: &Execute,
    ) -> std::result::Result<(), SqlError> {
        let name = e.name.clone().unwrap_or_default();
        let Some(p) = portals.get_mut(&name) else {
            return Err(SqlError::new(
                code::INVALID_CURSOR_NAME,
                format!("portal \"{name}\" does not exist"),
            ));
        };
        let limit = usize::try_from(e.max_rows).ok().filter(|&n| n > 0);
        if p.pending.is_none() {
            let Some(stmt) = &p.stmt else {
                return self
                    .send(B::EmptyQueryResponse(EmptyQueryResponse::new()))
                    .map_err(io_to_sql);
            };
            session.begin_statement(&p.sql);
            session.begin_group(false);
            let r = session.run(stmt);
            session.end_statement();
            let r = r?;
            for n in &r.notices {
                self.notice(n).map_err(io_to_sql)?;
            }
            for (k, v) in &r.reports {
                self.send(B::ParameterStatus(ParameterStatus::new(
                    k.clone(),
                    v.clone(),
                )))
                .map_err(io_to_sql)?;
            }
            p.pending = Some(Pending {
                rows: r.rows.into(),
                tag: r.tag,
            });
        }
        let formats = p.formats.clone();
        let Some(pending) = p.pending.as_mut() else {
            return Err(SqlError::internal("portal without results"));
        };
        let n = limit.unwrap_or(pending.rows.len()).min(pending.rows.len());
        let batch: Vec<Vec<Value>> = pending.rows.drain(..n).collect();
        let done = pending.rows.is_empty();
        let tag = if pending.tag.starts_with("SELECT") {
            format!("SELECT {n}")
        } else {
            pending.tag.clone()
        };
        for row in &batch {
            let dr = data_row(row, &formats).map_err(io_to_sql)?;
            self.send(B::DataRow(dr)).map_err(io_to_sql)?;
        }
        if done {
            p.pending = None;
            p.stmt = None;
            return self
                .send(B::CommandComplete(CommandComplete::new(tag)))
                .map_err(io_to_sql);
        }
        self.send(B::PortalSuspended(PortalSuspended::new()))
            .map_err(io_to_sql)
    }
}

fn close(
    statements: &mut HashMap<String, Prepared>,
    portals: &mut HashMap<String, Portal>,
    c: &Close,
) {
    let name = c.name.clone().unwrap_or_default();
    if c.target_type == b'S' {
        statements.remove(&name);
    } else {
        portals.remove(&name);
    }
}

fn io_to_sql(e: ConnError) -> SqlError {
    SqlError::new(code::PROTOCOL_VIOLATION, e.to_string())
}

/// Whether a result carries rows (and so a RowDescription).
fn returns_rows(r: &QueryResult) -> bool {
    !r.columns.is_empty() || r.tag.starts_with("SELECT")
}

/// The format code of column or parameter `i` (none: text; one: all).
fn format_of(codes: &[i16], i: usize) -> i16 {
    match codes {
        [] => 0,
        [one] => *one,
        many => many.get(i).copied().unwrap_or(0),
    }
}

fn row_description(cols: &[OutCol], formats: &[i16]) -> RowDescription {
    RowDescription::new(
        cols.iter()
            .enumerate()
            .map(|(i, c)| {
                let size = match c.ty.fixed_len() {
                    Some(n) => i16::try_from(n).unwrap_or(-1),
                    None => -1,
                };
                let typmod = match c.ty {
                    DataType::Varchar(Some(n)) => i32::try_from(n).map_or(-1, |n| n + 4),
                    DataType::Numeric(Some((p, s))) => crate::types::numeric::typmod_encode(p, s),
                    _ => -1,
                };
                FieldDescription::new(
                    c.name.clone(),
                    0,
                    0,
                    c.ty.oid(),
                    size,
                    typmod,
                    format_of(formats, i),
                )
            })
            .collect(),
    )
}

fn data_row(row: &[Value], formats: &[i16]) -> Result<DataRow> {
    let mut data = BytesMut::new();
    for (i, v) in row.iter().enumerate() {
        let bytes: Option<Vec<u8>> = if format_of(formats, i) == 1 {
            binary(v)
        } else {
            format_value(v).map(String::into_bytes)
        };
        match bytes {
            None => data.put_i32(-1),
            Some(b) => {
                let len = i32::try_from(b.len())
                    .map_err(|_| ConnError::Protocol("value too large".into()))?;
                data.put_i32(len);
                data.extend_from_slice(&b);
            }
        }
    }
    let n = i16::try_from(row.len()).map_err(|_| ConnError::Protocol("too many columns".into()))?;
    Ok(DataRow::new(data, n))
}

/// PostgreSQL's binary send format of a value.
fn binary(v: &Value) -> Option<Vec<u8>> {
    Some(match v {
        Value::Null => return None,
        Value::Int4(x) => x.to_be_bytes().to_vec(),
        Value::Int8(x) | Value::Timestamp(x) => x.to_be_bytes().to_vec(),
        Value::Bool(b) => vec![u8::from(*b)],
        Value::Float8(f) => f.to_be_bytes().to_vec(),
        Value::Text(s) => s.as_bytes().to_vec(),
        Value::Numeric(n) => n.to_binary(),
    })
}
