# Implementation notes

Items found during implementation that are not (yet) decisions in
`DESIGN.md`. Each one should be resolved in chat review and, once settled,
moved into `DESIGN.md`.

## Open

### Telling readers from standbys in pg_stat_replication (step 19)

A reader shows as a row with state 'streaming', sync_state 'async',
flush_lsn = replay_lsn (DESIGN r27). Nothing tells it from a standby yet:
open whether to add a column or a state value. The step 18-22 details
that were here moved into `DESIGN.md` as r26-r30.

### Catalog views and SHOW TABLES/DESCRIBE (step 26, proposed for DESIGN)

Chosen by recommendation; to move into `DESIGN.md` once approved.

- Views under Tidemark's own prefix `tm_` (computed when queried, like
  pg_stat_*): `tm_tables(table_oid, table_name, system, column_count,
  size_bytes)`, `tm_columns(table_name, position, column_name, data_type,
  not_null, default_value)`, `tm_indexes(index_oid, index_name, table_name,
  columns, is_unique, is_primary, size_bytes)`, `tm_constraints(
  constraint_name, table_name, constraint_type, columns, definition)`,
  `tm_users(user_oid, user_name, superuser, can_login, has_password)`.
  `sys_*` stays the storage layout; `tm_*` is the user-facing interface
  (Oracle: base tables obj$/col$ vs DBA_/USER_ views; PG: pg_class plus
  information_schema; MySQL: information_schema only). Not `sys_tables`
  etc.: one letter from `sys_constraint`/`sys_index` is too easy to mix up.
- tm_users is readable by everyone and has no verifier (sys_user stays
  superuser-only), as PG's pg_roles over pg_authid.
- Catalog views read with the statement's MVCC snapshot, so uncommitted
  DDL of the own transaction shows (PG same; Oracle's dictionary has no
  transactional DDL).
- size_bytes is blocks × 8192 from the file (NULL if the file cannot be
  read); no free-space accounting.
- View names are reserved: CREATE TABLE/INDEX with one fails 42P07 (before
  this, `CREATE TABLE pg_locks` succeeded and the view hid the table).
- SHOW TABLES (user tables, one column `table_name`, sorted), DESCRIBE /
  DESC t and SHOW COLUMNS FROM|IN t (`column_name, data_type, not_null,
  default_value`; a system view describes its columns). Bound in the
  binder as constant queries over the same rows as the tm_* views, so the
  extended protocol's Describe and reader nodes work; the table is locked
  AccessShare as a SELECT would (a missing one is 42P01). Tag is
  `SELECT n`. LIKE/STARTS WITH/LIMIT, FULL/EXTENDED, SHOW TABLES FROM,
  and EXPLAIN t are 0A000; `DESCRIBE TABLE t` is a syntax error
  (sqlparser takes it only in Snowflake's dialect). MySQL is the model
  (SHOW TABLES/DESCRIBE); PG has only psql's \dt/\d, Oracle SQL*Plus
  DESCRIBE.
- No schema-qualified names (`information_schema.tables`, `pg_catalog.*`):
  psql's `\d` still does not work; revisit when GUI tool compatibility is
  needed (DESIGN r32).

### Statement cancel and statement_timeout (step 27, proposed for DESIGN)

Chosen by recommendation; to move into `DESIGN.md` once approved
(replaces r15's "CancelRequest is accepted and the connection closed"
and "statement_timeout (0 only)").

- Each session owns an `Interrupt` (`src/interrupt.rs`): a cancel flag
  and a statement deadline. Code that runs long polls it at safe points
  and fails with 57014 "canceling statement due to user request" /
  "... due to statement timeout"; the error then aborts the statement like
  any other (a block fails, an implicit transaction rolls back). PG: the
  same messages via SIGINT / SIGALRM and CHECK_FOR_INTERRUPTS. No signals
  or timer thread here: another thread sets the flag, and the deadline is
  compared with the clock when polled (one atomic load + `Instant::now`).
- Safe points: each heap page of a sequential scan, each TID of an index
  scan (and every 1024 entries while collecting the range), every 1024
  inner rows of a nested loop, pg_sleep, and every lock wait (table, row
  via xid, key). Lock waits wake on cancel through
  `LockManager::wake_all` and bound their wait by the statement deadline.
  Commit is never interrupted.
- A cancel applies from the arrival of a query message to ReadyForQuery
  (simple query: the message; extended: each Execute). A cancel while idle
  is ignored, and a span counter makes a late cancel never hit the next
  statement (PG has this race; it ignores cancels while reading a
  command).
- statement_timeout is per statement, also within a multi-statement
  simple query (PG 13+). Extended protocol: per Execute (PG starts it at
  the first Parse/Bind and stops at Execute completion or Sync; here
  Parse/Bind/Describe are not timed). Settable by SET and in
  `tidemark.conf` (`statement_timeout`, default 0).
- CancelRequest: the cancel key in BackendKeyData is 4 random bytes from
  /dev/urandom per session, compared in constant time. The request is
  answered by closing the connection (PG same) and is not subject to
  access.conf (the key is the credential; PG same). A wrong key or pid is
  only logged. Standbys (no sessions) ignore it.
- `SELECT pg_cancel_backend(pid)` with an integer literal (no
  `... FROM pg_stat_activity` form yet: it is a statement, not an
  expression). A superuser cancels any session; others only sessions of
  their own user (PG also allows pg_signal_backend members; no role
  membership here). True if the session exists, even idle (PG: the signal
  was sent); unknown pid gives false with PG's WARNING.
- A commit waiting for a synchronous standby (sync / sync_strict) stops
  waiting on cancel or statement timeout: the commit stays (it is in the
  local WAL) and the client gets WARNING "canceling wait for synchronous
  replication due to user request|statement timeout; the transaction has
  already committed locally, but might not have been replicated to the
  standby" (PG: same text, as WARNING + DETAIL, and "user request" for
  both). The cancel is consumed, so later statements of the message run.
  The group's implicit commit gets its own statement_timeout window and
  is cancellable also at an extended-protocol Sync. This replaces DESIGN
  r24's "no statement cancel: only a standby releases a sync_strict wait".
- CREATE INDEX checks between heap pages of the build (a cancel rolls
  back the index), VACUUM between pages of the prune pass and before the
  index pass (not after: once index entries go, the pass finishes).
  Autovacuum is not cancelled by conflicting lock requests (unchanged).
- pg_sleep(seconds) as a top-level `SELECT pg_sleep(n)` with a numeric
  literal (returns void shown as ''); used by tests and for comparison.
- Oracle: ALTER SYSTEM CANCEL SQL 'sid,serial#' and Resource Manager
  limits (MAX_EST_EXEC_TIME, CANCEL_SQL); MySQL: KILL QUERY and
  max_execution_time (SELECT only).

### Packaging (step 28, proposed for DESIGN)

Chosen by recommendation; to move into `DESIGN.md` once approved.

- `make` builds a fully static binary for x86_64-unknown-linux-musl
  (static-pie, no shared libraries; runs on any x86_64 Linux whatever its
  glibc). The only C in the build is psm's assembly (sqlparser's stack
  guard), assembled by the host gcc (`CC_x86_64_unknown_linux_musl=gcc`),
  so no musl toolchain is needed beyond `rustup target add`.
  Rejected: static glibc (`+crt-static` on the gnu target) needs
  glibc-static and glibc warns about static NSS use.
- `make native` builds against the host glibc. musl's malloc is slower
  under many threads; the comparison benchmarks (step 29) use native. No
  custom allocator (jemalloc/mimalloc would need a C toolchain for musl
  and a dependency).
- `make install` (PREFIX, DESTDIR; no cargo, so build as a user and
  install as root): bin/tidemark (stripped), share/tidemark/
  tidemark.service, share/doc/tidemark/SETUP.md. `make install-native`,
  `make uninstall`, `make check` (the four completion checks), `make dist`
  (tarball of the same layout, unit pointing at /usr/local/bin).
- systemd unit sample (`packaging/tidemark.service`): Type=simple,
  dedicated user, data in /var/lib/tidemark/data, SIGTERM stop with 60s
  timeout (checkpoint), logs on stderr to journald, Restart=on-failure,
  basic hardening. No reload (access.conf is re-read per connection; other
  settings need a restart). No sd_notify (Type=notify) yet.
- PG ships distro packages (postgresql-N-server, pg_ctl, systemd units
  per version); Oracle an installer (OUI/runInstaller) and dbca; MySQL
  tarballs and distro packages with mysqld.service. Tidemark: one static
  file, like CockroachDB or etcd.

## Constraints to enforce later

### Buffer pool size vs. concurrent pins

- The clock hand is shared by all sweepers, so a thread's consecutive steps
  are not consecutive frames. With a pool barely larger than the number of
  concurrent pins, the PG give-up rule can report Exhausted while an
  unpinned frame exists (observed in tests with frames == threads).
- PostgreSQL has the same property and relies on shared_buffers being much
  larger than the number of concurrent pins.
- Done in step 13 (DESIGN r15): the server refuses to start unless
  shared_buffers >= max_connections × 16 + 64 pages. The 16 pins per
  session is an estimate, not a measured bound.
  Tests size pools as `threads × max pins per thread + slack` and treat
  Exhausted under that sizing as a failure.
