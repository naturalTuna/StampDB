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
