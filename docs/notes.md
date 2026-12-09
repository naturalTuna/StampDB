# Implementation notes

Items found during implementation that are not (yet) decisions in
`DESIGN.md`. Each one should be resolved in chat review and, once settled,
moved into `DESIGN.md`.

## Open

### Step 25 design: SCRAM-SHA-256, users, access rules (chosen by recommendation)

To be moved into `DESIGN.md` ([인증과 접속], replacing "trust만") once
reviewed. Compared with PG (pg_authid + pg_hba.conf), Oracle (data
dictionary users + listener valid-node checking) and MySQL (user@host
accounts).

- Module `auth` (new top-level: used by both `sql` and `server`):
  SCRAM-SHA-256 (RFC 5802/7677) server side, PBKDF2-HMAC-SHA256, base64,
  random bytes from /dev/urandom. Only SCRAM-SHA-256 is offered (no -PLUS:
  no TLS, so no channel binding; gs2 flag `p` is refused, `n`/`y` accepted).
  No MD5, no cleartext password method.
- Stored verifier in PG's exact format
  `SCRAM-SHA-256$<iter>:<salt b64>$<StoredKey b64>:<ServerKey b64>`,
  4096 iterations, 16-byte salt (PG defaults), so verifiers can be moved
  between PG and Tidemark. A PASSWORD string that already parses as a
  verifier is stored as is (PG does the same).
- Limitation: no SASLprep. libpq SASLpreps the password, so non-ASCII
  passwords that NFKC changes would not match; ASCII passwords are exact.
- Catalog `sys_user` (rel 1260, PG pg_authid's OID): oid, usename,
  usesuper, usecanlogin, passwd (NULL = no password); unique index on
  usename (2676). initdb creates the bootstrap superuser (oid 10, like PG)
  named by `--username` (default: $USER, else `tidemark`), password from
  `--pwfile`. The bootstrap user cannot be dropped.
- SQL: CREATE ROLE/USER (USER implies LOGIN), ALTER ROLE/USER (PASSWORD,
  SUPERUSER, LOGIN), DROP ROLE/USER [IF EXISTS]. Only superusers manage
  roles (42501); a user may change their own password. No GRANT/table
  privileges: every login role has full DML/DDL (comparison point: PG has
  per-object ACLs). tidemark_base_backup() and pg_switch_wal() require
  superuser. Dropping the current user is refused (PG wording).
- Access rules file `<dir>/access.conf` replaces `allowed_clients`:
  lines `<user|all> <address|all|loopback> <trust|scram-sha-256|reject>`,
  first match wins, no match is 28000. The file is re-read when its mtime
  changes (no reload signal needed); an invalid new version is logged and
  the previous rules stay. initdb writes `all loopback trust` and
  `all all scram-sha-256`; `initdb --auth scram-sha-256` (needs --pwfile)
  makes loopback scram too.
- Connection: the user must exist and be able to log in (28000 `role "x"
  does not exist` / `role "x" is not permitted to log in`) under trust;
  under scram an unknown user or one without a password goes through a
  mock exchange (salt derived from a per-process secret) and fails with
  28P01 `password authentication failed for user "x"`, so user names do
  not leak. The reason is logged, not sent. is_superuser and
  session_authorization report the real role.
- Existing data directories have no sys_user: re-run initdb (no catalog
  upgrade path).

### Telling readers from standbys in pg_stat_replication (step 19)

A reader shows as a row with state 'streaming', sync_state 'async',
flush_lsn = replay_lsn (DESIGN r27). Nothing tells it from a standby yet:
open whether to add a column or a state value. The step 18-22 details
that were here moved into `DESIGN.md` as r26-r30.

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
