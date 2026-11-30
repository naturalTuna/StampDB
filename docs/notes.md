# Implementation notes

Items found during implementation that are not (yet) decisions in
`DESIGN.md`. Each one should be resolved in chat review and, once settled,
moved into `DESIGN.md`.

## Open

### Buffer pool: no victim because every flush was deferred (ha mode)

- Where: `BufferPool::get_victim` (src/buffer/pool.rs).
- Current behavior: when `FlushControl::may_flush` refuses, the frame is
  skipped and counts as unusable in the clock-sweep. After `n` consecutive
  unusable frames, `BufferError::Exhausted` is returned (PostgreSQL's
  `StrategyGetBuffer` give-up rule).
- Single mode: `SingleModeFlush` never defers, so Exhausted only comes from
  pins. This behavior is kept.
- ha mode (flush constraint, step 20): deferral happens when a page's LSN is
  ahead of some reader's replay LSN. Open question: on "no victim because of
  deferral", should the writer
  - (a) return Exhausted (current),
  - (b) wait for readers to catch up (needs a wait bound / timeout policy), or
  - (c) drop the lagging reader from the cluster and retry (ties into the
    "reader lag limit" in `ha_and_backup_design`)?
- Decide before step 20.

### Step 15 wrap-up: pg_stat_replication and lagging standbys (proposed DESIGN r21)

Implemented with the recommendation; to be moved into DESIGN.md
([WAL 스트리밍 복제]) after review.

- pg_stat_replication (primary): one row per connected standby, computed
  from the sender state when queried. Columns: pid (sender number, in
  place of PG's walsender pid), application_name (name in the start
  request), client_addr, client_port, state ('streaming'), sent_lsn,
  write_lsn, flush_lsn, replay_lsn, sync_state ('async'). LSNs are text
  (`X/Y`, like pg_current_wal_lsn(); no pg_lsn type). write_lsn equals
  flush_lsn (the receiver reports append and flush together). A
  connection before its start request shows state 'startup' with NULL
  LSNs (PG lists walsenders in startup too). Senders do not
  appear in pg_stat_activity (PG lists them). Empty on a standby.
- Lagging standby: a running standby does not switch its WAL source to the
  archive when the primary answers "already been removed"; the receiver
  keeps retrying every wal_retrieve_retry_interval (logged once per
  distinct error). With an archive path, restarting the standby lets its
  startup replay catch up from the archive; without one, rebuild it from a
  new base backup. PG's startup process alternates between streaming and
  restore_command, which needs a state machine reconciling the receiver's
  local WAL end with restored segments; a restart gives the same result in
  step 15.
- Standby-side archiving stays deferred (as DESIGN r20 says).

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
