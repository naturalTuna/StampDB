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

### Archive: a restored cluster can collide with another one's segments

- Where: `backup::archiver::archive_pass` (skips a segment the archive
  already has with the full size) and the new timeline chosen at the end
  of archive recovery (`max(current, archive's max) + 1`).
- Problem: `mydb restore` without `--archive` cannot see the archive, so
  two restores of the same backup can both fork timeline 2. If both then
  run with archive_mode=on into the same archive, the second one's
  segments are skipped as "already archived" and silently lost from the
  archive (observed in a manual test, step 14).
- PostgreSQL has the same exposure and documents that archive_command
  must refuse to overwrite an existing file (`test ! -f`).
- Options: (a) compare contents and log an error instead of skipping when
  they differ (the archiver then stops advancing the floor, so the WAL
  stays local); (b) record the archive path in the control file at
  restore and always consult it; (c) keep as is and document.
- Recommendation: (a), small and makes the failure visible. Decide in
  chat review.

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
