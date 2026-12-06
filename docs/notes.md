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

### Timeline switch on a standby: wording of DESIGN r22 (step 16)

- Where: `Standby::start`, `fork_segment`, `Wal::open_on`, WAL sender.
- r22 says the standby copies "the local WAL up to its end into the new
  timeline's segment" and that the sender sends History "before the WAL".
- Implemented: the copy is made only when the local WAL ends inside the
  segment where the new timeline began. A standby that ends in an earlier
  segment keeps appending to the ancestor timeline's files until that
  segment, which is where the history has every reader look (and what
  PostgreSQL's walreceiver does). The sender closes the connection after
  History; the standby connects again on the new timeline.
- Proposal: reword those two sentences of r22 accordingly (r24).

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
