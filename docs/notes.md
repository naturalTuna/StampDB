# Implementation notes

Items found during implementation that are not (yet) decisions in
`DESIGN.md`. Each one should be resolved in chat review and, once settled,
moved into `DESIGN.md`.

## Open

### Reader promotion (step 22) — proposals for DESIGN

Chosen by recommendation; to be moved into `DESIGN.md` (r30) when the
user says so. Compared with PolarDB for PostgreSQL (online promote of a
replica on the shared storage) and Oracle RAC (instance recovery by a
surviving instance).

- What a promotion is: the witness orders a reader to lead the next
  epoch; the reader ends reader mode and starts as a writer in the same
  process, on the same shared directory, under the lease that came with
  the order. The start is the normal one: crash recovery from the control
  file's redo point, then the end-of-recovery checkpoint (like the
  promoted standby, r22, which also goes through the normal start).
  Trade-off: PolarDB keeps the replica's buffer pool and only replays the
  WAL it has not applied (faster); here the RTO is the crash recovery
  time (bounded by the checkpoint distance), and nothing new can go
  wrong that a writer restart does not already exercise.
- No new timeline: the shared WAL has one history and the new writer
  continues it where recovery ends. A standby of the old writer stays a
  valid prefix and follows the new writer without a timeline switch.
  (PolarDB's promote of a shared-storage replica keeps the timeline too;
  a PG standby promotion forks one because its WAL may diverge.)
- Fencing is r25 unchanged: the witness orders the promotion only after
  the old leader's lease and margin have run out, and a writer that was
  frozen aborts at its next write. The shared control file now really is
  the shared record of the epoch (DESIGN: "공유 control 파일").
- Epoch in the WAL: a writer under a lease logs an EPOCH record (Xlog
  rmgr, info 4, main data = epoch u64 LE, nothing to redo) at every
  start, after recovery and before the end-of-recovery checkpoint. At
  every start rather than only when the epoch changes: there is then no
  crash window between the control file write and the record. A reader
  keeps the highest epoch it has seen (control file at its start, then
  the records). Use (unit 4): a reader does not count itself attached to
  a writer whose epoch is older than that — a frozen old writer that
  wakes up still answers on the network until its next write aborts it.
- Candidates at the witness: a reader heartbeats like a standby, with
  its role. A reader is always eligible (the shared storage has every
  commit; the sync list is about standbys' private WAL) and is preferred:
  a standby is promoted only when no reader has heartbeated within one
  lease time. Among readers the first to ask after the expiry wins (they
  would recover the same WAL). A reader heartbeats from its start, also
  before it is attached or has snapshots: its promotion does not use its
  reader state.
  If the shared storage itself is broken while readers are alive, a
  reader is promoted first and fails; the standby follows after that
  reader's lease has run out as well. For that the witness keeps the old
  leader's sync list across a reader's promotion until the reader's
  first renewal, which the reader sends before it writes anything
  (unit 3): a reader that never renewed has committed nothing the
  standby lacks.
  The role travels in the heartbeat: `Beat{name, flushed, reader}`.
  A clean shutdown of the writer (resign) hands over to a reader at
  once, like to a synchronous standby (r25).
- The promoted reader (unit 3): it confirms the order with a renewal
  before it writes anything (a failure ends the process; the witness
  orders it or another candidate again), then starts the lease keeper,
  ends its sessions and listener, and runs the writer start with the
  settings it has as a reader. So every node of a shared-storage
  cluster carries a writer's settings (max_wal_senders,
  replication_port) in its own settings file. Sessions of the reader are
  disconnected (PolarDB keeps them; here the process starts over).
- Finding the new writer (unit 4): primary_address takes a list; a
  reader or standby tries the addresses in turn (libpq's multi-host
  connection strings; no address registry at the witness).
  Each attempt starts with the address after the last one used, so a
  node that accepts connections without being the writer does not hide
  the others. The writer's epoch travels in every `Keepalive`; the
  reader checks it at each keepalive and, while attached, every 10 ms
  against the newest epoch in its WAL, and leaves a writer that is
  older. A standby does not look at it (its WAL comes from the
  connection, not from storage a stale writer could not write to).
  Not closed: a reader that has not read the new EPOCH record yet may
  attach to the woken old writer; its first report makes that writer
  log the running transactions, which is the write that aborts it.
- The old writer: started again as a writer it is refused by the
  witness (another leader); it joins again with `--role reader`.
- Units: (1) EPOCH record and the reader's writer epoch; (2) witness:
  reader heartbeats and preference; (3) reader process: heartbeats,
  promotion in the same process, process test with kill -9; (4) other
  readers and the standby follow the new writer (address list, epoch
  check), frozen-writer test; (5) process test of a standby following
  the promoted reader on the same timeline, docs. All done.

### Reader snapshots and xmin feedback (step 21) — proposals for DESIGN

Chosen by recommendation; to be moved into `DESIGN.md` when the user says
so. Compared with PostgreSQL hot standby (KnownAssignedXids,
hot_standby_feedback) and PolarDB (the same mechanism on shared storage).

- Running-transactions record (unit 1, done): Xact rmgr, info 3, no block,
  main data `next_xid u64 | count u32 | xids u64...`. Nothing to redo;
  recovery and standbys read over it. Logged
  - by every checkpoint right after its redo point is set (also the
    end-of-recovery and shutdown checkpoints; PostgreSQL skips it at
    shutdown and treats that checkpoint as "nothing runs"), so a reader
    starting from the control file's redo point reads one first;
  - by the checkpointer every 15 s (`running_xacts_interval`, not a
    setting yet; PostgreSQL's LOG_SNAPSHOT_INTERVAL_MS, there in the
    background writer) if WAL was inserted since the last one, flushed;
  - unit 4: when a reader attaches (see "ready" below).
  Always logged, also without readers (no wal_level): one small record
  per checkpoint.
  The list is taken without holding back commits (as in PostgreSQL), so
  a listed xid may have its COMMIT/ABORT record before the list's record.
- Known xids on the reader (unit 2): `next` (one past the highest xid
  seen) and the set of xids taken as running, kept by the thread that
  follows the WAL:
  - a record with xid >= `next` adds every xid from `next` up to it,
    before the record is applied (PostgreSQL's
    RecordKnownAssignedTransactionIds);
  - COMMIT/ABORT removes the xid, after the commit log page was changed
    (status looks at the set first, then at the commit log, as on the
    writer);
  - a running-transactions record removes every known xid below its
    `next_xid` that it does not list (finished, or lost in a writer
    crash; PostgreSQL only prunes below the oldest running xid), and
    never adds a listed one once the set is ready.
  A snapshot is a copy of that: xmax = `next`, running = the set.
- Ready: the set starts from the first running-transactions record the
  reader meets while it is safe (attached, and replayed up to the safe
  point of step 20): listed xids whose commit log status is still in
  progress, plus the xids at or above the list's `next_xid` seen since
  the start. The commit log is exact only then: before the safe point
  its pages on disk may be from the reader's future. So that this does
  not take up to 15 s, the writer logs the running transactions when a
  reader has joined (unit 4).
  Rejected: holding the running set's lock over the commit record's
  insert so that the list is exact (the commit log page may need I/O
  under that lock).
- Transaction manager of a reader (unit 2): the `TransactionManager`
  trait over the known xids and the commit log read through the reader's
  pool. Assigning an xid is an error. Status: known running → in
  progress; else the commit log; in progress there and below `next` →
  aborted (as after a crash).
- Queries on a reader (unit 3): the SQL layer runs on a reader's pool and
  transaction manager, read-only. Writes, DDL, VACUUM, base backup fail
  with 25006 (PostgreSQL: "cannot execute INSERT in a read-only
  transaction"). Clients are accepted once the reader is safe and ready,
  otherwise 57P03 as before; a statement on a reader that is no longer
  safe fails. A page found on disk newer than the replay position while
  serving (`future_reads`) is an error for that statement instead of a
  count. Hint bits set on a reader stay in memory (read-only pool).
  Done (unit 3), with these details chosen while implementing:
  - a statement refused or failed because the reader cannot vouch for
    its pages gets 57P03 (cannot_connect_now) as an ERROR and fails an
    open block; PostgreSQL has no such state (its standby replays
    eagerly), 57P03 tells a client to retry or go elsewhere;
  - the check is per statement: safe and with snapshots before it
    starts, still safe and no future read (the reader's count, shared
    by its sessions) when it ends; results are collected before they
    are sent, so nothing read in between reaches the client;
  - 25006 wording is PostgreSQL's for every refused command, also
    VACUUM and the WAL functions (PostgreSQL words those "cannot
    execute VACUUM during recovery" / 55000 "recovery is in progress");
  - pg_current_wal_lsn() on a reader returns its replay position
    (PostgreSQL: an error during recovery, pg_last_wal_replay_lsn()).
- xmin feedback (unit 4): the reader's `Feedback` carries its xmin: the
  smallest xmin of its open snapshots, or the oldest known running xid
  (`next` if none). The writer's sender keeps it in the running set's
  registered xmins under the reader's connection and drops it when the
  connection ends, so vacuum and autovacuum on the writer respect it
  (hot_standby_feedback = on, always; no slot, so nothing holds while
  the reader is away).
  Done (unit 4), with these details chosen while implementing:
  - `Feedback` has a third field `xmin` (u64, 0 = none: a standby, or a
    reader without snapshots yet); the reader sends it again whenever it
    changes (at most every 10 ms, with its replay position);
  - the writer takes the reported value as it is, also when it is older
    than its horizon (PostgreSQL does the same without a slot): tuples
    already removed are the conflicts of unit 5;
  - the record for an attaching reader: the reader reports nothing
    before the writer's first `Keepalive` (its safe point), and the
    writer logs and flushes the running transactions at the reader's
    first report. Logging right after the join would put the record
    before the safe point; logging right after the first `Keepalive`
    could let the reader, which reads ahead in the shared WAL, meet the
    record before it knows its safe point and pass it over.
- Conflicts (unit 5, done): what replay takes from under a reader's
  statement. Replay never waits for a statement (PostgreSQL waits up to
  max_standby_streaming_delay and then cancels); the statement fails
  with 40001 "canceling statement due to conflict with recovery" and can
  be tried again. An open block is failed by it.
  - Rows removed by vacuum that a reader snapshot still needs. The
    writer's vacuum respects the reported xmin, so this only happens to
    a snapshot the writer has not heard of: taken before the first
    report arrived, or kept over a time the reader was not connected.
    The heap PRUNE record carries, as main data, the newest xid whose
    committed delete made one of the removed versions dead (u64, 0 if
    nobody could ever see them: aborted inserts, inserted and deleted by
    one transaction); PostgreSQL's snapshotConflictHorizon. Record
    format change: PRUNE had no main data before; redo ignores it.
    Before the record is applied, the follow thread marks every open
    snapshot whose xmin is at or below that xid (PostgreSQL's rule). A
    statement's result is held back until it ends, so the mark is
    checked once, after the statement: marked means 40001, whatever the
    statement returned or failed with. A new snapshot (the next
    statement under READ COMMITTED, a new transaction) starts clean.
    Rejected: checking at each visibility test (cancels sooner, needs
    the snapshot to carry a shared flag through the access methods).
  - A relation dropped on the writer. The reader's index forgets the
    relation's records at the COMMIT that deletes it, and remembers the
    file id as dropped (for good; ids are not reused). Its buffers are
    discarded except pinned ones, which stay as they are and go like any
    unused page later. From then on a page of the relation that is not
    in the pool, and its length, are refused (`BufferError::Dropped` →
    40001): the file may still be readable (the reader has it open, the
    writer only unlinks it), but without the forgotten records its pages
    are stale (found by the process test: a snapshot older than the drop
    counted 0 rows from never-flushed pages). A missing file is the same
    error: the writer unlinks right after the commit, possibly before
    the reader has replayed it. The reader closes its handle of the file
    when it replays the drop (`StorageBackend::forget`), so the space is
    released.
    Rejected: replaying relation locks as PostgreSQL does (AccessExclusive
    in the WAL, a lock table on the reader, a wait and cancel policy);
    the writer deferring the unlink until every reader has replayed the
    commit (would let old snapshots finish, needs a pending-delete queue
    tied to the readers' positions).
  - Not needed: B+Tree page reuse conflicts (deleted pages are not
    reused, r8).

### Flush constraint and reader lag limit (step 20) — proposals for DESIGN

Chosen by recommendation while implementing step 20; to be moved into
`DESIGN.md` when the user says so. This settles the earlier open item
"Buffer pool: no victim because every flush was deferred (ha mode)":
of (a) Exhausted, (b) wait, (c) drop the lagging reader, the choice is
(b) for a bounded time, then (c).

- Constraint (unit 1): the writer writes a page only if its LSN is at or
  below the smallest replay position among the attached readers
  (`wal::ReaderSet`, owned by the WAL like `SyncRep`, fed by the readers'
  senders, checked in `BufferPool::flush_frame`). Without readers it is
  one atomic load. bgwriter passes simply skip deferred pages.
- A write that must happen waits: an eviction whose victim is deferred
  flushes the WAL up to the page's LSN (readers can only replay flushed
  WAL) and waits for the readers; a checkpoint waits for them to reach
  the flushed position and writes again (up to 20 rounds).
- Lag limit: readers still behind after `reader_flush_timeout` (default
  5s) are excluded, so the wait is bounded. A reader more than
  `reader_max_lag` bytes of WAL behind is excluded as soon as it reports
  (0: no limit). An excluded reader no longer counts; its sender sends an
  error and disconnects it.
  Why not Exhausted: the session would fail for a reason it cannot act
  on, while the reader is typically milliseconds behind.
- The reader reports its positions within 10 ms of a change (was 100 ms
  in step 19), since evictions wait for it.
- Scope: the constraint holds while a reader is attached. A reader that
  attaches (or re-attaches) may meet pages written before that, up to the
  writer's flushed position at the time: it is safe once it has replayed
  up to that position. Unit 2 makes the reader track this; an excluded or
  disconnected reader is not safe until then.
- Safe point (unit 2): the first flushed position the writer sends after
  it joined the reader to the constraint is the reader's safe point
  (`Reader::attached`). The reader is safe (`Reader::is_safe`) while it
  is attached and has replayed up to it; it logs "reader is consistent
  with the writer's disk at X". Losing the connection for any reason
  clears it. A reader without primary_address is never safe. Step 21
  accepts queries only on a safe reader.
- Excluded reader (unit 2): treated like a disconnected one, the process
  stays up. It waits until it has replayed the WAL it was told of, then
  attaches again and gets a new safe point. Chosen over ending the
  process: the pool's pages stay valid (records are applied in LSN
  order whatever the disk holds), and a restart would re-index the WAL
  from the redo point for nothing. The notice (`sender::EXCLUDED`) is
  not relied on: the writer closes right after it, and a reader that
  answers an earlier message first can lose it to the reset.
- WAL gone (unit 2): if the writer refuses the attach because the
  segment the reader needs was removed, the reader cannot catch up: the
  link fails, the process logs FATAL and exits with an error. Starting
  it again begins at the writer's current redo point (the operator or a
  supervisor does that; no restart inside the process).
- Settings (unit 2, writer side): `reader_flush_timeout` (default 5s,
  not 0), `reader_max_lag` (default 0 = no limit, in MB without a unit).
- Limit: a reader learns that it is no longer attached only when it
  runs again or its connection times out (wal_receiver_timeout). A
  frozen reader that wakes up can read a page from its future before it
  notices (`Reader::future_reads` counts these); step 21 must check the
  page LSN against the snapshot's replay position.

### Reader node design (step 19) — proposals for DESIGN

Chosen by recommendation while implementing step 19; to be moved into
`DESIGN.md` (next rN) when the user says so.

- Where the WAL comes from: the reader reads the WAL from the shared
  storage (the writer's own segment files). The replication channel only
  carries positions: the writer's flushed LSN to the reader, and the
  reader's replay position and the oldest LSN it still needs back
  (PolarDB's way; an Aurora-style byte stream would send what the shared
  storage already has and need private storage on the reader).
  The start request gets a role, so that a reader is never a synchronous
  standby or a failover candidate, and its sender holds WAL segments from
  the oldest LSN the reader needs.
- The reader never writes to the shared storage: no data pages (its pool
  never has dirty pages), no WAL, no control file. It reads the control
  file to find the redo point to start from.
- Index (`reader::WalIndex`, unit 1): page → start LSNs of the records
  that changed it. A record with a full page image or a page
  initialization replaces the page's earlier entries. Records are read
  again from the WAL when a page is used.
- Resident pages (unit 2): a record is applied right away to those of
  its pages the reader's buffer pool holds, by the thread that follows
  the WAL; only pages not in the pool are replayed lazily, when they are
  loaded. So a fetch never takes a page's exclusive lock to catch up
  (no lock-order hazard with queries holding other pages), and a page
  seen through the pool is never older than the replay position.
- The reader's pool is read-only: marking dirty does nothing (hint bits
  set in memory are lost at eviction), extending is an error.
- Trimming: when the reader indexes a checkpoint record, entries before
  its redo point go (the disk covers them). A page read from disk during
  a trim is detected by the trim point changing and is read again.
- A page that fails its checksum is read again (50 times, 2 ms apart)
  before the error is reported.
- Following (unit 3): the reader takes a record once it reads it with a
  valid checksum and chain, also before the writer announces it as
  flushed. Without an announcement it looks at the WAL every 50 ms.
- Known gaps until later steps: a relation whose creating WAL the reader
  has not seen yet shows as zeroed blocks on disk (the reader's catalog
  does not know it yet either); a dropped relation whose buffer is pinned
  fails replay (query conflicts, step 21); the reader stays on the
  timeline it started on (step 22); a reader that has not read a segment
  before the writer removes it stops advancing without noticing (hold in
  unit 4, lag limit in step 20).
- Channel (unit 4): a reader sends `Attach{timeline, needed, name}`
  instead of `Start`. The writer answers with `Keepalive{flushed}` when
  its flushed position advances and when idle; the reader answers each
  and also reports on its own when its positions change (checked every
  10 ms since step 20): `Feedback{flushed: needed, replayed}`. A reader on another
  timeline, or one that needs a removed segment, is refused. A reader
  takes one of max_wal_senders. In pg_stat_replication it shows as a
  row with state 'streaming', sync_state 'async', flush_lsn = replay_lsn
  (open: a column or state value that tells readers from standbys).
- A reader that finds a WAL segment it needs removed (it fell behind and
  lost its hold) stops with an error; a restart starts over from the
  control file's redo point. Step 20 adds the lag limit.
- Until step 20 (flush constraint) the reader can read a page from disk
  that is newer than its replay position; until step 21 (running-xacts
  and snapshots) it serves no queries (57P03 like a standby).
- Server (unit 5): `tidemark server -D <shared dir> --role reader
  [--config <file>] [-c name=value]...`. The directory's `tidemark.conf`
  is the writer's, so the reader's settings (port, primary_address,
  cluster_name, replication_secret_file) come from `--config`; without
  it the directory's file is read and `-c` must override what differs.
  `--role` takes `writer` (default) or `reader`; a standby is still
  chosen by the control file. Without primary_address the reader runs
  unattached, with a warning. A reader on a standby's directory is
  refused.

### Witness protocol details (step 18, unit 2) — proposals for DESIGN

Chosen while implementing r25; none contradicts it, but they are not
written there yet.

- lease_time and lease_margin are settings of the witness only. The
  lease time travels in the grant (Lease / Promote), so a node cannot be
  configured with a longer lease than the witness assumes. A node renews
  every third of the granted time.
- Every exchange is a request by a node and one answer. The witness
  decides a promotion while answering a standby's heartbeat (Beat), so it
  never connects to a node. "Connected standbys" are those whose last
  heartbeat is at most lease_time old and whose connection is open. With
  equal flush positions the first standby to ask is promoted.
- The Promote answer carries the new leader's first lease, so the
  promotion's own writes are covered.
- A renewal is granted only for the leader's name at exactly the current
  epoch. The leader's name with another epoch gets an error (a second
  node under that name, or a foreign state file). Consequence: a first
  leader that crashes after the grant but before recording epoch 1 in its
  control file is locked out until the operator removes witness.state
  (harmless in a new cluster). Unit 3 must record the epoch before using
  the lease.
- A cluster without a leader takes the first writer that asks; its epoch
  is max(witness epoch, the node's epoch) + 1, so a lost witness
  directory does not move epochs backwards.
- A standby that carries the leader's name and heartbeats after the
  leader's lease ran out is told to promote again at the same epoch (it
  died between the promotion order and coming up as a writer). Other
  standbys are not promoted in that case unless failover_allow_data_loss
  is on, since the new leader never reported a sync set.
- The sync set is not stored: after a witness restart no standby is
  eligible until the leader has renewed once.
- Node names: 1 to 63 bytes, no whitespace or control characters; they
  must be unique in the cluster (cluster_name becomes mandatory with
  witness_address, unit 3).
- Manual promotion and planned switchover in ha mode (answered
  2026-12-07: as recommended; to implement in units 3 and 4). A clean
  primary shutdown sends a "resign" that expires its lease at once, the
  witness then promotes the sync standby at its next heartbeat, and
  `tidemark promote` is refused when witness_address is set.

### Writer node details (step 18, unit 3) — proposals for DESIGN

Chosen while implementing r25; none contradicts it, but they are not
written there yet.

- The node's secret for the witness channel is replication_secret_file
  (r16 has one shared secret for the node-to-node channels); there is no
  separate setting. witness_address requires it and cluster_name.
- A primary that cannot reach the witness at startup keeps asking every
  second (logging each distinct failure once) until it gets an answer or
  a signal; it does not fail. Reason: nodes and witness may be started
  in any order. An answer naming another leader, or a refusal (wrong
  epoch under the leader's name, failed authentication), fails the
  start.
- The renewal thread starts before recovery, because recovery can take
  longer than one lease.
- When a renewal is answered with another leader, the node revokes its
  lease and aborts at once (FATAL "lost the writer lease") instead of
  waiting for its next write: until then it would serve reads of a
  history the cluster has left.
- A renewal's request timeout is a third of the lease time; after a
  failed attempt the next one comes after a tenth of it.
- Only the primary path is fenced. A standby writes without a lease and
  with the fixed token; it gets its first lease with the Promote answer
  (unit 4).
- restore, initdb and make-standby do not ask the witness (they run on a
  cluster no server has open) and keep the control file's epoch.

### Failover details (step 18, unit 4) — proposals for DESIGN

Chosen while implementing r25; none contradicts it, but they are not
written there yet.

- A standby heartbeats every second (a constant, not a setting), and
  only once it has reached its consistent point: a standby that could
  not be promoted is not a candidate.
- The promoted standby starts renewing the lease that came with the
  Promote answer before it finishes replay, and records the new epoch in
  the same control file write that ends standby mode. A crash before
  that write leaves a standby that the witness orders to promote again;
  a crash after it leaves a writer that asks for the lease of its epoch.
- Resign (planned switchover): sent after the shutdown checkpoint and
  after the senders have delivered the rest of the WAL. It carries the
  end of the WAL, and the witness promotes only a synchronous standby
  whose heartbeat reports a flush position at or past it. Reason: at a
  shutdown, waiting commits are released without the standby's flush
  (r24), and a standby without the end of the WAL could not be followed
  by the old primary either. The sync list of the resign is the set at
  the moment the renewals stop, before the senders disconnect.
- The witness does not write the state file at a resign: the leader
  stays on record until a standby is promoted, so a leader that is
  started again first gets its lease back.
- Degrading under a witness: the commit is released when a renewal that
  reported the empty sync set has been answered. A standby that joins
  the sync set is reported the same way but nothing waits for that
  (until the witness knows, it would only not be promoted).
- `tidemark promote` reads witness_address from tidemark.conf only; a
  server that got it with -c ignores the promote file instead.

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
