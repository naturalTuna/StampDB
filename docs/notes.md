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
