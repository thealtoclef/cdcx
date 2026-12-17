# A Postgres snapshot reads a state at or after the position its changes start from, so a hot standby can serve it

A snapshot of a large table reads every row, which costs the primary I/O and cache that its production traffic
needs. A hot standby, a read replica in managed services, holds the same rows and serves read-only queries, so
a caller may want its snapshots read there while changes are still read from the primary's slot. Logical decoding
on the standby itself is not an option: its slot holds catalog rows only through `hot_standby_feedback`, which
lets the standby's queries hold back vacuum on the primary, and without it the slot is invalidated by the
primary's next catalog vacuum.

A snapshot merges with changes read from its start position. A chunk that reads a state from before that position
lacks the changes in between, and the change read, which starts at the position, lacks them too: they are lost
without an error. A primary's state is past a position read from it before planning; a standby's lags by however
far it has yet to replay the primary's WAL.

## Considered Options

- A second connection for snapshots in the read options, with a flag that turns the standby path on.
- The caller's own connection string for each call, which may name a standby, and a check of the server's
  position before a plan or a chunk reads anything: failing at once, or waiting a bounded time first.
- Snapshots from the primary only.

## Decision

Every cdcx call already takes its connection, so the caller names the standby for planning and chunk reads and the
primary for `prepare`, positions and change reads; cdcx has no second endpoint and no flag. Planning and every
chunk read take the position the table's changes are read from, `position`, and check the server against it
before reading anything, in one statement that asks `pg_is_in_recovery()`, the server's own answer, not a guess:

- A hot standby must have replayed up to the position (`pg_last_wal_replay_lsn()`). It makes each commit visible
  as it replays the commit's record, so every statement after the check sees every transaction committed before
  the position: the plan every partition created before it, and the chunk every change before it. The check waits
  for replay up to `position_wait`, polling every 100 ms as a read waits for its slot, and then fails naming the
  position, how far the standby got and how long it waited. A position read from the primary moments before
  planning is ahead of any standby by its replication lag, so failing at once would fail most first calls and
  leave every caller to write the same retry; a bounded wait keeps the call bounded and stateless.
- A primary must have flushed the position (`pg_current_wal_flush_lsn()`), and fails at once if not: it has
  flushed every position it gives, `current_position` included, so one it has not is another cluster's, and
  waiting would only let its own WAL pass that position and read the wrong state as the right one.

Positions of different clusters cannot be told apart by their value, so the server must be the slot's own or a
physical standby of it; another cluster's position that this one has passed goes undetected.

`current_position` is the position the primary has flushed, not the one it has inserted up to: a commit is
under the default `synchronous_commit` a commit is visible only once it is flushed and has left the list of running
transactions, so a commit record before the position has at least finished its flush.

Every session runs in read committed, whatever the server, the database or the role defaults to: a hot standby
runs no serializable transaction, and the page's check of the table definition after its rows needs a snapshot
newer than the page's first statement.

## Consequences

- A caller moves snapshot reads off the primary by passing a standby's connection string; the primary sees only
  the slot's decoding and the change reads. The standby needs no setting, and the primary none either.
- On a primary a commit stays running to every snapshot from its flush until it ends, which takes as long as it
  waits for its synchronous standbys under `synchronous_standby_names`. A primary snapshot misses a commit that
  waits there while its position is read, and the change read from that position does too. No SQL function an
  unprivileged role can call tells such a commit from a running one, so the gap is not detected. A hot standby has
  no such gap: a caller whose primary commits synchronously reads its snapshots there.
- A page holds a share lock on the standby, so replaying a lock the primary took (DDL, `TRUNCATE`, or a vacuum
  truncating empty pages at a table's end) waits up to `max_standby_streaming_delay` (30 s by default) and then
  cancels the page; the chunk fails and the caller reads it again. The standby's replay stalls for that time.
- A standby that has `hot_standby_feedback` on holds back vacuum on the primary for each page's snapshot, briefly.
- A snapshot row's `_cdc_commit_ts` is the standby's transaction time, later than the state it read by the
  standby's lag.
- MySQL reads its binlog and its snapshots from one server, a replica or the primary, so it has no such check.
