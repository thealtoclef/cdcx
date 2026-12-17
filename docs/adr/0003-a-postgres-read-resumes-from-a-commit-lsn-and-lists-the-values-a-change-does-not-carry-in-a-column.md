# A Postgres read resumes from a commit LSN and lists the values a change does not carry in a column

The Postgres reader reads a logical replication slot through pgoutput, on sources with the default
`REPLICA IDENTITY DEFAULT`. Under that default an update carries no old row unless its key changed, a delete
carries only the key, and an update that leaves a large (TOASTed) value unchanged sends a marker instead of the
value. A truncate arrives as a message of its own, not as row changes. The caller stores a position between reads.

supabase/etl turns a truncate into an event its destinations apply. Debezium skips truncates by default.

## Considered Options

- Position: the LSN of the last row read, or the end LSN of the last commit read, or the stop position.
- When a read ends: at a commit LSN at or past stop, or when the server reports a WAL position at or past
  stop.
- Values a change does not carry, an unchanged TOAST value or the columns besides the key of a delete: NULL
  (indistinguishable from a real NULL), a re-read by key (a query the reader does not own, and it breaks
  determinism), a placeholder value in the column, as Debezium writes (a typed column has no room for one), or
  NULL plus a list of the columns.
- A table that logs full old rows: its old rows yielded as sent, or cut down to what the default replica identity
  sends.
- Truncates: an error, silently skipped, or rows.

## Decision

A position is an `Lsn`, serialized as Postgres writes it (`16/B374D848`). A read with start `S` and stop `T`
yields every transaction of the requested tables whose commit LSN is at or after `S` and before `T`. Postgres
streams transactions that commit at or after the start position given to `START_REPLICATION`. A transaction
whose Begin carries a commit LSN at or past `T` therefore belongs to the next read.

The read ends at that Begin, or as soon as the server reports a WAL position at or past `T` outside a
transaction. The reader asks for that report right after it starts and every second, so a read over idle tables
ends without waiting for the next change. The reader's final position is the larger of the last commit's end LSN
and `T`. Read ranges therefore chain without gaps, and the slot can advance while the published tables are idle.

Rows are buffered per table until `batch_rows` rows, or `batch_bytes` bytes of values, are buffered across all
tables. All buffers are then yielded, in table order, each with its own position. `batch_bytes` is at most 1 GiB: Arrow's `Utf8`, `Binary`
and `List` columns address their values with 32-bit offsets, so a column holds less than 2 GiB, and a Postgres
value is at most 1 GB. A batch's position is where a read resumes and still returns every row of the batches
yielded after it: the last batch gets the end LSN of the last commit fully read, and each earlier one the commit
before the first row buffered by any batch after it. A caller that stores the position of each batch it loads can
stop after any batch and lose no row. A batch that ends inside a transaction therefore resumes from the commit
before it, and that transaction is read again: at-least-once delivery, which the caller's merge on the primary
key absorbs.

Each row's `_cdc_position` is the WAL LSN of its change (`UInt64`). Changes to one key hold row locks, so for
one key this order matches commit order. `_cdc_commit_ts` is the transaction's commit time.

An update that changes the row identity yields a delete of the old key, then the update. A delete yields the old
row as Postgres sends it: under a default or index replica identity its key, with every other column NULL and
listed in `_cdc_unavailable`, so every data column is nullable; under `REPLICA IDENTITY FULL` the whole old row. A
caller that keeps every change as a row, such as for soft deletes, takes the deleted values from a table that logs
full rows, and otherwise tells an unsent value from a NULL one by the list. A full old row is not cut down to the
key: the source already pays for it in WAL, and the list says which values a row lacks whatever the setting.

A partitioned table published through its root sends each partition's old rows as that partition logs them. A
partition that logs full rows under a root that does not sends the whole old row in place of the key, and it is
yielded whole. A partition whose identity index differs from the root's key sends a key without the root's key
columns, which are `NOT NULL`: a change whose row identity column is NULL fails the read, naming the column and
the position, as its rows cannot be merged.

Under the default replica identity Postgres sends the old key only when the key changed. A table set to `REPLICA IDENTITY FULL` sends the whole old row with every
update and no old key, so the reader compares the old and new primary key, read from the catalog when the
table's Relation message arrives, and yields the delete when they differ. A table without a primary key is read by
its replica identity index, which Postgres logs as the key of every update and delete. On a table with a primary
key, an identity index on other columns would carry another key than the one the caller merges on, and a key
change outside it would send no old row at all, so a read fails on such a table, naming it and the index.

An unchanged TOAST value is NULL. The name of its column is listed in `_cdc_unavailable` (`List<Utf8>`, empty when
the row carries every value), so the caller can leave the stored value in place. When the table logs full old
rows, the old value fills the column instead. Under the default replica identity, an update that changes the row identity and
leaves a TOAST value alone carries the value nowhere: Postgres sends neither it nor the old row. The row lists
the column like any other, and since no row is stored under the new key, the caller has no value to keep: it
re-reads that row from the source, or sets `REPLICA IDENTITY FULL` on tables whose keys change. supabase/etl
passes such a row on as partial, Debezium writes a placeholder, and Materialize requires `REPLICA IDENTITY FULL`
for every table; failing the read instead would stop the slot for good, since the change can never be read
differently.

A truncate of a requested table becomes one row in that table's batch: `_cdc_op` is `truncate`, every data
column is NULL and listed in `_cdc_unavailable`, and the row keeps its place in the stream. The caller decides what a truncate means for the
destination: clear the table, or take a new snapshot.

An error ends a read: rows buffered with the failing one are gone, so every later call fails too, and the caller
starts a new read from its stored position.

When a read ends, the reader closes its replication connection and waits until it is closed, so the next read
can take the slot.

The slot and the publication exist before a read; `prepare` checks the publication, creates the slot when it is
missing and returns the position the first read starts from. Before streaming, the reader fails if the slot is missing, does not
use pgoutput, or was invalidated (it fell behind `max_slot_wal_keep_size`, or idled past
`idle_replication_slot_timeout`), naming the cause where Postgres records it. It also fails if the slot confirmed past the start position,
because the server would silently skip the changes in between, and if the start is past the server's current WAL
position, as after a failover to a primary that never wrote it, because the changes written until the server
gets there would be skipped. It fails if the stop is past that position, because on an idle server the stream would
never reach it and the read would never end; so every change a read returns was written before it started. It fails if a requested table is not in the publication, because its changes would
never arrive. It fails if a requested table has no row identity, because its changes cannot be merged; a
table that logs full old rows is checked again at each of its Relation messages, as its key may have been dropped
since. It fails if the publication publishes only part of what a snapshot reads: a column list or a row
filter for a requested table, an operation it does not publish (`publish = 'insert, update'` drops deletes and
truncates), or Postgres 18's stored generated columns, which snapshots do not read. The standby status the reader sends confirms the caller's stored position, and confirms nothing
when there is none. A stored position after the start fails the read: confirming it would let the server discard
changes the read has not yet returned.

Logical decoding does not see everything, and no reader of it can, cdcx included:
- Attaching a partition with rows, or detaching one, moves rows in or out of a partitioned table without a change
  for them. A caller that attaches or detaches takes a new snapshot of the table.
- A truncate of one partition is not published at all under `publish_via_partition_root`, which publishes a
  partitioned table's changes under its root: pgoutput skips a partition's truncate there. The caller takes a new
  snapshot after truncating a partition.
- `DROP TABLE` writes nothing to the stream. The next read fails naming the table, since no table has its name;
  the caller removes it from the requested tables, and its changes not yet read are gone with it. A table dropped
  and created again under the same name fails as described for schema changes.
- A snapshot chunk merged after its table's later changes, as when chunks are loaded after a hard delete was
  already applied, brings the deleted row back. The caller loads the snapshot before the changes read from its
  start position, as its merge on `_cdc_position` assumes.
Catching the first two would need an event trigger or a table on the source, which cdcx does not install, or a
count compared on every read, which is a full scan.

## Consequences

- A stored position chains reads without gaps, and an idle publication still lets the slot advance.
- A read over a long transaction can repeat part of it on resume. Memory stays bounded by `batch_rows` and
  `batch_bytes`.
- Callers fill unavailable columns from their own stored row, or re-read them by key, outside cdcx.
- Callers must handle `truncate` rows. A caller that ignores them diverges from the source, but the read never
  stops.
