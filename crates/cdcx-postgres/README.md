# cdcx-postgres

The Postgres source of cdcx: bounded reads of pgoutput logical replication, and range snapshots, as Arrow record
batches. It supports Postgres 15 or later; older servers are not supported. The tests run on 18 by default, and on 15 to 17
through `CDCX_TEST_POSTGRES`.

A table's row identity, the columns a caller merges its rows on and a snapshot splits it by, is its replica identity
index (`REPLICA IDENTITY USING INDEX`), which Postgres only accepts unique, not partial, not deferrable and on
`NOT NULL` columns, and logs as the key of every update and delete, or else its primary key; an index's `INCLUDE`
columns are not part of it. Each batch marks those columns with the Arrow field metadata `cdcx.identity` set to
`true`.

A key that holds a stored generated column is no identity: pgoutput leaves the column out of the rows and keys it
sends, so before Postgres 18 an update or a delete logs only part of the key, and Postgres 18 refuses an update or
a delete of such a table unless its publication publishes generated columns, which snapshots do not read. Such a
table is read as a table without a key.

A table with neither is read as rows without an identity: its batches mark no column, so the caller appends them,
keeping duplicates as the table holds them. Delivery is at-least-once, and with no key to merge on, a row delivered
twice stays twice: a read resumed from a stored position, or a snapshot chunk reading a row its change also carries.
A caller that needs each row once takes a new snapshot into an empty table. Postgres refuses an update or a delete
of such a published table unless its replica identity is `FULL`, so under the default it only logs inserts; under
`FULL` an update yields a delete of the whole old row before the new row. Its snapshot is split by ranges of its
pages, sized by the rows on 32 pages spread across it, and each chunk is read a range of pages at a time, each its
own short transaction, by a TID range scan that reads no other page. A range covers about one batch of rows, and
never more pages than `batch_bytes` fills, so memory stays bounded however sparse the pages before it, except for
large values stored apart from the row (TOAST), which a dense range can hold several times `batch_bytes` of. A row
an update moves to another page while its chunk is read can be read twice or not at all; its change is in the stream
either way. A rewrite of the table, or of a partition, after planning (`VACUUM FULL`, `CLUSTER`, `TRUNCATE`, a
column type change) fails the chunks of what was rewritten, naming the storage they were planned on; plan the
snapshot again. A partition added or rewritten leaves the chunks of the other partitions valid.

A delete, and the delete an update that changes the row identity yields for the old key, carries the old row as
Postgres sends it. Under the default replica identity, or `REPLICA IDENTITY USING INDEX`, that is the row identity:
the other columns are NULL and listed in `_cdc_unavailable`, as is a TOAST value an update left unchanged. Under
`REPLICA IDENTITY FULL` it is the whole old row, which also fills an update's unchanged TOAST values; FULL writes
every old row to the WAL, so setting it is the source owner's choice, for tables whose deleted values a caller
keeps.

A snapshot of a partitioned table reads each leaf partition by its own name, so the user needs `SELECT` on every
leaf, not only on the partitioned table; `ALTER DEFAULT PRIVILEGES` covers partitions created later.

## Snapshots from a hot standby

Planning and chunk reads take the connection of any server that holds the table's rows: the primary the slot is
on, or a hot standby of it (a read replica, in managed services), so a large table's snapshot costs the primary
nothing. Each takes `position`, the position the table's changes are read from, as `current_position` gives it, and
checks the server against it before reading: a standby waits up to `position_wait` until it has replayed up to
it, and a primary that has not flushed it fails at once. The standby needs no setting. It must be a physical
standby of the slot's server: a logical subscriber or another cluster has positions of its own, which cdcx cannot
tell from the primary's. If the primary has `synchronous_standby_names` set, plan and read snapshots on a
physical hot standby. The primary can flush a commit before making it visible to snapshots, so cdcx rejects
both snapshot operations on that primary. Take the start position on the primary as usual; the standby must
replay through it before serving the snapshot. The primary check reads the current setting, not transaction
visibility. For a handoff that must cover every flushed commit, or across a change to synchronous replication
settings, use a replay-gated standby even if the primary currently reports synchronous replication disabled.

Changes are still read from the primary: decoding on a standby needs `hot_standby_feedback`, which lets the
standby's queries hold back vacuum on the primary.

## Positions

`current_position` returns the primary's flushed WAL position for a bounded change read. This is a WAL
boundary, not a guarantee that a primary snapshot can see every earlier commit.

A batch's position is where a read resumes without losing a later batch's rows. A batch that ends inside a
transaction carries a position from before that transaction, because pgoutput sends the rows before the commit,
so a read resumed from it can deliver rows again. Apply changes in source order and make replay idempotent,
for example by merging on row identity and source position. A final batch can carry the end position once
the reader has delivered all rows through it.

## Snapshot timeouts and slot health

Planning and reading snapshot chunks accept optional `lock_timeout` and `statement_timeout` in Python, in
seconds, or `SnapshotTimeouts` in Rust. Both must be positive when supplied, round up to milliseconds, and apply
only to the snapshot connection. Omitted values keep the session settings. These are per-lock and per-statement
limits, not a deadline for the whole plan or chunk. The standby replay wait is separate.

`slot_health` returns the slot's plugin, activity, positions, retained WAL bytes, WAL status, and
`safe_wal_size` and invalidation reason when the server reports them. It returns no value when the slot does
not exist and never creates, drops, or advances a slot. Use it to decide when to alert on WAL retention;
cdcx does not set a threshold or monitor slots in the background.

## Logging

cdcx logs through `tracing` under the target `cdcx.postgres`; in Python the events arrive on the `logging` logger of
that name, which has only a `NullHandler` until the application configures logging. An error that is returned (raised
in Python) is not logged too. WARN is for what the caller must act on that did not fail the operation; INFO marks each
read and snapshot chunk starting and ending, with what it yielded, and other notable steps; DEBUG is per batch. No
event holds a row value, a snapshot chunk's bounds, a connection string or a credential.

## Known limitations and failure cases

cdcx reads Postgres changes through logical decoding (pgoutput). Some source events never reach that stream, and
some values cannot cross to Arrow unchanged. This section lists every such case: what happens, whether cdcx can tell,
and what the caller does. Cases cdcx detects fail the read with an error naming the table and position; they are
listed only when data is lost even so.

### Not detected: the read succeeds and the destination diverges

These are limits of logical decoding itself; every tool that reads it, Debezium, supabase/etl, RisingWave and
Materialize included, has them. Detecting them would need an event trigger or a table on the source, which cdcx
does not install (it assumes default source configuration), or a row count on every read, which is a full scan.

| Source event | What the stream shows | What the caller does |
|---|---|---|
| `ALTER TABLE ... ATTACH PARTITION` of a table that holds rows | Nothing: the rows join the partitioned table without a change | Take a new snapshot of the table after attaching |
| `ALTER TABLE ... DETACH PARTITION` | Nothing: the rows leave without a delete | Take a new snapshot after detaching |
| `TRUNCATE` of one partition, under `publish_via_partition_root = true` | Nothing: pgoutput skips a partition's truncate when it publishes through the root | Take a new snapshot after truncating a partition; truncating the root arrives as a `truncate` row |
| A snapshot chunk loaded after changes that followed it, such as a hard delete | The chunk brings back a row the delete removed | Load every snapshot chunk before the changes read from the snapshot's start position, and merge on the row identity ordered by `_cdc_position` |

A test reads a partitioned table across an attach, a detach and a single-partition truncate, and checks that none
of them yields a row.

### Detected or flagged, but data is lost or altered

| Case | What cdcx does | What the caller does |
|---|---|---|
| A snapshot chunk read on a hot standby while it replays a lock the primary took (DDL, `TRUNCATE`, or a vacuum truncating empty pages at a table's end) | After `max_standby_streaming_delay` (30 s by default) the standby cancels the page and the chunk read fails | Read the chunk again |
| An update that changes the row identity and leaves a TOAST value (a large value stored out of line) unchanged, under the default `REPLICA IDENTITY DEFAULT` or `REPLICA IDENTITY USING INDEX` | Postgres sends the value nowhere; the column is NULL and listed in `_cdc_unavailable`. No stored row exists under the new key to keep it from | Re-read the row from the source by key, or take a new snapshot of the table |
| An update that moves a row's identity from a snapshot chunk not yet read into one already read | The row arrives only as that update; a TOAST value it left unchanged is in neither the snapshot nor the change, and is listed in `_cdc_unavailable` | As above |
| A primary key column renamed, or a column added to the key, on a table with `REPLICA IDENTITY FULL`, while changes written before it are not yet read | Those changes are read without an identity: the current key names a column the stream's rows lack, so cdcx cannot tell which columns were the key; an update among them yields the old row's delete, and the read warns once per table with their count | Append those rows, or take a new snapshot and start reading after that change |
| A partition of a table published through its root, with a replica identity index other than the root's key | Its deletes and key changes carry the index's columns as the old key, without the root's key columns. The read passes over such a delete, and over the old key of such an update, whose new row it yields, and warns once per table with the count | Take a new snapshot of the table to remove the rows those deletes removed; an update that also changed the root's key leaves its old row until then |
| A table left without a primary key or replica identity index for a while, as between dropping its primary key and adding it again, with unread changes written in that time | The rows written then are read without an identity, as the table had none | Append those rows, or take a new snapshot of the table and read from after that position |
| A partition detached, or attached again under another bound, after a snapshot of its table was planned | Its chunks fail, naming the partition, and its planned and current bounds when it was attached again under another bound, so no chunk reads rows the plan did not cover | Take a new snapshot of the table |
| A table dropped and created again under its name while a snapshot chunk is read | The chunk's next batch fails, so no row of the new table is read as the old one's; the batches already returned hold the old table's rows | Take a new snapshot of the table |
| `DROP TABLE` of a requested table | The next read fails, since no table has the name. Changes written before the drop and not yet read cannot be read | Remove the table from the requested tables |
| A requested table dropped and created again under the same name | The read fails naming the table and the OID of the relation announced under its name, since their changes cannot be told apart by name | Take a new snapshot of the new table and read it from then on |
| A table removed from the publication during a read | Its later changes stop arriving; the next read fails, since the table is not published | Add the table back and take a new snapshot |
| A date or timestamp `infinity` or `-infinity` | Becomes `9999-12-31 23:59:59.999999` or `0001-01-01 00:00:00`, since Arrow has no infinity; a stored `9999-12-31 23:59:59.999999` cannot be told apart from `infinity` | Treat the bounds as infinity if the source uses it |
| A timestamp after year 294247 (Postgres holds up to 294276), past Arrow's microseconds | Becomes `9999-12-31 23:59:59.999999`, as `infinity` does, and the read or snapshot chunk warns once per column with the count | Treat the bound as infinity |
| An interval `infinity` or `-infinity` (Postgres 17 and later) | Becomes every field of the interval at its largest or its smallest, as Postgres stores it; no finite interval has those fields | Treat that value as infinity |
| A time `24:00:00` | Becomes `23:59:59.999999`, since Arrow's time stops before midnight | None |
| A change replayed after its type was dropped, as when an enum is replaced by a new one | Read as text tagged with the type's name, where the same change read before the drop had the type's own Arrow type | Accept both types for the column when merging |
| A `numeric` `NaN`, or `Infinity` in an unconstrained `numeric` | Kept as text in an `arrow.opaque` column tagged `numeric(p,s)` or `numeric`; the read never fails on it. A consumer that converts to a decimal must decide what `NaN` becomes | dlt fails naming the column; hint the column as text to keep the value |
| A multidimensional array (`'{{1,2},{3,4}}'`), which any array column accepts whatever dimensions it declares | Read as NULL, since the column is a list of its element type, and the row is kept; the read or snapshot chunk warns once per column with the count, never a value | Nothing |
| An interval whose time part passes about 2.5 million hours | Read as NULL, since an Arrow interval holds its time in 64-bit nanoseconds, and the row is kept; warned of as above | Nothing |
| A row that changed between two pages of one snapshot chunk | Each page is its own short transaction, so a chunk is not one consistent snapshot; the change arrives in the change read | Merge on the row identity, as for any change during a snapshot |

### Not replicated at all

Logical decoding does not carry, and cdcx does not read: sequences, DDL (cdcx sees a schema change only through
the next row's columns), large objects (`pg_largeobject`), unlogged and temporary tables, and, before Postgres 18,
stored generated columns. Snapshots leave out generated columns, and a change read leaves them out of a publication
that publishes them (Postgres 18 on), so snapshot and change batches still match.
