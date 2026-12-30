# A table without a row identity is snapshotted by page ranges or one statement

A snapshot is split into chunks by ranges of the row identity, and each chunk is read a page at a time, each page
starting after the last key the one before read. A table without a row identity has no key to range over or to
page after, yet its rows must still be read, on the source's default configuration and without holding anything on
it beyond a plain read. Each engine offers a different handle on such a table's rows. Flink CDC asks the caller to
name a chunk column for it; Debezium reads it in one statement; supabase/etl copies a Postgres table by ranges of
its pages.

## Considered Options

- Reject a snapshot of a table without a row identity.
- Read every such table in one statement.
- Ask the caller to name a column to split it by.
- Split a MySQL table by ranges of an index's leading column, a Postgres table by ranges of its pages, and read in
  one statement a table with neither.
- Split a Postgres table by ranges of its pages, and read every other such table in one statement.

## Decision

A Postgres table is split by ranges of its pages, and every other table without a row identity is read in one
statement per partition. The chunk records what its bounds range over (`split`), which every read of it checks
against the table before reading:

- Postgres: ranges of the table's pages, by tuple ID, which a TID range scan reads without touching any other page.
  Planning counts the rows on 32 single pages spread evenly across the table, or each leaf, to size chunks of about
  `chunk_rows` rows, at least one page each: the first pages alone can be empty, as in a queue whose oldest rows
  were deleted, which would plan the whole table as one chunk. Planner statistics would read no rows, but they are
  missing before the first `ANALYZE` and stale after a large change, and the sample reads 256 KiB. The last chunk is
  open at its end and stops at the pages the table has when its read starts. A chunk is read a range of pages at a
  time, each its own short read-only transaction, sized to about one batch by the ranges read before and doubled
  past empty pages, but never more pages than a batch's bytes fill, as a range's rows are held until it ends: a
  dense range after a long empty one stays about a batch. A range that holds more than one batch is split into
  several. The chunk records its storage, the file of the table or of the leaf it reads: a rewrite (`VACUUM FULL`,
  `CLUSTER`, `TRUNCATE`, a column type change) moves its rows to other pages, and fails a chunk planned before it,
  while a leaf added, dropped or rewritten leaves the chunks of every other leaf valid. A partitioned table planned
  without leaves held no rows, and its one chunk reads the leaves it has when the chunk starts, one after another,
  each checked between ranges to still be the leaf and storage it was: a table attached as a leaf since holds rows
  no change carries, which Debezium and Flink CDC read the same way, through the table as it is when read. A table
  attached to a partitioned table planned with leaves is in no chunk, as for a table with a key: a new snapshot
  reads it.
- MySQL: one chunk per partition, read in one statement whose rows stream into batches through a bounded buffer.
  MySQL gives a row no address to range over. An index that does not identify a row could split the table by its
  values, but they repeat, so each bound would have to hold every row of its value, pages would have to end
  between values the server compares in the column's collation, and a value held in more rows than a page would
  still need a streamed statement. Bounds written back as text also compare unequal to an approximate number's
  stored value, which would stop a read from progressing. That machinery serves a small share of tables, and
  reading them in one statement is simpler and certain.
- Spanner's `PRIMARY KEY ()` table, which holds one row at most: one chunk, read as any chunk, one partitioned query
  of a strong batch transaction.

An index that does not identify a row is not used on any engine: on Postgres the replica identity index, if any,
already is the identity, and page ranges serve every table alike.

A MySQL statement that streams a chunk runs without the caller's statement timeout: the caller's pace sets how long
it streams, so a timeout would fail a read the caller is merely slow to consume. The lock timeout still applies.
The server stops sending rows the caller has not taken, and by default drops a connection whose rows wait more
than a minute, so the streaming session waits up to an hour, `net_write_timeout` set on its own session only: long
enough for a caller writing a batch somewhere slow, short enough that a caller gone silent does not hold the
statement's read view for good. A caller that stops reading the chunk ends its statement with `KILL QUERY` from a
second connection, which a user may run on its own statements with no privilege: closing a connection with a
statement still sending rows would read every remaining row first. This is the one statement cdcx runs that is not
bounded by a page: its server-side read view lasts as long as the statement, and a DDL on the table waits for its
metadata lock until it ends, as it would for any long query.

## Consequences

- Every table is snapshotted, keyed or not, with no setting at the source or in cdcx.
- A MySQL table without a row identity is one chunk per partition, read in one statement that holds a read view
  and the table's metadata lock while it streams, never held in memory; a large one cannot be read in parallel
  and is best read when a DDL on it is not expected. A partitioned table is read one partition per chunk.
- A caller that pauses more than an hour between batches of such a chunk fails it and reads it again.
- A Postgres range's pages bound the heap bytes it reads, not the values stored apart from the row (TOAST): a dense
  range of rows holding large values can hold several times `batch_bytes` until it ends, though the next range is
  sized down by the bytes it held.
- Each Postgres range is its own statement, so a row an update moves to another page while its chunk is read can
  be read twice or not at all; its change is in the stream either way, and the caller appends rows of a table
  without an identity.
- A Postgres table rewritten after planning fails its chunks, naming the storage they were planned on; the caller
  plans the snapshot again.
