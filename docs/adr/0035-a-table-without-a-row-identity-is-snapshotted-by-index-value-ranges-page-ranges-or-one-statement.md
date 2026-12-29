# A table without a row identity is snapshotted by index value ranges, page ranges or one statement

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
- Split it by what its engine offers: ranges of an index's leading column on MySQL, ranges of its pages on
  Postgres, and one statement where neither exists.

## Decision

A table without a row identity is split by what its engine offers, read from its catalog, and the chunk records
what its bounds range over (`split`), which every read of it checks against the table before reading:

- MySQL: the first visible B-tree index, in `SHOW INDEX` order, whose leading column is a whole column, split by
  ranges of that column's values. Its values repeat, so a bound is a value whose rows all belong to the chunk it
  starts: planning steps `chunk_rows` entries along the index, and when the entry it reaches holds the chunk's own
  start value, or NULL, it moves on to the next value, compared by the server in the column's collation, where
  values that differ as text can be equal. The chunk open at its start also reads the column's NULLs. A chunk has
  no key to page after, and paging within a group of equal values could not resume safely, so it is read a page of
  whole groups at a time: an index-only query, `LIMIT 1 OFFSET` about one batch from the page's start, finds the
  value the page ends before, and the page reads `FORCE INDEX` the rows from its start up to that value, which the
  next page starts at. A page's start and end are values the server compared in the column's collation, so no
  group is split however its values differ as text. A group that holds more rows than a page, which the query
  finds when the value it reaches is the page's own start, and the column's NULLs, are each read in one statement,
  `FORCE INDEX` on that one value, whose rows stream into batches through a bounded buffer.
- MySQL without such an index, and Spanner's `PRIMARY KEY ()` table, which holds one row at most: one chunk per
  partition, read in one statement. MySQL streams it as above; Spanner reads it as any chunk, one partitioned
  query of a strong batch transaction.
- Postgres: ranges of the table's pages, by tuple ID, which a TID range scan reads without touching any other page.
  Planning counts the rows on the first 32 pages to size chunks of about `chunk_rows` rows, at least one page each;
  the last chunk is open at its end and stops at the pages the table has when its read starts. A chunk is read a
  range of pages at a time, each its own short read-only transaction, sized to about one batch by the ranges read
  before and doubled past empty pages, and a range that holds more than one batch is split into several. The chunk
  records the table's storage, the file of each leaf: a rewrite (`VACUUM FULL`, `CLUSTER`, `TRUNCATE`, a column type
  change) moves its rows to other pages, and fails a chunk planned before it.

An index that does not identify a row on Postgres is not used: the replica identity index, if any, already is the
identity, and page ranges serve every table alike.

A MySQL group or chunk read in one statement runs without the caller's statement timeout: the caller's pace sets how long
the statement streams, so a timeout would fail a read the caller is merely slow to consume. The lock timeout
still applies. This is the one statement cdcx runs that is not bounded by a page: its server-side read view lasts
as long as the statement, and a DDL on the table waits for its metadata lock until it ends, as it would for any
long query.

## Consequences

- Every table is snapshotted, keyed or not, with no setting at the source or in cdcx.
- A MySQL table with an index is split into chunks the caller reads in parallel, and each chunk is read in pages of
  about one batch. A chunk holds every row of its values, so a value repeated in many rows makes one large chunk,
  and that value's rows are read in one streamed statement, never held in memory.
- A MySQL table without any index is one chunk per partition, read in one statement that holds a read view and the
  table's metadata lock while it streams; a large one is best read when a DDL on it is not expected.
- Each page of a chunk is its own statement, so a row whose place changes while its chunk is read, a MySQL row
  whose index value an update moves to a page already read or not yet read, or a Postgres row an update moves to
  another page, can be read twice or not at all; its change is in the stream either way, and the caller appends
  rows of a table without an identity.
- A Postgres table rewritten after planning fails its chunks, naming the storage they were planned on; the caller
  plans the snapshot again.
