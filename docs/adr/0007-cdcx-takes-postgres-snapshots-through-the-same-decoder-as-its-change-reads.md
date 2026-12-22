# cdcx takes Postgres snapshots through the same decoder as its change reads

A table's snapshot and the change reads that follow it load into the same destination table, so their Arrow
types and values must agree exactly. connector-x, the usual Arrow snapshot reader, has a type system of its own:
- it reads JSON into a value and writes it back compactly;
- it formats `inet` its own way;
- it has typed lists for a few array types only, and stops on the rest;
- it has no interval type.

Matching it would take a cast for each such column in the snapshot query, and a test to keep the two type
systems in line. supabase/etl, Materialize, Debezium and RisingWave all take the snapshot themselves.

A single `SELECT *` over a large table does not scale. It reads on one connection, holds one transaction for the
whole table, and a failure starts it over. The engines that split a snapshot do it one of two ways:
- supabase/etl and Materialize split a table into heap page ranges and read them with TID range scans. All ranges
  share one snapshot, exported by a transaction that stays open until the last range is read. The copy is exact,
  but that transaction holds back vacuum and keeps its lock for the whole table, and a failure starts the table
  over, because the snapshot ends with it. Without the shared snapshot an update can move a row from an unread
  range to a read one, and an unchanged TOAST value of that row is then in neither the snapshot nor the change.
- RisingWave and Debezium's incremental snapshots split a table by ranges of its primary key, each read in a short
  transaction of its own, and reconcile them with the changes by key. A row's key, not its place on disk, decides
  its chunk, so chunks read at different times fit together, and a failure repeats one chunk.

## Considered Options

- connector-x, with a snapshot query from cdcx whose casts make its output match change reads.
- A snapshot in cdcx that reads text rows and decodes them with the change reader's decoder.
- Splitting on heap page ranges under one exported snapshot, or on primary key ranges in independent transactions.
- Reading rows with a simple query, binary `COPY`, or text `COPY`.

## Decision

cdcx reads a Postgres table's snapshot itself, in two steps, and keeps its effect on the source to that of short
reads.

`plan_snapshot` splits a table into `SnapshotChunk` values by ranges of its row identity, `chunk_rows` rows each.
It steps through the key's index: `SELECT key FROM t WHERE (key) >= (start) ORDER BY key OFFSET chunk_rows
LIMIT 1` gives the key the next chunk starts at, so each planning query reads at most `chunk_rows` index entries.
A key with several columns is compared as a row, so chunks split within its leading column too. Bounds are the
key's values in Postgres text form, cast back to the column's type in the query. The first chunk is open at its
start and the last at its end, so keys added after planning are still read. A chunk is a plain, serializable
value: the table, its key's columns and their types, and the bounds. The caller keeps the plan and which chunks are done, reads
chunks in any order and on any number of connections, and after a failure reads the chunks not yet done. A table
without a row identity is an error: a change read needs one for updates and deletes, and a merge needs one too.
So is any relation that is not a table or a partitioned table. A partitioned table is split along its leaf
partitions, each chunk reading one leaf, and its rows carry the table's name, as change reads with
`publish_via_partition_root` do.

`PostgresSnapshot` reads one chunk, one page per batch, on a connection with the change reader's session
settings, which also turn off parallel query, so a page uses one backend. Each page is a short read-only
transaction that takes no lock of its own: only the share lock its `COPY` takes, as any read does, on the table
alone (`FROM ONLY`), never on its inheritance children. It checks the table still has the OID it had when the read started, and fails if not: a table
dropped and created again under the name holds other rows. It checks the table's row identity has the columns and
types the chunk was planned on, and fails if not: bounds cast to another type would sort differently, and chunks would overlap or leave gaps. It reads the
table's columns, and their types again when they changed since the last page, so a column added mid-chunk is in
the next batch. It runs `COPY (SELECT columns FROM t WHERE (key) > (last key read) AND (key) < (end) ORDER BY
key LIMIT page_rows) TO STDOUT` in text format (`>= (start)` for the first page): the same type output functions
pgoutput uses, and an index range scan that stops after the page. After the `COPY`, under the lock it holds until
the page commits, it reads the table's OID, row identity and columns again, and fails the page if a DDL committed
between the first read of the definition and the `COPY`, as its rows may not match the columns they were decoded
with. It reads the whole page and commits before it
returns the batch, so nothing is held while the caller works: no transaction, no snapshot, no lock. A page whose
values reach `batch_bytes` ends the batch there; the rows after it are read again by the next page, which asks for
as many rows of the page's average width as fit in `batch_bytes`, up to `batch_rows`; the first page asks for
`batch_rows`. A port of supabase/etl's COPY
text row parser (Apache-2.0) splits each row. The values go through the same table buffer and type conversion as
change rows, so a column has one Arrow type and one value format in both, with the same 1 GiB bound on a batch.
Binary `COPY` would need a second decoder per type, which is the divergence this design removes.

The columns are those pgoutput sends for a publication without column lists, in its order: every column that is
not dropped and not generated. Their types come from the same type catalog as change reads.

A snapshot batch has the same columns as a change batch of the table. Every row has `_cdc_op = "snapshot"`.
`_cdc_commit_ts` is the start time of the page's transaction. `_cdc_position` is 0, so any change row for the
same key sorts after it. `_cdc_unavailable` is empty.

The snapshot is simple, not exact. The caller takes its start position before planning and reads changes from
there. Planning and each chunk take that position and check the server against it. A primary must have flushed
it and must not have synchronous replication configured. The flush check does not establish visibility.
For a strict handoff, use a hot standby that waits until it has replayed the position, even if a corresponding
commit is still waiting on the primary. Each page sees its rows as of its own transaction. Changes between
the start position and a page can arrive twice, once in the page and once as changes. The caller's merge
on the row identity, ordered by `_cdc_position`, keeps the latest.

## Consequences

- Snapshot and change batches of a table share one schema, by construction. A test checks it for every type.
- The Postgres path needs no connector-x.
- A chunk that fails, or whose batches fail to convert, ends its read; the caller reads the chunk again.
- The source sees short read-only transactions on one backend each, one bounded index range read each, and no
  lock beyond the share lock the read itself takes, for one page at a time. Nothing holds back vacuum or makes DDL wait between pages,
  however long the caller takes over a batch.
- Pages of one chunk are not one consistent snapshot. A row that moves to a key the chunk already passed is read
  only as its change, as with rows moving between chunks.
- Rows past `batch_bytes` in a page are read twice from the source, bounded by the next page's smaller size.
- A large table is read in parallel, and a failure repeats one chunk only.
- Planning walks the row identity's index once. Chunk reads are index range scans, slower per row than a sequential
  scan of the heap.
- Delivery stays at-least-once across the switch from snapshot to changes, and a merge on the row identity is required.
- An update that changes a row's identity can move it from an unread chunk into a read one. It then arrives only
  as that update, and a TOAST value the update left unchanged is in neither; the row's `_cdc_unavailable`
  names the column.
