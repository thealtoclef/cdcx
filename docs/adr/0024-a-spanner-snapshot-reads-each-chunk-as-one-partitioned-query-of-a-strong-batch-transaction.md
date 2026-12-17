# A Spanner snapshot reads each chunk as one partitioned query of a strong batch transaction

A snapshot of a table is planned into primary key ranges by the shared planner, and the caller reads each chunk.
The rows must be at least as recent as the change read that follows starts, the read must take no lock, and a
caller must be able to move the read off the instance that serves production: Spanner Data Boost runs reads on
compute of its own, but only partitioned queries, which have no `ORDER BY` or `LIMIT`.

## Considered Options

- Read a chunk page by page, each page a single-use strong `ORDER BY <key> LIMIT n` query; or as one partitioned
  query in a strong batch read-only transaction.
- Plan the table as Spanner partitions stored by the caller, which share one read timestamp; or as primary key
  ranges, each partitioned when it is read.
- Execute a chunk's partitions one after another; or several at once, as RisingWave does with 16, each held whole
  in memory and yielded as it finishes.

## Decision

Each chunk is read in a new strong batch read-only transaction: its key range is one query, `SELECT <columns> FROM
<table> WHERE <range>`, which Spanner splits with `PartitionQuery`, and the partitions are executed one after
another, each streamed into batches. `SnapshotOptions::data_boost` (`data_boost=False` by default in Python) executes them on Data Boost. All
partitions read at the transaction's timestamp, which becomes every row's `_cdc_commit_ts`, so a chunk is one
consistent snapshot; a strong read sees every transaction committed before it, so a snapshot started after a change
read's start misses none of them. Read-only transactions take no lock.

Chunks stay primary key ranges, as RisingWave's Spanner backfill keeps them. Spanner partitions of a whole table are
tied to the session and transaction that made them and read at one timestamp, which must stay within the database's
version retention period (one hour by default): a table not read within it would be read again from the start, and
no chunk could be retried alone. A key range chunk is planned once and read whenever the caller likes; its
partitions live only while it is read.

The partitions of a chunk run one after another: the caller already reads chunks in parallel, so a batch holds
only its own rows, the batches come in partition order, and the source's load is the number of chunks the caller
reads at once. A partitioned query returns rows in no set order, which the merge on the primary key does not need.

A range is written as comparisons of the key's columns in key order, with each bound a query parameter of its
column's type. The index orders an ascending column from NULL up and a descending one down to NULL, so each
comparison keeps NULL on its side of the bound, and planning queries order by the index, descending columns
included. A nullable key column holds NULL, and a bound that falls on one holds it too: a NULL bound compares in the
same index order (an ascending column's NULL is at or before every value, a descending column's at or after), so it
splits the table there like any other bound.
A key of `FLOAT32`, `FLOAT64`, `JSON`, `PROTO` or `ENUM` cannot be split into ranges and fails the plan. Spanner
splits tables by its own key ranges, which a query never names, so a Spanner snapshot has no partitions of its own
in a chunk's description.

## Consequences

- A chunk is one consistent snapshot at its transaction's timestamp; different chunks read at different
  timestamps, and the change read reconciles them, as for the other sources.
- Planning runs on the instance: its `LIMIT 1 OFFSET n` queries cannot be partitioned, so cannot use Data Boost.
- A chunk must be read within the version retention period, since its partitions read at one timestamp; a longer
  one fails with Spanner's error, and smaller chunks fix it.
- Data Boost needs the `spanner.databases.useDataBoost` permission and is billed apart from the instance.
