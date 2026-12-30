# A table's row identity is its primary key or the unique index its source uses in its place

A caller merges a table's rows on a key: a change replaces the row stored under its key, and a snapshot is split
into ranges of it. A table without a primary key may still have a real key, one its source itself relies on to
identify a row. Postgres logs the columns of a `REPLICA IDENTITY USING INDEX` index as the key of every update and
delete. MySQL treats the first unique index on `NOT NULL` columns as the primary key of a table without one, and
InnoDB clusters the table on it. A caller with many databases cannot declare a key for each table by hand, and a
declaration could only repeat or contradict what the source already says. Some tables have no key at all, and the
source is not cdcx's to change: a table without one must still be read.

## Considered Options

- Require a primary key, and reject every other table.
- Read the key the source itself uses, from its catalog, and reject a table without one.
- Let the caller declare a key per table.
- Read the key the source itself uses, and read a table without one as rows without an identity, as Debezium and
  Flink CDC do.
- Key a table without one by a hash of its row.

## Decision

A table's row identity is read from the source on every read and every snapshot plan, and the caller declares
nothing:

- Postgres: the replica identity index, which Postgres only accepts unique, not partial, not deferrable and on
  `NOT NULL` columns, or else the primary key; an index's `INCLUDE` columns are not part of its key. The replica
  identity index comes first because it is what an update and a delete log of the old row: a table with a primary
  key and a replica identity index on other columns is identified by the index, in its snapshots and its changes
  alike, so a change names the row it replaces. A key that holds a stored generated column is no identity:
  pgoutput leaves generated columns out of the rows and keys it sends unless the publication publishes them, which
  snapshots do not read, so before Postgres 18 an update logs only part of such a key, and Postgres 18 refuses an
  update or a delete of the table. Merging on part of a key could collapse distinct rows, so the table is read as
  one without a key. A change read takes this from the catalog when it starts, as the stream does not show it.
- MySQL: the primary key, a generated invisible one or one on a column prefix included, or else the first unique
  index whose columns are all `NOT NULL`, whole and stored, without a prefix, an expression or a virtual generated
  column. That is the index the server promotes to primary key and InnoDB clusters the table on, so a snapshot
  range on it is read in clustered order, as on a primary key. `SHOW INDEX` lists the indexes in the server's
  order, the primary key first, then such unique indexes in their order in the table's definition, so the first
  one qualifying is that index; the `information_schema` views give no order.
- Spanner: the primary key, a generated key column included: a change stream leaves generated columns out of its
  records except a primary key's, which it always tracks, so snapshots read it too and their batches keep one
  schema with the changes. A table declared with `PRIMARY KEY ()` holds one row at most and has no key column.

This is not a fallback cdcx tries: it is the rule the source itself applies, and the catalog gives one answer.

A table without a row identity is read, never rejected: its batches mark no column, and the caller, which sees no
identity in a batch, appends its rows rather than merging them. Two equal rows cannot be told apart, so a hash of
the row as its key would collapse real duplicates into one; neither Debezium nor Flink CDC invents a key either.
An update of such a table yields the old row's delete before the new row, as an update that changes a key does:
nothing matches the new row to the old, and the delete tells an append-only destination the old row is gone.
MySQL's full row image and Postgres's `REPLICA IDENTITY FULL` log the whole old row; Spanner's change record holds
the old values its value capture type records, and the other columns are listed in `_cdc_unavailable`. Postgres
refuses an update or a delete of a published table without a replica identity unless it is `FULL`, so such a table
under the default identity only ever logs inserts. How its snapshot is split is its own decision.

An optional, read-only `discover_tables` call lists the tables of a named Postgres publication, a named Spanner
change stream, or a MySQL database. Postgres and Spanner include implicit membership when configured to capture
all tables. Tables outside the named publication or stream are not returned. MySQL has no named equivalent;
listing a table in its database does not guarantee that the server logs its changes.

Each entry gives the schema and table name, and a reason if discovery finds a table-level blocker, such as a
change stream that watches only some columns or a publication that filters rows. A table without a key is no
blocker. Discovery does not check source-wide replication settings or replace read-time validation. The caller
chooses the tables to read and decides whether and when to take snapshots. A caller that already has an explicit
list does not need discovery.

Snapshots and change reads use the same identity, so their batches merge on the same columns. Each batch marks the
identity's data columns with the Arrow field metadata `cdcx.identity` set to `true`, so the caller takes each
table's key from its batches. The marks follow the columns' order in the table, not the key's: pgoutput's Relation
message flags the identity's columns without their order in the key, and a snapshot batch and a change batch of
one table carry the same schema. A Postgres change read takes the columns its Relation message flags, except for a
table that logs full old rows or none, whose message flags every column or none: its identity is read from the
catalog when its Relation message arrives. A Relation message that flags no column, written while the table had
no key, starts batches without an identity, as the table had none then.

A partition published through its root with a replica identity other than the root's key logs its own key's
columns as the old key of its deletes and key changes, under the root, with the root's key columns NULL. The
stream holds nothing more, and the source is not cdcx's to change, so failing would stop the pipeline for good. The
read passes over such a delete, and over the delete of the old key of such an update, whose new row it yields
whole, and warns once per table when it ends with the count, telling the caller that a new snapshot removes the
rows they deleted. An update that also changed the root's key leaves its old row in the destination until then.

A MySQL read names a row's columns by undoing, from the catalog, the DDL after it, and undoes the identity the
same way. A primary key outranks every unique index, so only adding or dropping the primary key, or adding one of
its columns, changes the identity of a table that has one. A table without one may change it with any index
added, dropped or redefined: adding its identity's own index, dropping any index, or redefining a column, whose
nullability decides whether a unique index can identify a row. Before such a DDL the identity is unknown, and the
rows of the table written before it are read without an identity, as a table without one is: a guessed identity
could merge distinct rows, while rows without one are all kept.

## Consequences

- A keyless table with a qualifying unique index is read with no change at the source and no setting in cdcx.
- Every table a source logs is read: a table without a key arrives as rows without an identity, and the caller
  appends them, keeping duplicates as the source holds them. No table is rejected for its key.
- Delivery stays at-least-once, and without a key nothing removes a row delivered twice: a read resumed from a
  stored position, or a snapshot chunk reading a row its change also carries, leaves both copies in an appended
  table. Debezium and Flink CDC give no more for a table without a key. A caller that needs each row once takes a
  new snapshot into an empty table.
- The identity can change between reads, as a key is added, dropped or replaced; each batch carries the identity
  the source has then, and the caller, which keeps state, sees the change. Within one read, the rows before a
  change of the identity that cannot be undone carry none rather than the identity after it, and the read warns
  once per table with their count, as a caller merging the table must append them.
- A caller reads the merge key from each batch's schema, so a pipeline over many tables needs no per-table
  configuration.
