# A table's row identity is its primary key or the unique index its source uses in its place

A caller merges a table's rows on a key: a change replaces the row stored under its key, and a snapshot is split
into ranges of it. A table without a primary key may still have a real key, one its source itself relies on to
identify a row. Postgres logs the columns of a `REPLICA IDENTITY USING INDEX` index as the key of every update and
delete. MySQL treats the first unique index on `NOT NULL` columns as the primary key of a table without one, and
InnoDB clusters the table on it. A caller with many databases cannot declare a key for each table by hand, and a
declaration could only repeat or contradict what the source already says.

## Considered Options

- Require a primary key, and reject every other table.
- Read the key the source itself uses, from its catalog, and reject a table without one.
- Let the caller declare a key per table.
- Read a table without a key as append-only, as Debezium and Flink CDC do, or key it by a hash of its row.

## Decision

A table's row identity is read from the source on every read and every snapshot plan, and the caller declares
nothing:

- Postgres: the primary key, or else the replica identity index, which Postgres only accepts unique, not partial,
  not deferrable and on `NOT NULL` columns; an index's `INCLUDE` columns are not part of its key. A table with a
  primary key and a replica identity index on other columns stays rejected: its updates and deletes would carry
  another key than the one its rows are merged on.
- MySQL: the primary key, a generated invisible one or one on a column prefix included, or else the first unique
  index whose columns are all `NOT NULL`, whole and stored, without a prefix, an expression or a virtual generated
  column. That is the index the server promotes to primary key and InnoDB clusters the table on, so a snapshot
  range on it is read in clustered order, as on a primary key. `SHOW INDEX` lists the indexes in the server's
  order, the primary key first, then such unique indexes in their order in the table's definition, so the first
  one qualifying is that index; the `information_schema` views give no order.
- Spanner: the primary key. A table declared with `PRIMARY KEY ()`, which holds one row, has no key column, and a
  generated key column is one change records leave out: both are rejected.

This is not a fallback cdcx tries: it is the rule the source itself applies, and the catalog gives one answer.

An optional, read-only `discover_tables` call lists the tables of a named Postgres publication, a named Spanner
change stream, or a MySQL database. Postgres and Spanner include implicit membership when configured to capture
all tables. Tables outside the named publication or stream are not returned. MySQL has no named equivalent;
listing a table in its database does not guarantee that the server logs its changes.

Each entry gives the schema and table name, and a reason if discovery finds a table-level blocker, such as a
missing key or a change stream that watches only some columns. MySQL fails discovery if hidden key metadata
prevents deciding whether an index qualifies. Discovery does not check source-wide replication settings or
replace read-time validation. The caller chooses the tables to read and decides whether and when to take
snapshots. A caller that already has an explicit list does not need discovery.

A table without one is rejected, with an error naming what its source would accept. Its updates and deletes cannot
be applied to one row; two equal rows cannot be told apart, so a hash of the row as its key collapses real
duplicates; and its snapshot has no range to walk: a MySQL table without such a key is clustered on a hidden row
id SQL cannot read, and a Postgres page range moves under updates and `VACUUM FULL`.

Snapshots and change reads use the same identity, so their batches merge on the same columns. Each batch marks the
identity's data columns with the Arrow field metadata `cdcx.identity` set to `true`, so the caller takes each
table's key from its batches. The marks follow the columns' order in the table, not the key's: pgoutput's Relation
message flags the identity's columns without their order in the key, and a snapshot batch and a change batch of
one table carry the same schema. A Postgres change read takes the columns its Relation message flags, except for a
table that logs full old rows or none, whose message flags every column or none: its identity is read from the
catalog when its Relation message arrives. A Relation message that flags no column, written while the table had
no key, fails the read at its position, naming it: the rows there have no identity to mark, and a read from after
it, with a new snapshot, has one.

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
nullability decides whether a unique index can identify a row. Before such a DDL the identity is unknown, and a
row of the table written before it fails the read, naming the DDL, as a row whose columns cannot be named does.

## Consequences

- A keyless table with a qualifying unique index is read with no change at the source and no setting in cdcx.
- The identity can change between reads, as a key is added, dropped or replaced; each batch carries the identity
  the source has then, and the caller, which keeps state, sees the change. Within one read, a change of the
  identity fails the rows before it rather than marking them with the identity after it.
- A caller reads the merge key from each batch's schema, so a pipeline over many tables needs no per-table
  configuration.
- A truly keyless table needs a key at the source; for MySQL, `sql_generate_invisible_primary_key` gives one to the
  tables created while it is on.
