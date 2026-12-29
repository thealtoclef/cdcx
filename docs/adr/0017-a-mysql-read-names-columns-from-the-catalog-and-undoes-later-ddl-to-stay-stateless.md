# A MySQL read names columns from the catalog and undoes later DDL, to stay stateless

Under the default `binlog_row_metadata=MINIMAL`, a rows event carries each column's type but not its name, and the
current catalog describes the table as it is now, not as it was when an unread row was written. Debezium keeps a
schema history topic, replaying every DDL since the snapshot, which is state cdcx does not keep: the caller stores
only a position. Taking a new snapshot after every DDL is too costly for the caller.

## Considered Options

- A schema history the caller stores with the position.
- Read with the current catalog, failing on any DDL between the start and now (python-mysql-replication 0.x reads
  with the current catalog without checking, and misreads rows written before a DDL).
- Read the catalog, then undo the DDL written after the start, latest first, to know the table at each row.

## Decision

A read loads the catalog between two reads of the binlog's end, P_a and P_b, then streams the binlog from its
start to P_b once, reading only DDL. A DDL after P_a may or may not show in the catalog, so the read fails
(`CatalogRaced`) and the caller retries. Each requested table's history is built by undoing, from the catalog,
each DDL after the start, latest first:

- an added column is removed; a renamed column, or one changed in place, takes its old name;
- a renamed table, by `RENAME TABLE` or `ALTER TABLE ... RENAME`, takes its old name, so an online schema change
  (gh-ost, pt-online-schema-change) is followed through the swap: rows of the copy table before the swap are the
  requested table's;
- a created table did not exist before, so a row under its name then belongs to another table. The binlog logs a
  `CREATE TABLE IF NOT EXISTS` whether or not the table existed, so it created the table only when the latest DDL
  of its name before it (a drop, or a rename away) left none; after a create or a rename to its name it changed
  nothing, and with no DDL of its name since the read's start it reads as changing nothing, since had it created
  the table, no row was written under the name before it.

A dropped column, a moved column (`FIRST`, `AFTER`), an enum or set redefined (its old labels are unknown) and an
`ALTER TABLE` that does not parse leave the columns before them unknown. A row of the table written before such a
DDL fails the read (`ColumnsUnknown`), naming the DDL's position and telling the caller to take a new snapshot.

A column changed in place (`MODIFY`, `CHANGE`) may hold values of another type before it, which the catalog no
longer shows. Each table map gives the type and signedness its rows were written with, so a row before such a DDL
is read only when its later definition reads that type the same: the same kind of value, an integer no wider and
of the same signedness, a decimal of no more digits on either side of the point. Any other fails the read
(`ColumnsUnknown`) naming the column and the DDL, rather than misreading a signed value as unsigned or failing on a
cast.

A character set conversion keeps the columns: each table map gives the character set its rows were written in,
and each text value is decoded from it, so rows written in latin1 before a conversion to utf8mb4 read as the text
they hold, never as the other text their bytes can also be in UTF-8.

A `DROP TABLE` (or `DROP DATABASE`) of a requested table under the name it had then, after the read's start, fails
the read before it reads a row (`TableDropped`): the destination holds the dropped table's rows, which no change
removes, whether or not a row of it is in the range. A table renamed away and then dropped, as gh-ost and
pt-online-schema-change do with the original, is not the requested table at its drop, so a swap reads through.
This also covers a table dropped and created again while a snapshot is read, since the caller reads changes from
the snapshot's start; MySQL has no table id that survives a rebuild and can be looked up by name, so a snapshot
does not check for it itself. Each table map event
is checked against the history's column count, so an undo that went wrong fails rather than misreads.

A DDL is its own transaction; a `TRUNCATE` of a requested table is read as a `truncate` row, and a table whose
columns changed starts a new batch.

## Consequences

- cdcx keeps no state and needs no server setting beyond the defaults; the common DDL (adding and renaming
  columns, online schema changes) is read through.
- A read streams the binlog twice: once from the start to the server's end for DDL, once from the start to the
  stop for rows. The first pass decodes no row; its cost is the server sending the binlog, as a replica's would.
  A GTID start with a gap holds transactions written after ones it lacks; the dump skips them, and with them
  their DDL, which the rows of the gap need undone. The first pass therefore also reads each region the dump
  skipped after the first transaction it sent, by file position, the dump marking where it resumed with a
  heartbeat. A start without a gap skips nothing after it, and costs nothing more.
- A dropped or moved column with unread rows before it needs a new snapshot.
