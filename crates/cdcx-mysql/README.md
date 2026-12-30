# cdcx-mysql

The MySQL source of cdcx: bounded reads of the binlog, by file position or GTID set, and range snapshots, as Arrow
record batches. It supports MySQL 8.0 from 8.0.26, which managed services still run, and the
long-term support releases 8.4 and 9.7; its tests run on the newest patch release of each. Innovation releases (26.7,
26.10, ...), servers older than 8.0.26 and MariaDB are not supported.

A read needs MySQL's defaults: the binlog on, `binlog_format=ROW`, `binlog_row_image=FULL`, and `gtid_mode=ON`
for a read by GTID set. A partial JSON update (`binlog_row_value_options=PARTIAL_JSON`) is read whole: its edits
are applied to the document in the row's before image, as a replica applies them. The user needs `REPLICATION SLAVE`,
`REPLICATION CLIENT` and `SELECT` on the tables.

A table's row identity, the columns a caller merges its rows on and a snapshot splits it by, is its primary key, a
generated invisible one (`my_row_id`) included, or else the first unique index whose columns are all `NOT NULL`,
whole and stored, without a prefix, an expression or a virtual generated column: the index InnoDB clusters a table
without a primary key on, which the server lists in `SHOW INDEX` before any other. Each batch marks those columns
with the Arrow field metadata `cdcx.identity` set to `true`.

A table with neither is read as rows without an identity: its batches mark no column, so the caller appends them,
keeping duplicates as the table holds them. Delivery is at-least-once, and with no key to merge on, a row delivered
twice stays twice: a read resumed from a stored position, or a snapshot chunk reading a row its change also carries.
A caller that needs each row once takes a new snapshot into an empty table. An update yields a delete of the whole
old row, from the full row image, before the new row. Its snapshot is one chunk per partition, whatever its indexes:
MySQL gives a row no address to range over, so the chunk is read in one statement whose rows stream into batches.
The statement timeout does not apply to it, and while it runs it holds a read view and the table's metadata lock, so
a DDL on the table waits for it. The server waits up to an hour for the caller to take the next batch, set on the
streaming session only; a caller that pauses longer fails the chunk and reads it again. A caller that stops reading
the chunk ends the statement on the server at once.

## Positions and replica reads

A batch's position is where a read resumes without losing a later batch's rows. A batch that ends inside a
transaction carries a position from before that transaction, because the binlog writes the rows before the
transaction's commit, so a read resumed from it can deliver rows again. Apply changes in source order and make
replay idempotent, for example by merging on row identity and tracking the source position.

A file position includes the UUID of the server that wrote it: `file:<server-uuid>:<binlog-file>:<offset>`.
Store the whole string as returned by `current_position` or the change reader. cdcx refuses to read it on
a different server. A bare legacy `file:<binlog-file>:<offset>` has no verified server identity; take a new
snapshot rather than assigning it the UUID of the current endpoint. The UUID cannot detect a binlog reset on
the same server. GTID positions keep their existing format and can resume on a server with the required history.

When reading the binlog from a replica, pass `replica=True` in Python or `replica: true` in Rust to
`current_position`, the change read, and `binlog_health`. cdcx then refuses a server with
`log_replica_updates=OFF`: the replica may apply upstream writes without writing them to its own binlog.
This check does not verify that the replica is caught up or that its replication filters include the tables.

`binlog_health` checks whether a saved position belongs to the source and is still available without opening a
binlog stream. Its `backlog_bytes` estimates the remaining bytes from a file position, across all tables.
It is absent for GTID positions. A foreign, purged, or ahead position is an error, as in a change read.

TLS is set in the connection URL: `require_ssl=true`, with `ssl_ca=<path to a PEM file>` for a server whose CA is
not a public one (Cloud SQL, RDS), and `verify_ca` or `verify_identity` set to `false` to skip a check: a server
whose certificate does not name its host, such as Cloud SQL reached by IP, needs `verify_identity=false`.

## Cost on the source

Planning and reading snapshot chunks accept optional `lock_timeout` and `statement_timeout` in Python, in
seconds, or `SnapshotTimeouts` in Rust. They must be positive when supplied and apply only to the snapshot
connection. MySQL applies the lock timeout per metadata lock attempt, rounded up to whole seconds, and the
statement timeout to read-only `SELECT` statements, rounded up to milliseconds. Omitted values keep the session
settings. These limits do not set a deadline for the whole plan or chunk.

A read streams the binlog twice: once from its start to the server's current end, reading only DDL statements,
then from its start to its stop, decoding rows. Each pass is a replica's binlog dump; the server sends the binlog
as it would to a replica, and the first pass decodes no row. A read from a start far behind the server's end sends
that stretch twice. A GTID start with a gap also reads again, by file position, each stretch the dump skipped
after the gap, for its DDL. A start before which an XA transaction was prepared and after which it committed also
reads the binlog files before it, nearest first, up to the one holding the prepare, then streams again from the
prepare for DDL. A snapshot page is one
indexed range statement, with short catalog queries for the key, the columns and the partition bound around it,
and no transaction between pages.

## Logging

cdcx logs through `tracing` under the target `cdcx.mysql`; in Python the events arrive on the `logging` logger of that
name, which has only a `NullHandler` until the application configures logging. An error that is returned (raised in
Python) is not logged too. WARN is for what the caller must act on that did not fail the operation, as the cases below
that say so mention; INFO marks each read and snapshot chunk starting and ending, with what it yielded, and other
notable steps; DEBUG is per batch. No event holds a row value, a snapshot chunk's bounds, a connection string or a
credential.

## Known limitations and failure cases

Cases cdcx detects fail the read with an error naming the table and position; they are listed only when data is
lost even so, or when the caller has to act.

### Not detected: the read succeeds and the destination diverges

| Source event | What the binlog shows | What the caller does |
|---|---|---|
| A change made with `SET sql_log_bin = 0` | Nothing | Take a new snapshot of the table |
| A binlog reset on the same server | A checkpoint can fail while its file or GTIDs are absent. If the server reuses the coordinates or GTIDs, the read can instead accept a position that refers to unrelated events | Discard both file and GTID checkpoints and take a new snapshot after a known reset |
| A snapshot chunk loaded after changes that followed it, such as a delete | The chunk brings back a row the delete removed | Load every snapshot chunk before the changes read from the snapshot's start position, and merge on the row identity ordered by `_cdc_position` |

### Detected or flagged, but data is lost or altered

| Case | What cdcx does | What the caller does |
|---|---|---|
| `ALTER TABLE ... DROP PARTITION`, `TRUNCATE PARTITION`, `EXCHANGE PARTITION`, or a `DISCARD` or `IMPORT` of a partition's or the table's tablespace, on a requested table, or an `EXCHANGE PARTITION` with a requested table | The binlog holds the statement but no row: the rows leave (or enter) the table without a delete or insert. cdcx yields nothing for it, as Debezium does, since a partition's name tells a destination nothing about which rows it held, and logs a warning naming the table, the position and the operation | Take a new snapshot of the table after the statement |
| A change, `LOAD DATA` included, made in a session with `binlog_format` set to `STATEMENT` or `MIXED` (a setting MySQL deprecates) | The binlog holds the SQL statement but no row, so its values are not there. cdcx yields nothing for it, as Debezium does, and logs one warning per read with the number of such statements and the first one's position; it cannot tell which table a statement changed, so the warning counts them on every table | Take a new snapshot of the tables such a session changed |
| A column dropped or moved (`FIRST`, `AFTER`), an enum or set redefined, or a column redefined (`MODIFY`, `CHANGE`) as a type its earlier values do not read as (another kind of type, a narrower integer or one of other signedness, a decimal with fewer digits), with unread rows written before it | The read fails at the first such row, naming the DDL's position: the columns before it cannot be named | Take a new snapshot and read from the position it started at |
| An XA transaction prepared and not yet committed or rolled back at a read's stop, of any table | The returned position covers it: by GTID set it leaves out the prepare's GTID, by file position it is where the prepare begins, so the next read receives it again and yields its rows at its commit. By file position the next read also reads again the transactions after the prepare; by GTID set the server's dump reads from the prepare's binlog file, and the read reads again, for their DDL, the transactions between the prepare and its start. A transaction left prepared holds the position there until someone decides it | Merge on the row identity; decide a transaction left prepared (`XA RECOVER`, then `XA COMMIT` or `XA ROLLBACK`) |
| An `XA COMMIT` after a start read from the server while its transaction was prepared, as before a snapshot | The read finds the prepare in the binlog before its start and reads from there; by file position it reads again the transactions between them. If the binlog no longer holds the prepare, the read fails naming the XID. A prepare without a GTID fails a read by GTID set | Merge on the row identity; after the failure, take a new snapshot |
| XA transactions whose held rows of the requested tables take more than `batch_bytes` in memory: the one being read, and those prepared and not yet decided | The read fails naming the XID that crossed it: rows are held until their transaction commits | Raise `batch_bytes` |
| An `ALTER TABLE` the server accepts but cdcx cannot parse (none of the forms its tests cover), with unread rows of its table written before it | The read fails at the first such row, naming the statement; other tables read on | Take a new snapshot of the table and read from the position it started at |
| The primary key added or dropped, or a column added to it, or on a table without a primary key, any index dropped, the identity's unique index added, or a column redefined, with unread rows of the table written before it | The rows written before it are read without an identity, as a table without one is, since the identity they had cannot be told; an update among them yields the old row's delete. When the table has a row identity after the DDL, or the DDL dropped its primary key, the read warns once per table with their count | Append those rows, or take a new snapshot and read from the position it started at |
| A start GTID set holding transactions the server never executed, as after a failover to a replica that lagged behind the primary | The read fails naming the missing transactions: their changes exist only on the former primary | Take a new snapshot, or remove those transactions from the stored position to accept that their changes are lost |
| A DDL statement written while a read loads the catalog | The read fails before it reads a row | Retry the read |
| An online schema change (gh-ost, pt-online-schema-change) | The read follows the copy table through the swap: its rows before the swap are the requested table's, so its backfill arrives as inserts of rows that already exist | Merge on the row identity |
| `REORGANIZE PARTITION`, `COALESCE PARTITION`, `ADD PARTITION PARTITIONS n` on a `HASH` or `KEY` table, `PARTITION BY` or `REMOVE PARTITIONING` after a snapshot of the table was planned | The chunks of each partition whose rows could have moved fail, naming the partition, and both bounds when it still exists with another bound; a partition added above the last `RANGE` partition, or to a `LIST` table, fails no chunk, as it moves no rows | Take a new snapshot of the table |
| A requested table dropped after the read's start, under its name, including one dropped and created again during a snapshot | The read fails before it reads a row, naming the drop's position, since the destination holds the dropped table's rows. A table renamed away and then dropped, as an online schema change does, is not the requested table | Take a new snapshot and read from the position it started at |
| A requested table dropped and not created again | The read fails, since no table has the name | Remove the table from the requested tables |
| A zero date, datetime or timestamp (`0000-00-00`), a date with a zero month or day (`2024-05-00`), or a day past its month's end (`2020-02-31`, under `ALLOW_INVALID_DATES`), which `sql_mode` allows only when relaxed | Read as NULL, since no Arrow date holds it, so a partial date's year and month are lost, and the row is kept; the read or snapshot chunk warns once per column with the count of such values, never a value | Nothing; a zero date and a SQL NULL are the same in the destination |
| Text in a character set other than UTF-8 (latin1, cp1251, sjis, gbk, utf16, ...), including rows written before a conversion of the column | Read as UTF-8 text: a snapshot as the server converts it, a change from the character set its table map gives for the row. Bytes not valid in it, and bytes outside ASCII in a character set cdcx does not decode (dec8, swe7, armscii8, ...), become U+FFFD, and the read warns once per column with the count | Nothing |
| A `datetime` | Read without a time zone, as MySQL stores it; a `timestamp` is read as a UTC instant | Interpret `datetime` in the application's zone |
| A row that changed between two pages of one snapshot chunk | Each page is its own statement, so a chunk is not one consistent snapshot; the change arrives in the change read | Merge on the row identity, as for any change during a snapshot |

### Not replicated at all

The binlog does not carry, and cdcx does not read: temporary tables, and changes to tables the read did not
request. A `TRUNCATE` of a requested table arrives as a `truncate` row.
