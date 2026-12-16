# cdcx-mysql

The MySQL source of cdcx: bounded reads of the binlog, by file position or GTID set, and primary key range
snapshots, as Arrow record batches. It supports the MySQL long-term support releases 8.4 and 9.7, the versions its
tests run on; Innovation releases (26.7, 26.10, ...), older servers and MariaDB are not supported.

A read needs MySQL's defaults: the binlog on, `binlog_format=ROW`, `binlog_row_image=FULL`, an empty
`binlog_row_value_options`, and `gtid_mode=ON` for a read by GTID set. The user needs `REPLICATION SLAVE`,
`REPLICATION CLIENT` and `SELECT` on the tables.

TLS is set in the connection URL: `require_ssl=true`, with `ssl_ca=<path to a PEM file>` for a server whose CA is
not a public one (Cloud SQL, RDS), and `verify_ca` or `verify_identity` set to `false` to skip a check: a server
whose certificate does not name its host, such as Cloud SQL reached by IP, needs `verify_identity=false`.

## Cost on the source

A read streams the binlog twice: once from its start to the server's current end, reading only DDL statements,
then from its start to its stop, decoding rows. Each pass is a replica's binlog dump; the server sends the binlog
as it would to a replica, and the first pass decodes no row. A read from a start far behind the server's end
sends that stretch twice. A snapshot page is one indexed range statement, with no transaction between pages.

## Known limitations and failure cases

Cases cdcx detects fail the read with an error naming the table and position; they are listed only when data is
lost even so, or when the caller has to act.

### Not detected: the read succeeds and the destination diverges

| Source event | What the binlog shows | What the caller does |
|---|---|---|
| A change made with `SET sql_log_bin = 0` | Nothing | Take a new snapshot of the table |
| `ALTER TABLE ... DROP PARTITION`, `TRUNCATE PARTITION` or `EXCHANGE PARTITION` on a requested table | The statement, but no row: the partition's rows leave (or enter) the table without a delete or insert. cdcx yields nothing for it, as Debezium does: a partition's name tells a destination nothing about which of its rows the partition held | Take a new snapshot of the table after the statement |
| A change made in a session with `binlog_format` set to `STATEMENT` or `MIXED` (a setting MySQL deprecates) | The SQL statement, but no row: its values before and after are not in the binlog. cdcx yields nothing for it, as Debezium does | Keep every session in `ROW` format; take a new snapshot of a table such a session changed |
| A snapshot chunk loaded after changes that followed it, such as a delete | The chunk brings back a row the delete removed | Load every snapshot chunk before the changes read from the snapshot's start position, and merge on the primary key ordered by `_cdc_position` |

### Detected or flagged, but data is lost or altered

| Case | What cdcx does | What the caller does |
|---|---|---|
| A column dropped or moved (`FIRST`, `AFTER`), an enum or set redefined, or a column redefined (`MODIFY`, `CHANGE`) as a type its earlier values do not read as (another kind of type, a narrower integer or one of other signedness, a decimal with fewer digits), with unread rows written before it | The read fails at the first such row, naming the DDL's position: the columns before it cannot be named | Take a new snapshot and read from the position it started at |
| An XA transaction that changes a requested table | The read fails naming the table and position: the binlog writes its rows when it is prepared, and whether it commits is a later statement, maybe past the stop. XA transactions of other tables are read through | Change the table outside XA transactions |
| An `ALTER TABLE` the server accepts but cdcx cannot parse (none of the forms its tests cover), with unread rows of its table written before it | The read fails at the first such row, naming the statement; other tables read on | Take a new snapshot of the table and read from the position it started at |
| A text column converted from another character set (latin1 to utf8mb4), with unread rows written before the conversion | The read fails at the first such row, naming the column and the character set: its bytes can be valid UTF-8 for another text | Take a new snapshot of the table and read from after the conversion |
| A DDL statement written while a read loads the catalog | The read fails before it reads a row | Retry the read |
| An online schema change (gh-ost, pt-online-schema-change) | The read follows the copy table through the swap: its rows before the swap are the requested table's, so its backfill arrives as inserts of rows that already exist | Merge on the primary key |
| `REORGANIZE PARTITION`, `COALESCE PARTITION`, `ADD PARTITION PARTITIONS n` on a `HASH` or `KEY` table, `PARTITION BY` or `REMOVE PARTITIONING` after a snapshot of the table was planned | The chunks of each partition whose rows could have moved fail, naming the partition and both bounds; a partition added above the last `RANGE` partition, or to a `LIST` table, fails no chunk, as it moves no rows | Take a new snapshot of the table |
| A requested table dropped after the read's start, under its name, including one dropped and created again during a snapshot | The read fails before it reads a row, naming the drop's position, since the destination holds the dropped table's rows. A table renamed away and then dropped, as an online schema change does, is not the requested table | Take a new snapshot and read from the position it started at |
| A requested table dropped and not created again | The read fails, since no table has the name | Remove the table from the requested tables |
| A zero date or datetime (`0000-00-00`), which `sql_mode` allows only when relaxed | The read fails naming the column, since Arrow has no such date | Fix the value at the source |
| A string column in a character set other than utf8mb4, utf8mb3 or ascii, such as latin1 | The read fails naming the column | Convert the column to utf8mb4 |
| A `datetime` | Read without a time zone, as MySQL stores it; a `timestamp` is read as a UTC instant | Interpret `datetime` in the application's zone |
| A row that changed between two pages of one snapshot chunk | Each page is its own statement, so a chunk is not one consistent snapshot; the change arrives in the change read | Merge on the primary key, as for any change during a snapshot |

### Not replicated at all

The binlog does not carry, and cdcx does not read: temporary tables, and changes to tables the read did not
request. A `TRUNCATE` of a requested table arrives as a `truncate` row.
