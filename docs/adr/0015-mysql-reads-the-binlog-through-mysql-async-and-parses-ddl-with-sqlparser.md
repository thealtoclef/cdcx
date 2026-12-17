# MySQL reads the binlog through mysql_async and parses DDL with sqlparser

A MySQL read is a replica's binlog dump: the reader registers with a server id, asks for the binlog from a file
position or a GTID set, and decodes its events (rotate, GTID, query, table map, rows, XID). The binlog's default
row metadata (`binlog_row_metadata=MINIMAL`) names no column, so the reader also reads the catalog, and it must
understand the DDL statements the binlog carries as query events to know a table's columns at each point.

## Considered Options

- Binlog protocol: `mysql_async` with its `binlog` feature, on `mysql_common`'s event decoders; or porting the
  decoder of another project.
- DDL: `sqlparser` with its MySQL dialect; `polyglot`, a SQL transpiler; or matching statements by hand.

## Decision

The binlog is read through `mysql_async` (features `binlog` and `default-rustls`), which opens the dump on
its own connection and yields `mysql_common` events; `mysql_common` is a direct dependency too, for the GTID types
it does not re-export. It is the MySQL driver most Rust projects use, maintained alongside its event decoders.

DDL is parsed with `sqlparser`'s MySQL dialect: it is the parser DataFusion, Materialize's tooling and many others
build on, and it returns a typed tree of `ALTER TABLE` operations. `polyglot` translates SQL between dialects, parses
fewer MySQL `ALTER TABLE` forms and returns nothing, without an error, for a statement in a version comment;
matching by hand is the parser cdcx must not write. Only statements whose first two words make them table DDL
(`ALTER TABLE`, `RENAME TABLE`, `CREATE TABLE`, `DROP TABLE`, `DROP DATABASE` or `DROP SCHEMA`, `TRUNCATE`) are
parsed; a statement that does not tokenize is parsed as an `ALTER TABLE`, whose parse fails naming it.

Upstream `sqlparser` does not parse MySQL's partition operations and options, table options, `CONVERT TO
CHARACTER SET`, `FORCE`, index renames and visibility, tablespace operations, or columns added in parentheses.
cdcx maintains a fork that adds them in the parser, with the parser's own tests, and depends on it pinned to a
commit; the fix stays in the parser rather than in cdcx.

An `ALTER TABLE` is parsed whole, partition options after the other operations included. One the server accepts
but the parser does not read, which none of the tested forms is, is an unknown change of the table it names: a
row of that table written before it fails the read naming the statement, and every other table reads on. A
statement whose table cannot be told fails the read.

`CREATE TABLE` is read up to its name, through the parser's primitives: the catalog gives the columns, so the
definition, its options (`/*!80016 DEFAULT ENCRYPTION='N' */`, which `SHOW CREATE TABLE` writes), its partitions and
any `SELECT` are not needed.

`mysql_common` reads a signed 24-bit integer from a rows event without extending its sign, so the decoder extends
it: a signed `mediumint` cannot exceed `0x7FFFFF`, so a larger value is the unextended negative.

## Consequences

- No wire protocol or event decoder is written in cdcx; a new event or type is a `mysql_common` upgrade.
- A DDL statement the parser cannot parse fails a read only of the table it names, and only for rows before it,
  naming its position, rather than being skipped.
- A git dependency keeps cdcx off crates.io, as its other forks already do. Upgrading `sqlparser` means rebasing
  the fork on the new upstream and running its tests.
