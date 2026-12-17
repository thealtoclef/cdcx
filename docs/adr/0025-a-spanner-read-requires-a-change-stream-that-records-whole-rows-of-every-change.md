# A Spanner read requires a change stream that records whole rows of every change

A change stream's options decide what its records hold. With its default `value_capture_type`
(`OLD_AND_NEW_VALUES`) an update holds only the columns it changed, so a row cannot be written without reading the
table; options can leave out inserts, updates or deletes, or some of a table's columns. The database is the
caller's to configure; cdcx only reads it.

## Considered Options

- Require a stream that records whole rows; or read any stream and fill missing columns from the table.
- Check the stream's options before the read; or find out from the records.

## Decision

A read names its change stream and checks it before it starts, failing with what to change: it must exist, its
`value_capture_type` must be `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`, it must not exclude inserts, updates or deletes (it may exclude TTL deletes, which keeps expired rows in the
destination),
its `partition_mode` (when set) must be `IMMUTABLE_KEY_RANGE`, whose partitions end in child partition records (a
`MUTABLE_KEY_RANGE` stream moves key ranges with other records, and a record of a kind the reader does not know
fails the read), and it must watch every requested table with all its
columns (`FOR ALL`, or the table without a column list). The database must use the GoogleSQL dialect. A delete holds
its key; with `NEW_ROW_AND_OLD_VALUES` it holds the deleted row's other columns too, and with `NEW_ROW` they are
NULL and listed in `_cdc_unavailable`. Filling missing columns from the table would read the table for every
update, and read it at a later time than the change.

## Consequences

- A database whose stream uses the default capture type needs one `ALTER CHANGE STREAM` before cdcx reads it.
- A misconfigured stream fails before any row is read, naming the option, or the table it does not watch with
  all its columns.
