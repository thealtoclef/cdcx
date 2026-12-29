# cdcx-spanner

The Spanner source of cdcx: bounded reads of a change stream, between two commit timestamps, and primary key range
snapshots, as Arrow record batches. It reads GoogleSQL-dialect databases; PostgreSQL-dialect databases are not
supported.

A table's row identity, the columns a caller merges its rows on and a snapshot splits it by, is its primary key. Each
batch marks those columns with the Arrow field metadata `cdcx.identity` set to `true`. A table declared with
`PRIMARY KEY ()`, which holds one row at most, has no key column: its batches mark none, so the caller appends them,
an update yields a delete of the old row, with the old values the stream records, before the new row, and its
snapshot is one chunk. A change stream leaves generated columns out of its records, except a primary key's, which it
always tracks, so a generated key column is read in changes and snapshots alike, and the other generated columns in
neither.

A read needs a change stream that records whole rows: `value_capture_type` `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`,
no `exclude_insert`, `exclude_update` or `exclude_delete`, `partition_mode` unset or
`IMMUTABLE_KEY_RANGE`, and every requested table watched with all its columns. A delete carries the deleted row's
values under `NEW_ROW_AND_OLD_VALUES`; under `NEW_ROW` only its key, and the other columns are NULL and listed in
`_cdc_unavailable`.
The credentials need `spanner.databases.select`, and for snapshots `spanner.databases.beginReadOnlyTransaction` and
`spanner.databases.partitionQuery`, on the database; the `roles/spanner.databaseReader` role holds all three.

A connection names the database as `projects/<project>/instances/<instance>/databases/<database>` and its
credentials: Application Default Credentials, a service account key in Google's JSON form, or the emulator's
`host:port`. The client itself sends every connection to the emulator `SPANNER_EMULATOR_HOST` names, so a connection
fails while it is set, unless its credentials name that same emulator.

## Cost on the source

A read queries each partition of the change stream from its start to its stop, every ready partition at once, with
a heartbeat every 5 seconds; a database with many partitions sees as many concurrent change stream queries. A read
from a start far behind its stop reads that whole stretch of the stream. A snapshot chunk is one partitioned
query of its key range in a strong batch read-only transaction, its partitions executed one after another; with
`data_boost` set they run on Spanner Data Boost, compute apart from the instance, which needs the
`spanner.databases.useDataBoost` permission and is billed apart. Planning runs on the instance and reads up to
`chunk_rows + 1` keys per chunk.

## Logging

cdcx logs through `tracing` under the target `cdcx.spanner`; in Python the events arrive on the `logging` logger of
that name, which has only a `NullHandler` until the application configures logging. An error that is returned (raised
in Python) is not logged too. WARN is for what the caller must act on that did not fail the operation; INFO marks each
read and snapshot chunk starting and ending, with what it yielded, and other notable steps; DEBUG is per batch. No
event holds a row value, a snapshot chunk's bounds, a connection string or a credential.

## Known limitations and failure cases

Cases cdcx detects fail the read with an error naming what failed and where (the table, column, partition or
option); they are listed only when data is
lost even so, or when the caller has to act.

### Not detected: the read succeeds and the destination diverges

| Source event | What the change stream shows | What the caller does |
|---|---|---|
| A transaction excluded from change streams (`exclude_txn_from_change_streams`, allowed by `allow_txn_exclusion`) | Nothing | Take a new snapshot of a table such a transaction changed |
| A row deleted by a TTL policy, with the stream's `exclude_ttl_deletes` set | Nothing: the delete is left out, as the option asks | Nothing, if the destination keeps expired rows; otherwise leave the option off, and TTL deletes arrive as deletes |
| A column added with a `DEFAULT`, or a generated column, whose values Spanner fills in for existing rows | Nothing for the existing rows; a generated column outside the primary key is never in a change record, so cdcx leaves it out of snapshots too | Take a new snapshot of the table after adding a column with a default |
| A table renamed after the read's start, requested by its new name | Its changes before the rename, under the old name, which the read does not request, so it skips them | Take a new snapshot after a rename and read from the position it started at |
| A snapshot chunk loaded after changes that followed it, such as a delete | The chunk brings back a row the delete removed | Load every snapshot chunk before the changes read from the snapshot's start position, and merge on the primary key ordered by `_cdc_position` |

### Detected or flagged, but data is lost or altered

| Case | What cdcx does | What the caller does |
|---|---|---|
| A read whose start is older than the stream's retention period (one day by default) | The read fails with Spanner's error | Take a new snapshot and read from the position it started at |
| A table renamed after the read's start, requested by its old name | The read fails before it reads a row, as no table has the name | Request the table by its new name, take a new snapshot, and read from the position it started at |
| A stream changed to record only changed columns, or to leave a requested table's columns out | The read fails before it reads a row, naming the option, or the table the stream does not watch with all its columns | Take a new snapshot of the table once the stream records whole rows of it again, and read from the position it started at |
| A `TIMESTAMP` written with digits below a microsecond | The digits are dropped, as Arrow's microsecond timestamps hold every year Spanner does | None needed; keep the value in a `STRING` column if they matter |
| A `PROTO` or `ENUM` column | Read as the serialized message and as the enum's number | Decode them with the proto descriptors |
| A partition that sends nothing, not even a heartbeat, for 60 seconds | The read fails naming the partition | Retry the read |
| A snapshot chunk that takes longer to read than the database's version retention period (one hour by default) | The chunk fails with Spanner's error, as its partitions all read at one timestamp | Plan smaller chunks |

### Not replicated at all

A change stream does not carry, and cdcx does not read: changes to tables the read did not request, and schema
changes, which arrive as the new columns of the table's next change.

### The emulator

The emulator, which the tests run on, writes a NULL array element into a change record as the string `"NULL"`, and
stalls on such a write to a watched table; the tests read NULL array elements from snapshots only.
