# cdcx

Read change data capture (CDC) streams from databases as Arrow record batches, through a bounded, stateless reader
that a pipeline calls and that keeps no state of its own.

cdcx reads the changes between two positions in a database's change stream and then stops. The caller stores the
position and decides when to read next. cdcx also reads table snapshots through the same decoder, so a table's
snapshot and its changes share one Arrow schema and merge on the same key. Each engine lives in its own crate
behind shared core traits, so adding a source does not change how the others are read.

## What it is

- **Bounded and stateless**: `read(start, stop)` returns what changed between two positions, then ends. There is no
  state store, no scheduler and no background process. The caller keeps positions as plain values. MySQL file
  positions include the source UUID so the reader can reject a different server.
- **Arrow out**: a read yields record batches one at a time, each with rows of a single table and at most
  `batch_rows` rows, plus metadata columns `_cdc_op`, `_cdc_commit_ts`,
  `_cdc_position` and `_cdc_unavailable`. One source type maps to one Arrow type, in snapshots and changes alike.
- **Snapshots as bounded reads**: a table is planned into chunks along its row identity, or for a table without
  one along what its engine offers (index values, pages), and each page of a chunk is read with a bounded query. The caller decides when to take a snapshot and how to spread its chunks.
- **Row identity from the source**: each table's merge key is read from the source's catalog and marked in every
  batch (`cdcx.identity` field metadata), so a pipeline over many tables needs no configuration per table. A table
  without one is read too, its batches marking no column, for the caller to append.
- **Minimal source impact**: cdcx works with the engine's default configuration and never changes the source. It
  takes no lock beyond the one any plain read takes, and holds no long-running transaction.
- **Fails loudly**: an unknown type, an unparseable DDL statement or a gap in the stream is an error that names
  what and where, never a silent skip or a guessed value.

## Quickstart

cdcx is a Rust library with a Python package built on PyO3. The example below uses the Postgres source; every
engine has its own module with the same shape: current position, read, plan snapshot, snapshot.

```python
from cdcx import postgres

connection = "postgresql://cdc@db.example.com/app"
tables = [("public", "orders")]
position = postgres.prepare(connection=connection, slot="cdcx", publication="cdcx", tables=tables)

for chunk in postgres.plan_snapshot(connection=connection, table=tables[0], position=position, position_wait=0):
    for batch in postgres.snapshot(connection=connection, chunk=chunk, position=position, position_wait=0):
        ...  # load the snapshot rows

stop = postgres.current_position(connection)
changes = postgres.read(
    connection=connection, slot="cdcx", publication="cdcx", tables=tables,
    start=position, stop=stop, slot_wait=30, stored=None,
)
for table, batch, position in changes:
    ...  # load the batch, then store `position`
```

A read is at least once. A batch's position is where a read resumes without losing a later batch's rows, and a
batch that ends inside a transaction carries a position from before that transaction, so a read resumed from it
can deliver those rows again. Apply changes in source order and make replay idempotent, for example by merging
on the marked row identity and tracking the source position.

Each engine's crate README (`crates/cdcx-<engine>/README.md`) lists its requirements, setup and known limits.

## Cloud SQL

The native Rust connector supports Cloud SQL for MySQL and PostgreSQL without a separate proxy process. For Python,
use `cdcx.cloud_sql.CloudSqlBridge` to start an in-process loopback bridge through the same native connector:

```python
from cdcx import mysql
from cdcx.cloud_sql import CloudSqlBridge

with CloudSqlBridge(
    instance="project:region:instance",
    ip_type="private",
    iam_database_authentication=True,
) as bridge:
    connection = f"mysql://user@127.0.0.1:{bridge.port}/db?prefer_socket=false"
    position = mysql.current_position(connection=connection, kind="gtid")
```

Use the bridge port in the MySQL URL or PostgreSQL DSN just as you would use a local proxy endpoint. The bridge
owns the native Cloud SQL TLS, IP selection and IAM database authentication settings; both databases still need
their normal replication grants and instance settings. Keep the bridge alive for the reads that use it and call
`close()` (or exit its `with` block) when done. `close()` stops the listener; active connections through it fail.

The native connector verifies the Cloud SQL server certificate as Google's official connectors do: it must chain
to the instance's server CA, and then identify the instance, never the IP address dialled. Any CA mode accepts a
subject alternative name matching one of the instance's DNS names from its connect settings. An instance on the
legacy per-instance CA (`GOOGLE_MANAGED_INTERNAL_CA`) also accepts the Subject CN `project:instance`. An instance
on a shared CAS CA must list a DNS name that the certificate matches. The connector sends the instance's first DNS
name as SNI and requires TLS 1.3.

`CloudSqlBridge` listens on `127.0.0.1` without client authentication. Any local process can use the bridge and
its Google credentials, including automatic IAM database authentication when enabled. Run it only in a trusted
host or container namespace.

## Logging

Events are emitted through `tracing` under the target `cdcx.<engine>`. In Python they are forwarded to the
`logging` logger of the same name; the application adds the handlers. cdcx never logs row values, connection
strings or credentials.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test                                   # integration tests start their databases in Docker

uv venv .venv && uv pip install --python .venv maturin pyarrow pytest testcontainers "ruff>=0.17,<0.18" "ty>=1.4,<1.5"
cd crates/cdcx-python && VIRTUAL_ENV=../../.venv ../../.venv/bin/maturin develop && cd ../..
.venv/bin/python -m pytest crates/cdcx-python/tests
```

The design decisions and their reasons are in `docs/adr/`.

## License

MIT. See `LICENSE`.
