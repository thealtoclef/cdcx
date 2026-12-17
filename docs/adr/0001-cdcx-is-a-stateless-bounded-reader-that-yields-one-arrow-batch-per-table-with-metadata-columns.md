# cdcx is a stateless bounded reader that yields one Arrow batch per table with metadata columns

cdcx reads change data capture from databases for an external orchestrator. The orchestrator
already keeps state, because it stores what it loaded, and decides when a table needs a full load. A reader that
also kept state would duplicate it and could disagree with the orchestrator about where a load stopped. The
consumer loads Arrow natively, so any per-row work outside Rust is the cost cdcx exists to remove. Each source
engine expresses a position differently and the caller has to store all of them.

## Considered Options

- A long-running streaming engine with its own state store and checkpointing, as Debezium and supabase/etl do.
- A bounded reader: `read(start, stop)` streams the changes between two caller-held positions and ends.
- Rows as engine-neutral records that the caller converts to Arrow.
- Arrow record batches, one table per batch, with the change metadata as extra columns.
- Change metadata kept beside the batch (one operation per batch) instead of in columns.

## Decision

cdcx is a bounded, stateless reader. A read takes a start and a stop position and returns a lazy sequence of
`ChangeBatch` values, then ends. A snapshot read takes one chunk of a table and returns its current rows the same way. cdcx
never persists a position and never acknowledges a source beyond a position the caller says it has stored.

Each position type is a plain value that implements `serde` serialization, so the caller can store it as JSON.
Each engine defines its own position type when that engine is built.

A `ChangeBatch` holds one table (`TableRef`: schema and name), one Arrow `RecordBatch` and the position a read
resumes from after that batch. The record batch holds the table's data columns, followed by four metadata
columns:

- `_cdc_op` (`Utf8`, not null): `insert`, `update`, `delete`, `truncate` or `snapshot`.
- `_cdc_commit_ts` (`Timestamp(Nanosecond, "UTC")`, not null): the commit time of the row's transaction.
  Nanoseconds, because Spanner commit timestamps carry nanoseconds.
- `_cdc_position` (not null): the row's position in the stream. Each engine chooses its Arrow type.
- `_cdc_unavailable` (`List<Utf8>`, not null): the columns whose value the change does not carry: a value its
  source did not send, such as a Postgres TOAST value an update left alone or a column besides the row identity
  of a delete whose source sends only its key, and every column of a truncate. Their data column is NULL; a NULL
  in a column not listed is the row's own. A placeholder value in the column, as Debezium writes, has no room in a
  typed Arrow column. A row carries every value its source sends, under whatever setting the source has; none is
  dropped to match a default.

Each data column of the table's row identity, the columns a caller merges its rows on, carries the Arrow field
metadata `cdcx.identity` set to `true`, so a caller with many tables declares no key for any of them.

An engine may add metadata columns of its own after these. The prefix `_cdc_` is reserved. A source column using
it is an error naming the table and column, never a rename. Operations mix within a batch, so a batch keeps
stream order across inserts, updates and deletes.

The Rust crate `cdcx` re-exports the shared crate and one crate per engine. The `cdcx-python` crate builds the Python package `cdcx` with maturin
and pyo3, and hands batches to pyarrow through pyo3-arrow and the Arrow C Data Interface, without copying. The
package targets the stable ABI from Python 3.11, the first version whose stable ABI has the buffer protocol
pyo3-arrow needs.

## Consequences

- Delivery is at-least-once. The caller's merge on the row identity removes rows replayed from a stored position.
- The caller must store the position of the last batch it loaded, and pass it as the next start.
- Metadata columns travel with the data, so the caller loads a batch without per-row Python.
- Engine-specific position shapes and column types are decided per engine, without changing this contract.
- One wheel per platform serves every Python version from 3.11 on.
