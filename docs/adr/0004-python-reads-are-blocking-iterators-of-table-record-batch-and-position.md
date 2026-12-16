# Python reads are blocking iterators of table, record batch and position

The first consumer of cdcx is a dlt source: a Python generator that yields `pyarrow.RecordBatch` values and
stores the position after each one. dlt calls generators synchronously, one item at a time, and may run other
sources in threads. The Rust readers are async, on tokio. A Postgres position is an LSN, which Postgres and its
users write as text (`16/B374D848`).

## Considered Options

- An async Python API (awaitables over the tokio reader), or a blocking iterator.
- One function per engine with keyword arguments, or an options object.
- Tables and positions as Python objects, or as plain values: tuples and strings.
- A runtime shared by the whole process, or one runtime per read.

## Decision

Each engine is a submodule. A function with two or more parameters takes them all as keyword-only arguments, so
call sites name every value; a function with one stays positional. `cdcx.postgres` offers:

- `prepare(*, connection, slot, publication, tables) -> str`, which checks the publication, creates the slot when
  missing and returns the position the first read starts from.
- `drop_slot(*, connection, slot)`.
- `current_position(connection: str) -> str`
- `read(*, connection, slot, publication, tables, start, stop, slot_wait, stored, batch_rows=10000,
  batch_bytes=1 << 30)`,
  which returns a `PostgresChanges` iterator. Each item is `((schema, table), pyarrow.RecordBatch, position)`.
  Once the read ends, the iterator's `position` attribute holds the position to start the next read from.
  `slot_wait` is in seconds and has no default: how long a read waits for a slot another session holds is the
  caller's decision. Nor has `stored`, the position the caller has stored, or `None`: what the slot may discard is
  the caller's decision too, and a read that forgot it would hold WAL on the source for good.
- `plan_snapshot(*, connection, table, chunk_rows=100000)`, which returns a list of chunks. A chunk is a dict of
  plain values (`table`, `key`, `key_types`, `start`, `end`), typed as `SnapshotChunk`, that the caller can store as
  JSON and pass back as JSON gives it.
- `snapshot(*, connection, chunk, batch_rows=10000, batch_bytes=1 << 30)`, which returns a `PostgresSnapshot`
  iterator of `pyarrow.RecordBatch` for one chunk.

Tables are `(schema, name)` tuples, because a name can contain a dot. Positions are the engine's text form
(`str` for Postgres), so the caller stores them as is. `connection` is a libpq connection string.

The iterator blocks. Each `__next__` releases the GIL and drives the read on a tokio runtime with one worker
thread, owned by the iterator. Work the reader does between two `__next__` calls, such as keeping its connection
alive, runs on that thread. The runtime ends with the iterator, so no thread outlives a read. Batches cross to
pyarrow through the Arrow C Data Interface (pyo3-arrow) without a copy. Errors raise `cdcx.CdcxError`, with the
Rust error's message. The package ships a type stub for its native module, so type checkers see every signature.

## Consequences

- A dlt resource yields straight from the iterator, with no per-row Python work.
- Other Python threads keep running while a read waits on the database.
- Every Python read has one worker thread for its lifetime.
- Async Python callers run the iterator in a worker thread.
