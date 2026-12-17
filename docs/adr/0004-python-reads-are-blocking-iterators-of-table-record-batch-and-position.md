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

Each engine is a submodule of `cdcx`, with the same shape:

- `current_position` returns the source's current position.
- `read` returns an iterator of `((schema, table), pyarrow.RecordBatch, position)`; once the read ends, the
  iterator's `position` attribute holds the position to start the next read from.
- `plan_snapshot` returns a list of chunks, each a dict of plain values typed as `SnapshotChunk`, which the caller
  stores as JSON and passes back as JSON gives it.
- `snapshot` returns an iterator of `pyarrow.RecordBatch` for one chunk.

An engine adds what its source needs beyond these; Postgres, for example, has `prepare` and `drop_slot` for its
replication slot. A value whose default would decide something on the source's behalf has no default: a Postgres
read's `slot_wait` and `stored`, since how long to wait for a slot and what the slot may discard are the caller's
decisions, and a read that forgot `stored` would hold WAL on the source for good.

A function with two or more parameters takes them all as keyword-only arguments, so call sites name every value;
a function with one stays positional. Tables are `(schema, name)` tuples, because a name can contain a dot.
Positions are the engine's text form, so the caller stores them as is. The type stub of the native module is the
reference for every signature and default.

The iterator blocks. Each `__next__` releases the GIL and drives the read on a tokio runtime with one worker
thread, owned by the iterator. Work the reader does between two `__next__` calls, such as keeping its connection
alive, runs on that thread. The runtime ends with the iterator, so no thread outlives a read. Batches cross to
pyarrow through the Arrow C Data Interface (pyo3-arrow) without a copy. Errors raise `cdcx.CdcxError`, with the
Rust error's message.

## Consequences

- A dlt resource yields straight from the iterator, with no per-row Python work.
- Other Python threads keep running while a read waits on the database.
- Every Python read has one worker thread for its lifetime.
- Async Python callers run the iterator in a worker thread.
