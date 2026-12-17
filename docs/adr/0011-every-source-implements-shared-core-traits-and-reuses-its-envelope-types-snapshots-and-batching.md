# Every source implements shared core traits and reuses its envelope, types, snapshots and batching

cdcx reads several database engines. Much of a reader is the same whatever the engine: the change envelope and its
metadata columns, the Arrow type of each kind of value, the batch size limits, a read that stays failed after an
error, and snapshots by primary key ranges. Written per engine, these drift apart: the same uuid typed two ways, a
failure handled differently, a snapshot planner fixed in one engine and not another.

RisingWave splits its CDC the same way: one backfill executor, and per engine an `ExternalTableReader` that
answers the queries the executor needs (the current offset, a snapshot read from a primary key bound with a
limit). Debezium shares its relational snapshotter and event model across connectors in `debezium-core`.

## Considered Options

- One crate, one module per engine, sharing helpers ad hoc.
- A shared crate with the engine-neutral parts and traits, and one crate per engine implementing them.
- Traits for everything, the change stream decoding included.

## Decision

The workspace has a shared crate, `cdcx-core`, and one crate per engine, `cdcx-<engine>`.

`cdcx-core` holds what does not depend on an engine:
- the change envelope: the table, the operation and the metadata columns every batch carries;
- the `Position` trait, of the plain value a caller stores, with a text form that parses back;
- `ColumnType`, the vocabulary every engine maps its types to, which alone decides the Arrow field and its
  canonical extension type, and decoders of the text forms engines share;
- batching: the batch size limits, the `BatchStream` trait every change read and snapshot chunk read implements,
  and the failure that keeps a read failed after its first error;
- snapshots: the chunk, whose bounds hold each key value as text or NULL, the planner over the `SnapshotSource`
  trait (read the primary key; read the table's partitions; read the key a chunk's worth of rows further on), the
  checks that a chunk's key and partition are still those it was planned on, the check that rejects a NULL bound
  for an engine whose key columns are never NULL, and the sizing of each page to the batch limits;
- the errors every engine raises, which an engine's error wraps.

An engine crate implements these for its engine and holds what differs in kind: decoding its change stream,
checking the source's setup, mapping its catalog types to `ColumnType`, and the queries that read a chunk. Its
dependencies (a driver, a protocol crate, a client) stay in it.

`cdcx` re-exports `cdcx-core` and each engine crate as a module. `cdcx-python` shares its glue across engines
(running a `BatchStream` with the GIL released, the plain values Python passes and receives) and keeps one thin
module per engine.

What the core holds is added when a second engine needs the same behaviour, not ahead of it; behaviour one engine
needs stays in its crate.

## Consequences

- The same kind of value has the same Arrow type from every source, and every source's batches have the same
  metadata columns.
- A new engine implements `SnapshotSource` and `BatchStream` and maps its types to `ColumnType`; planning,
  batching, failure handling and the envelope come with them, already tested. Adding one changes neither this
  decision nor its record.
- A change to the shared contract is a change to `cdcx-core`, visible to every engine and tested once there.
