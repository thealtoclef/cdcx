# A Postgres schema change starts a new batch whose Arrow schema carries it

Logical decoding carries no DDL. pgoutput sends a Relation message, with the table's columns and their types,
before the first change of a table in a session and again after the table's definition changes. The definition is
the one in force at that point of the WAL, so an older row is decoded with its own columns.

Debezium emits no DDL events for Postgres. It refreshes its schema from Relation messages, and every event carries
its schema. RisingWave turns each Relation message into a schema change event, applies added columns, ignores
dropped ones and rejects type changes.

## Considered Options

- The schema of each batch is the notice: a consumer sees a change by comparing it with the previous batch.
- An explicit schema change item in the read stream, between batches.

## Decision

A table's schema change starts a new batch. When a Relation message for a requested table differs from the one
its buffered rows were decoded with, the buffer is yielded first, and later rows go to a new batch with the new
Arrow schema. A batch therefore never mixes definitions, and a batch's schema is the table's definition for its
rows. An added column appears, a dropped one disappears, and a changed type changes the column's Arrow type. A
consumer that keeps a schema evolves it from the batches, as dlt does from Arrow schemas.

A read matches the stream's tables to the requested ones by OID, which a rename does not change. It resolves each
requested name to its OID when it starts, and fails naming the table if none exists under that name. A requested
table renamed or moved to another schema during a read, or after the read's start position but before the read,
keeps its OID, so its changes are read in full under the requested name. The next read uses the new name. A
stream table with another OID but a requested name is a table dropped and created again under that name: its
changes cannot be told apart from the requested table's by name, so the read fails naming the table and the other relation's OID, and the caller
takes a new snapshot.

Types are resolved from a catalog read when the read starts. A column whose type is not in it, such as a new enum
or composite type committed a moment before the read started but not yet visible, makes the reader read the
catalog again, once per read: every change of a read was committed before it started, so that later catalog holds
every type the read meets. It fails if the type is still unknown, unless the type was dropped since (see the type mapping).

The replication connection runs only `START_REPLICATION`. The checks of the slot and the publication run on a
separate plain connection before the stream starts. The catalog reads during the stream, of a table's current key
at its Relation messages and of the types once, share one more plain connection, opened at the first and kept until
the read ends, rather than one per Relation message, which pgoutput resends after every change to a table's
definition or statistics. A query on the replication connection that opens a published
table, as `pg_publication_tables` does, leaves the table's current definition cached in that walsender process,
and decoding then applies it to older rows: their values are read with the wrong columns.

## Consequences

- The read stream stays a stream of batches; no item type exists for consumers to handle besides them.
- A consumer that wants a schema change event derives it by comparing a table's batch schemas.
- A change of a column's type yields batches of one table with different types for the column; the consumer
  decides how to merge them.
- A read opens a second, short connection to the source when it starts, and one more, kept until the read ends,
  only when a Relation message needs the catalog: a new type, or the key of a table that logs full old rows.
