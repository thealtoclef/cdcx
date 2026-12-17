# cdcx creates a missing Postgres slot on an explicit prepare call and requires the publication

A Postgres read needs a publication naming its tables and a pgoutput replication slot. Debezium and RisingWave
create both when they are missing. Debezium names them `debezium` and `dbz_publication` unless told otherwise, and
by default publishes all tables. RisingWave names its slot `rw_cdc_<uuid>` and adds each table to the publication
with `ALTER PUBLICATION`. supabase/etl creates its slots and expects the publication.

The two differ in kind. A slot follows from doing change data capture at all, and needs the `REPLICATION`
attribute, which the reading role has anyway, because streaming from a slot needs it. A publication decides what
the source publishes and how: which tables, which operations, whether partitions publish through their root. It
needs ownership of every table it names, or superuser for all tables, which the reading role usually lacks.

The order matters. A slot keeps changes only from where it was created, so the position a read starts from, and
the snapshot taken after it, must come after the slot.

## Considered Options

- Leave both to the caller.
- Create whichever is missing, as Debezium and RisingWave do.
- Create a missing slot, and require the publication to exist.
- Create a missing slot inside `read`, or on an explicit call.
- Default names, or names the caller always gives.

## Decision

`prepare(connection, PrepareOptions { slot, publication, tables })` makes the source ready and returns the position
to start from. The caller names the slot and the publication; neither has a default.

- The publication must exist and publish every requested table, every operation and every column and row of each, as a
  snapshot reads them: no column list, no row filter, no skipped operation, no generated columns. Otherwise
  `prepare` fails, naming the publication and table, and creates nothing. A requested table without a row identity,
  or with a primary key and a replica identity index on other columns, fails too. The tables' owner creates it: what
  the source publishes is the source's configuration, not cdcx's.
- An existing slot must use pgoutput, or `prepare` fails naming its plugin; its position is the one it confirmed
  last. A missing slot is created with pgoutput, and its position is the point it starts keeping changes from.

`drop_slot(connection, DropSlotOptions { slot })` drops a slot, and fails if it does not exist. `read` creates
nothing: a slot created inside a read would start after the position the read was given, and the changes in
between would be lost without a trace.

## Consequences

- A caller gets a working source from a publication its owner made and a slot name, and the order of slot,
  snapshot and first read is fixed by the API.
- cdcx never changes a publication, so it cannot widen what the source publishes or drop tables another consumer
  relies on.
- A slot keeps WAL until a read confirms a stored position. A slot nobody reads fills the source's disk; the caller
  drops it with `drop_slot` when a pipeline ends.
