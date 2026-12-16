# A snapshot splits a partitioned table along its partitions and checks each partition's bound

A partitioned table already splits its rows. Each partition holds its own index of the primary key, so a range of
the key within one partition is one index range scan of one partition, where the same range over the whole table
visits every partition's index. Postgres partitions are tables of their own (leaves, under nested partitioned
tables). Supermetal plans a partitioned table's snapshot per partition; Debezium and supabase/etl read it as one
table.

A partition holds the rows its bound says. Postgres moves rows between partitions only by `UPDATE`, which the
change stream carries, or by detaching and attaching, which takes rows out of or into the table and needs a new
snapshot anyway. A chunk planned on a partition that has since been detached, or attached again under another
bound, would read rows the plan did not cover, or miss rows no other chunk reads.

## Considered Options

- Split a partitioned table by key ranges over the whole table, as for any table.
- Split each partition by key ranges of its own, and name the partition in each chunk.
- With per-partition chunks, check that a chunk's partition still exists; or also that it still holds the rows it
  held when planned; or that the table's whole partition list is unchanged.

## Decision

`plan_snapshot` asks the source for the table's partitions (`SnapshotSource::read_partitions`) and splits each
apart by ranges of the primary key, the first chunk of each open at its start and the last open at its end. A table
that is not partitioned is one range, as before. A chunk carries its partition as a `SnapshotPartition`: its name
and its bound, the source's description of which rows it holds.

Postgres partitions are the leaves of `pg_partition_tree`, named as quoted qualified names (`"archive"."Tree
Old"`), with `pg_get_expr(relpartbound)` as their bound. A leaf that is not a table, such as a foreign table, is an
error. A chunk reads `FROM ONLY leaf`; its rows carry the root's name and are read by the root's column names, as
change reads with `publish_via_partition_root` see them. A page takes no lock of its own, only the share lock its
read of the leaf takes, never one on every partition of the table; the leaf is found by comparing the chunk's name
to the catalog's names, never by parsing it as SQL, and checked again after the read, and its OID must stay the
one it had when the read started, as the table's must.

`check_chunk_partition` in the core fails a chunk whose partition is gone (`SnapshotPartitionMissing`) or whose
bound changed (`SnapshotPartitionChanged`), naming both bounds, and telling the caller to take a new snapshot. Only
the chunk's own partition is checked: a partition created after planning moves no rows out of any other, and its
rows were all written after planning, which the change read from before planning carries. A chunk planned before
its table was partitioned still reads its key range from the whole table.

## Consequences

- Each chunk query of a partitioned table reads one index of one partition, and an empty partition costs one
  planning query.
- Daily partition maintenance that only adds partitions leaves a snapshot in progress valid. A detach, or an attach
  under another bound, during a snapshot fails the chunks of that partition, never one that would read the wrong
  rows.
- A chunk is a larger value: it carries its partition's name and bound. The Python chunk gains a `partition` key.
- Postgres reads leaves through their own names, so the user that reads a snapshot needs `SELECT` on the leaves,
  not only on the root.
