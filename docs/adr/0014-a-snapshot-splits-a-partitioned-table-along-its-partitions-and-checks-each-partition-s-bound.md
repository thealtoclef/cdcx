# A snapshot splits a partitioned table along its partitions and checks each partition's bound

A partitioned table already splits its rows. Each partition holds its own index of the primary key, so a range of
the key within one partition is one index range scan of one partition, where the same range over the whole table
visits every partition's index. Postgres partitions are tables of their own (leaves, under nested partitioned
tables); MySQL partitions are named parts of one table, read with `FROM t PARTITION (p)`, each holding its
subpartitions. Supermetal plans a partitioned table's snapshot per partition; Debezium and supabase/etl read it as
one table.

A partition holds the rows its bound says. Postgres moves rows between partitions only by `UPDATE`, which the
change stream carries, or by detaching and attaching, which takes rows out of or into the table and needs a new
snapshot anyway. MySQL moves rows between partitions with statements that write no row events:
`REORGANIZE PARTITION`, a change in the number of `HASH` or `KEY` partitions (`ADD PARTITION PARTITIONS n`,
`COALESCE PARTITION`), and partitioning the table again (`PARTITION BY`). A chunk planned on a partition before such
a statement misses the rows it moved out, and no other chunk reads them: the snapshot loses rows silently.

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

- Postgres partitions are the leaves of `pg_partition_tree`, named as quoted qualified names
  (`"archive"."Tree Old"`), with `pg_get_expr(relpartbound)` as their bound. A leaf that is not a table, such as a
  foreign table, is an error. A chunk reads `FROM ONLY leaf`; its rows carry the root's name and are read by the
  root's column names, as change reads with `publish_via_partition_root` see them. A page takes no lock of its
  own, only the share lock its read of the leaf takes, never one on every partition of the table; the leaf is
  found by comparing the chunk's name to the catalog's names, never by parsing it as SQL, and checked again after
  the read, and its OID must stay the one it had when the read started, as the table's must.
- MySQL partitions are the top-level rows of `information_schema.PARTITIONS`, in their order. Their bound holds
  everything that decides their rows: the method and expression, and for `RANGE` the bound of the partition below
  as well as their own, for `LIST` their values, for `HASH` and `KEY` their place among the number of partitions.
  A chunk reads `FROM t PARTITION (p)`. The bound is checked before and after each page's statement: a statement
  that moved rows between the check and the read committed before the read, and shows after it.

`check_chunk_partition` in the core fails a chunk whose partition is gone (`SnapshotPartitionMissing`) or whose
bound changed (`SnapshotPartitionChanged`), naming both bounds, and telling the caller to take a new snapshot. Only
the chunk's own partition is checked: a partition added above a `RANGE` table's last one, or to a `LIST` table, or
created in Postgres, moves no rows out of any other, and its rows were all written after planning, which the
change read from before planning carries. A chunk planned before its table was partitioned still reads its key
range from the whole table.

## Consequences

- Each chunk query of a partitioned table reads one index of one partition, and an empty partition costs one
  planning query.
- Daily partition maintenance that only adds partitions leaves a snapshot in progress valid. A statement that
  moves rows between partitions during a snapshot fails the chunks of the partitions it changed, never one that
  would miss rows.
- A chunk is a larger value: it carries its partition's name and bound. The Python chunk gains a `partition` key.
- Postgres reads leaves through their own names, so the user that reads a snapshot needs `SELECT` on the leaves,
  not only on the root.
