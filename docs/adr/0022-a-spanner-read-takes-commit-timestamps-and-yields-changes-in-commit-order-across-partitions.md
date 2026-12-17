# A Spanner read takes commit timestamps and yields changes in commit order across partitions

A change stream is split into partitions that split and merge as the database's key ranges do. Each partition is a
query from a start timestamp to an end timestamp, which returns data change records, heartbeats and the child
partitions that continue it. A child may be read only once every parent ended, or the changes of a key arrive out of
order. RisingWave's Spanner source reads partitions as they come and checkpoints each partition's timestamp and
token in its own state store; cdcx holds no state, and a position must be one value the caller can store.

## Considered Options

- Position: one commit timestamp; or the set of partition tokens and their watermarks, as RisingWave stores.
- Order: yield records as partitions send them; or hold each until every partition passed its commit timestamp.

## Decision

A position is a commit timestamp, written in RFC 3339 with nanoseconds. A read from `start` to `stop` queries the
stream's root partition from `start` with `stop` as its end timestamp, and each child once all its parents ended
(a child of the root names no parent, and follows the root; a merged child announced by each parent is read once).
Every ready partition is queried at once, as the change stream expects, and polled only while the caller waits for
a batch: no task runs between batches. A record committed at `start` is skipped, so the start is exclusive and the
stop inclusive.

Records are held until every unended partition has sent everything up to their commit timestamp: up to a heartbeat
or a child partitions record, or up to just before a data record's timestamp, as more of that timestamp may follow.
They are then yielded in order of commit timestamp, server transaction id, table and record sequence, so the
changes of a key arrive in commit order and the same read yields the same batches. A batch's position is the last
commit timestamp whose changes were all buffered, or the earliest a still buffered table resumes from, as for MySQL;
at the end the position is `stop`. Batches are cut only between commit timestamps, so a commit's changes are never
split across flushes. A flush yields one batch per table: the last resumes after every row yielded, and an earlier one
may resume before its own rows. A read from any batch's position loses nothing, and repeats only rows of batches
yielded with it, which a merge on the primary key absorbs. `_cdc_position` is the commit timestamp in nanoseconds.

A partition that sends nothing, not even a heartbeat (asked for every 5 seconds), for 60 seconds of the caller
waiting fails the read naming it; a child whose parents never all end fails the read once no partition runs. A stop
after the database's current time fails before the read starts, as a read would wait for it.

## Consequences

- A position is a timestamp, the same value whatever the partitions: a stored position survives a split or merge.
- Changes of one commit timestamp are yielded together; a read holds them in memory until every partition passed
  it, which an idle partition does by its heartbeat.
- A read queries as many partitions at once as the stream has: on a large database, several concurrent queries.
- A read whose `start` precedes the stream's retention period fails with Spanner's error.
