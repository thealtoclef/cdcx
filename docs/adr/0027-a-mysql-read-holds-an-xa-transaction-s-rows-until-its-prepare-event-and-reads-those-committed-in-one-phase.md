# A MySQL read holds an XA transaction's rows until its prepare event and reads those committed in one phase

An XA transaction is written to the binlog as one group: `XA START`, its rows, `XA END`, then an XA prepare event.
`XA COMMIT ... ONE PHASE` writes that group when it commits, and the prepare event says so with a flag: the group
is committed, as one ending in an XID event is. A two-phase transaction writes the group at `XA PREPARE`, with the
flag clear, and its `XA COMMIT` or `XA ROLLBACK` is a later group of its own, maybe past the read's stop. Java
transaction managers use XA, and commit in one phase a transaction that enlisted a single resource, so many XA
transactions in a binlog are one-phase. Whether a group committed is known only at its end, after its rows.

## Considered Options

- Fail on any XA transaction of a requested table.
- Yield the rows at `XA END` as committed, as Debezium and Flink CDC do: right for one phase, and silently wrong for
  a two-phase transaction rolled back later.
- Skip XA transactions with a warning: committed rows would be lost.
- Hold the rows until the prepare event and decide on its flag.

## Decision

The read holds the rows an XA transaction changes in requested tables, decoded, until its prepare event. A prepare
flagged one-phase commits them there, as an XID event would: they are yielded in binlog order, and the read's
position moves past the group. A prepare without the flag fails the read when the transaction changed a requested
table, naming the table, the XID and the position; an XA transaction of other tables ends at its prepare as before,
its decision a statement of its own.

`mysql_common` hands the prepare event over as its raw body. Its layout is fixed: the one-phase flag byte, the
XID's format id, gtrid length and bqual length as 4-byte little-endian integers, then the gtrid and bqual bytes.
cdcx reads that one layout and fails on a body whose lengths do not add up. It names the XID as `XA COMMIT` takes
it, `X'<gtrid>',X'<bqual>',<format id>`.

The held rows are capped by the read's `batch_bytes`, as a batch is, counting the memory they take: their values
and the bookkeeping of each row. A transaction past it drops its rows and holds no more, and fails at its prepare
event, naming its XID and where it started: as too large when it committed in one phase, as two-phase otherwise,
since raising `batch_bytes` reads only the first. A prepare event without an open `XA START` fails the read as a
malformed stream; no position cdcx returns falls inside an XA transaction.

## Consequences

- One-phase XA transactions are read like any other; the common JTA case needs nothing from the caller.
- A batch's position never falls inside an XA transaction: a read resumed from it reads the transaction again
  whole.
- A two-phase XA transaction of a requested table still fails the read.
- A one-phase XA transaction larger than `batch_bytes` fails the read; raising `batch_bytes` reads it.
