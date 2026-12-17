# A MySQL read yields an XA transaction's rows at its commit and returns a position before each undecided prepare

An XA transaction is written to the binlog as one group: `XA START`, its rows, `XA END`, then an XA prepare event.
`XA COMMIT ... ONE PHASE` writes the group when it commits, and the prepare event says so with a flag. A two-phase
transaction writes the group at `XA PREPARE`, with the flag clear, and its `XA COMMIT` or `XA ROLLBACK` is a later
transaction of its own, with its own GTID, maybe past the read's stop, maybe never if its coordinator is lost.
Java transaction managers use XA: they commit in one phase a transaction that enlisted a single resource, and in
two phases one that spans two. A read is bounded and keeps no state, so a transaction prepared before a read's stop
and decided after it must reach the next read through the position alone.

## Considered Options

- Fail on any XA transaction of a requested table.
- Yield the rows at `XA END` as committed, as Debezium and Flink CDC do: wrong, silently, for a transaction rolled
  back later.
- Skip XA transactions with a warning: committed rows would be lost.
- Hold the rows until the transaction is decided, and return a position that makes the next read receive each
  transaction still undecided at the stop.

## Decision

The read holds the rows an XA transaction changes in requested tables, decoded, until it commits. A prepare flagged
one-phase commits them there, as an XID event would. A two-phase prepare holds them until its `XA COMMIT`, which
yields them, with the commit's timestamp and the positions they were written at; an `XA ROLLBACK` drops them. The
prepared transaction keeps its rows' locks until it is decided, so no transaction yielded between its prepare and
its commit changed the same keys, and merging on the key ordered by `_cdc_position` gives the committed result.

The position a read returns, after each batch and at its end, covers every two-phase transaction prepared and not
yet decided, of any table, so the next read meets no commit without its prepare:

- By GTID set, it holds every transaction read, without each undecided prepare's GTID. The server's dump sends the
  transactions a set lacks, so the next read receives those prepares again, then continues after the stop.
- By file position, it is where the earliest undecided prepare's transaction begins. The next read reads again the
  transactions after it, whose rows the caller merges as it merges any repeated change.

A start the read did not return, such as one read from the server while a transaction was prepared, as before a
snapshot, may still have a commit after it whose prepare is before it. The read's pass over the binlog for DDL sees
such a commit without its prepare; the read then finds the prepare in the binlog before its start, nearest file
first, and moves its start before it, as a returned position would be, before it reads a row. The prepare is the
latest step of the commit's XID before the commit, since an XID can be used again once decided. A prepare the
binlog no longer holds, a decision of the XID with no prepare after it, or, by GTID set, a prepare without a GTID,
fails the read naming the XID.

`mysql_common` hands the prepare event over as its raw body. Its layout is fixed: the one-phase flag byte, the
XID's format id, gtrid length and bqual length as 4-byte little-endian integers, then the gtrid and bqual bytes.
cdcx reads that one layout and fails on a body whose lengths do not add up. It writes the XID as MySQL writes it in
the `XA START`, `XA COMMIT` and `XA ROLLBACK` statements of the binlog, `X'<gtrid>',X'<bqual>',<format id>`, and
matches them by it. A prepare event without an open `XA START`, or of another XID, fails the read as a malformed
stream.

The rows held for XA transactions, the one being read and those prepared and undecided, are capped by the read's
`batch_bytes`, as a batch is, counting the memory they take: their values and the bookkeeping of each row. Past it
the read fails naming the XID that crossed it. The rows of a transaction still undecided at the stop are dropped
when the read ends: the next read receives them again.

## Consequences

- One-phase and two-phase XA transactions are read, committed or rolled back, whichever read sees their decision.
- A position is no longer always the stop: it is the stop, or before it while an XA transaction is undecided. A
  caller stores it as before.
- A transaction left prepared, as by a lost coordinator, holds the position back until someone decides it. By file
  position each read reads again everything after it; by GTID set each read receives its prepare again, and reads
  again, for their DDL, the transactions after it. Such a transaction also holds its row locks and blocks the
  application, so it does not last; if the binlog is purged past it, the read fails as for any purged start.
- A start taken while a transaction was prepared costs a scan of the binlog files before it, nearest first, up to
  the prepare, then a second pass for DDL from the prepare. Each such pass moves the start strictly back, and the
  scans read only the files the server keeps, one bounded dump at a time.
- The rows of one undecided XA transaction never reach a batch, so `batch_bytes` bounds what one can hold.
