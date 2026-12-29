# A MySQL read takes and returns a binlog file position or a GTID set, chosen by the caller

A MySQL position is either a binlog file and offset, which names a point on one server, or a GTID set, which names
the transactions read and holds across a failover. GTIDs are not on everywhere: MySQL 8.4 ships with
`gtid_mode=OFF`, 9.5 and later with `ON`; Cloud SQL turns them on, RDS leaves 8.4 at `OFF_PERMISSIVE`, and Azure
turns them on only with high availability. cdcx assumes default source configuration, so it cannot require them.

## Considered Options

- File positions only; GTID sets only; or both, the kind chosen by the caller.

## Decision

`MysqlPosition` is `File(FilePosition)` or `Gtid(GtidSet)`. A file position holds MySQL's file and offset
together with the server UUID, as `file:<server-uuid>:binlog.000003:1234`. A GTID position is
`gtid:3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5` (with tags, and every server's set). A read's start and stop
are of the same kind, and it returns the same kind. `current_position` reads the native positions from
`SHOW BINARY LOG STATUS`, and, for a file position, associates the result with the UUID of the same connection.
The caller chooses the kind for a new read and keeps the whole position when resuming.

A file checkpoint on a different server may name an existing file and offset with unrelated events. cdcx checks
the saved UUID before reading and rejects a position that has no UUID, rather than attributing it to the server
currently at the endpoint. A UUID identifies the server, not a generation of its binlog: it cannot detect a
reset of that server's binlog. A saved file position fails if its file is gone; if the server recreates the file
and offset, cdcx can read unrelated events. GTID sets remain portable across servers with the required history,
but a reset clears both the history and its sequence allocator; the server can assign the same GTIDs to new
transactions. Neither checkpoint kind identifies a binlog generation, so recovery from a known reset remains
an operator action.

Positions order only partly: file positions from the same UUID by the file's sequence number then the offset,
GTID sets by inclusion.
The core `Position` trait asks for `PartialOrd`: a start after its stop, or not comparable to it (two GTID sets
neither of which holds the other), is an invalid range, and equal positions read nothing.

Before streaming, a read checks the server and fails naming the setting: `log_bin` on, `binlog_format=ROW`,
`binlog_row_image=FULL` (each MySQL's default), and `gtid_mode=ON` for a GTID read. A partial JSON update,
which `binlog_row_value_options=PARTIAL_JSON` writes, is no setting to refuse: the full before image holds the
document its edits apply to. It fails when a start GTID set holds a transaction the server never executed (one `gtid_executed` lacks),
naming them: the position comes from another history, such as a primary before a failover to a replica that lagged
behind it, and MySQL's dump checks only the server's own transactions, so it would stream past the others. A GTID
range's order is checked after that, so such a start fails naming what it holds, not as out of order with a stop
read from the server; a file range's order is checked before connecting. It fails when the start was purged (its
file is no longer listed, or `gtid_purged` holds a transaction it does not), and when the stop is past the server's
end of the binlog. A start set with gaps is valid: the read streams the transactions it lacks, and names their
columns by the DDL it holds after them too.

The dump is non-blocking: the server ends it at the end of the binlog, so a read never waits for new events. Each
transaction starts with a GTID event (an anonymous one without GTIDs); the read ends at the first transaction
that begins at or past a stop file position, or whose GTID a stop set does not hold. Each row's `_cdc_position` is its event's place as one number, the file's sequence
number above the 32-bit offset (a binlog file is at most 1 GiB), so rows order within the server.

## Consequences

- A caller on a server with GTIDs can resume after a failover to a replica that holds every transaction it read;
  one without reads by file position.
- A file position is only valid on the server that wrote it; the caller chooses the kind once per source.
  A legacy file position without a UUID requires a new snapshot. After a known binlog reset, discard saved file
  and GTID positions and take a new snapshot; a successful read does not prove that no reset happened.
- When the caller declares that a binlog source is a replica, cdcx also requires `log_replica_updates=ON`.
  It does not detect replicas automatically or change the server's settings.
- A `server_id` is required on every read: it must be unique among the server's replicas and concurrent reads.
