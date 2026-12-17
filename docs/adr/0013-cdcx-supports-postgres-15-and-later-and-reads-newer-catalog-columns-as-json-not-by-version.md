# cdcx supports Postgres 15 and later, and reads newer catalog columns as JSON, not by version

Postgres adds features in major versions that change what a read must check. Postgres 15 added publication column
lists and row filters, Postgres 17 records why a slot was invalidated, and Postgres 18 can publish stored generated
columns. Each check reads a catalog column older servers do not have. Branching on `server_version_num` at each
check spreads version knowledge through the code, and every new major adds branches.

## Considered Options

- For the 17 and 18 columns: branch on the version, or read the column as JSON from its row
  (`to_jsonb(row) ->> 'column'`), which is absent on a server without it.
- Detect published generated columns from the stream, by looking up the names in a Relation message in the catalog.

## Decision

cdcx supports Postgres 15 and later: when this was implemented, 15 was the oldest major not past its end of life.
The tests run on 18 by default, and on 15 to 17 through `CDCX_TEST_POSTGRES`. The column list and row filter check runs on every supported server.

A catalog column a newer major added is read as JSON from its row, so one query serves every supported major:
- A slot is invalidated when its `wal_status` is `lost`, which Postgres sets for every cause of invalidation. The
  error names the cause from `invalidation_reason` when the server records it (17 on), and names none before.
- A publication publishes generated columns when its `pubgencols` is present and not `n`; before 18 it is absent,
  and no publication can.

Detecting generated columns from the stream was rejected: a Relation message carries no generated flag, so the
names must be looked up in the current catalog, which misses a column renamed or dropped since, and the read fails
only at the first change instead of before it starts.

## Consequences

- No version branch in the code; a new major needs a change only if it changes behaviour.
- On Postgres 15 and 16 an invalidated slot's error does not name the cause. On 15 the only cause is removed WAL
  (`max_slot_wal_keep_size`); 16 adds causes that apply only to a slot on a standby.
