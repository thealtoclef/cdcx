# cdcx supports Postgres 15 and later, and reads newer catalog columns as JSON, not by version

Postgres adds features in major versions that change what a read must check. Postgres 15 added publication column
lists and row filters, Postgres 17 records why a slot was invalidated, and Postgres 18 can publish stored generated
columns. Each check reads a catalog column older servers do not have. Branching on `server_version_num` at each
check spreads version knowledge through the code, and every new major adds branches.

## Considered Options

- For the 17 and 18 columns: branch on the version, or read the column as JSON from its row
  (`to_jsonb(row) ->> 'column'`), which is absent on a server without it.
- For a publication that publishes generated columns: reject it, or leave the generated columns out of the changes.

## Decision

cdcx supports Postgres 15 and later: when this was implemented, 15 was the oldest major not past its end of life.
The tests run on 18 by default, and on 15 to 17 through `CDCX_TEST_POSTGRES`. The column list and row filter check runs on every supported server.

A catalog column a newer major added is read as JSON from its row, so one query serves every supported major:
- A slot is invalidated when its `wal_status` is `lost`, which Postgres sets for every cause of invalidation. The
  error names the cause from `invalidation_reason` when the server records it (17 on), and names none before.
- A publication publishes generated columns when its `pubgencols` is present and not `n`; before 18 it is absent,
  and no publication can.

Such a publication is read, not rejected: what it publishes is the source's configuration, and it publishes more
than a snapshot reads, never less. A Relation message carries no generated flag, so a read looks up each requested
table's generated columns in the catalog when it starts, in one query per table, and leaves the values of those
names out of the changes. Every change a read returns was written before it started, so the catalog then holds
every generated column a change can carry, but one dropped or renamed since.

## Consequences

- No version branch in the code; a new major needs a change only if it changes behaviour.
- On Postgres 15 and 16 an invalidated slot's error does not name the cause. On 15 the only cause is removed WAL
  (`max_slot_wal_keep_size`); 16 adds causes that apply only to a slot on a standby.
- A generated column dropped or renamed after a change was written is not found in the catalog under the name the
  Relation message gives, so it stays in the batches of the changes written before it, a column the snapshot
  lacks.
