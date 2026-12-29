# Snapshot timeouts apply only to the planning or page connection

A snapshot page limits the number of rows returned, not the time that a statement runs or waits for a lock.
A query that waits behind DDL can also hold up a caller's snapshot long after the caller would prefer to retry.
Stopping a client-side wait alone does not tell the source to stop the query. The caller knows the acceptable
wait and decides whether to retry a failed chunk.

## Considered Options

- Rely on the database or role's timeouts for every snapshot.
- Apply a single client-side deadline to the entire plan or chunk.
- Let the caller set lock and statement timeouts on the dedicated snapshot connection, using the source's limits.

## Decision

MySQL and PostgreSQL snapshot planning and chunk reads take optional positive lock and statement timeouts.
A missing value leaves the existing connection setting in effect. The timeouts apply to the connection for
that operation only; cdcx changes no server default and does not retry on timeout. PostgreSQL sets both limits
in milliseconds and keeps its standby replay wait separate. MySQL sets the lock limit in whole seconds for each
metadata lock attempt, and its execution limit in milliseconds for read-only `SELECT` statements. Values round
up to the source's unit, and values outside the supported range are rejected before use.

## Consequences

- A timed-out read fails without finishing the page; the caller decides when to read the chunk again.
- Neither limit is a wall-clock deadline for a plan or chunk made of several statements, or for opening a
  connection. In MySQL the statement limit does not apply to `SHOW` statements.
- A caller that does not supply timeouts retains the source's existing behavior.
- A MySQL statement that streams the rows of a table without a row identity, for a group of equal index values
  larger than a page, the index's NULLs, or a table with no index, lasts as long as the caller's pace sets, so it
  runs without the statement limit; the lock limit still applies.
