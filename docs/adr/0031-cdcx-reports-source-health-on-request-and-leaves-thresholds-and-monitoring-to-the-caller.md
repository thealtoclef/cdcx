# cdcx reports source health on request and leaves thresholds and monitoring to the caller

A reader that keeps state can also watch the source for trouble: a replication slot that pins more WAL than the
disk can hold, a binlog whose retention has already passed the caller's checkpoint. The callers of cdcx are
pipelines that already keep state, already schedule their work, and already decide what to alert on. A reader that
also watched the source would answer questions its caller did not ask and hold state the caller owns.

## Considered Options

- Report the source's health as facts the caller reads on demand.
- Report facts and judge them: a threshold per source, a warning, a refusal to read.
- Watch the source in the background and report changes over time.

## Decision

The readers expose what the source says about itself, and nothing more. MySQL `binlog_health` checks a saved
position against the server: that it belongs to this server, that the binlog still holds it, and, for a file
position, how many bytes remain between it and the end of the binlog. PostgreSQL `slot_health` reads a slot's
plugin, activity, positions, WAL status, retained WAL and invalidation reason. Neither creates, drops or advances
anything, neither reads a row of a table, and neither keeps state between calls.

cdcx sets no threshold, raises no alert of its own, and does not watch the source between calls. The caller decides
what retained WAL is worth an alert, when a backlog is too large, and whether a read is refused because of it. A
caller that wants a background check runs its own.

The values are the source's own, without a verdict attached. A PostgreSQL slot's remaining WAL budget is reported
as the server computes it, negative when the slot is already past it, and absent when the server does not know it.

## Consequences

- A caller can build its own pre-flight check from facts, and can change what it considers a problem without
  changing the reader.
- cdcx stays stateless: every probe is a call that answers and ends.
- A caller that wants an alert must schedule the probe itself. Nothing stops a caller from asking for a warning
  on a value it does not like.
- The probes cost one connection and a few catalog reads each.
