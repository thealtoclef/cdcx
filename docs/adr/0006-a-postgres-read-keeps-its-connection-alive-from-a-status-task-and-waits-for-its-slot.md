# A Postgres read keeps its connection alive from a status task and waits for its slot

Postgres ends a replication connection whose client has not replied within `wal_sender_timeout` (60 seconds by
default). A reader that sends its status only while the caller asks for the next batch loses the connection when
the caller spends longer than that on one batch, for example a dlt load. Separately, Postgres releases a slot
only once the previous session has exited, a moment after its connection closed. A read that starts in that
moment fails with `replication slot … is active` (SQLSTATE 55006).

supabase/etl splits the copy-both stream and sends status from a task of its own, on a timer, independent of the
apply loop. It retries a slot in use after a delay. Debezium retries it a bounded number of times
(`slot.max.retries`, `slot.retry.delay.ms`).

## Considered Options

- Status sent only from the read call (the caller must keep calling within the timeout).
- A status task that owns the sending half of the stream and sends on its own timer.
- A slot in use as an immediate error, a bounded wait for its release, or terminating the session that holds it.

## Decision

The reader splits the copy-both stream. A task owns the sending half and sends a standby status every second,
carrying the caller's stored position (or nothing), with a reply requested. The server's replies tell the reader
its WAL position, which ends an idle read. The task runs whether or not the caller is reading. A caller who
stops reading leaves the server waiting on a full socket, which Postgres does not time out on, because the
timeout counts only the client's silence. The task ends with the read. If it fails, the next read call reports
its error.

A live server replies within a second, so a stream silent for 60 seconds, the server's default
`wal_sender_timeout`, has a dead connection: a network that drops packets without closing the socket would
otherwise leave the read waiting forever. The read fails naming the position it reached.

A read that ends drops both halves of its stream, which ends the session, and waits up to five seconds for the
connection to close before it stops it; a read that fails stops its connections at once. Every plain connection
cdcx opens closes by dropping its client, which sends Terminate.

Before starting, the reader waits for the slot's `active_pid` to clear, checking every 100 milliseconds for up to
`slot_wait`. It then starts, or fails with an error naming the slot and the process holding it. It never
terminates another session, which could be another reader.

## Consequences

- The time a caller spends on a batch does not end the connection.
- Back-to-back reads on one slot succeed once the previous session has exited, within `slot_wait`.
- A slot held by a running reader fails after `slot_wait`, naming the process that holds it.
- A dead connection fails a read within a minute instead of hanging it; the caller retries from its stored
  position.
