# Postgres replication uses Materialize's rust-postgres fork pinned to a commit

Reading Postgres changes takes two pieces: a client for the replication protocol (the copy-both mode that
`START_REPLICATION` opens, keepalives and standby status updates), and a decoder for the pgoutput messages that
travel inside it (Relation, Begin, Commit, Insert, Update, Delete, Truncate, and tuple data with its
unchanged-TOAST marker). Upstream `tokio-postgres` has neither. cdcx must not write a wire protocol or decoder
that a sound project already provides.

## Considered Options

- **`pgwire-replication` 0.5 from crates.io, plus a decoder.** A replication client written directly on the wire
  protocol, with a built-in stop position and acknowledgement held until the caller raises it. It is about a
  year old, mostly by one author, and its main user is DeltaForge, by the same author. It delivers pgoutput row
  messages as raw bytes, so cdcx would vendor or write a decoder of about 900 lines. Its stop position can end
  a read inside a transaction, so cdcx would still write its own stop at commit boundaries. It sends
  `messages 'true'`, which needs Postgres 14 or later.
- **The `pgoutput` crate from crates.io.** Released over one week, by one author, and it panics on malformed
  input.
- **Supabase's rust-postgres fork.** It carries Materialize's replication code plus COPY OUT buffering for
  snapshots, which cdcx does not take. It lags Materialize on security fixes, for example the bound on SCRAM work
  in `postgres-protocol` 0.6.12.
- **Materialize's rust-postgres fork.** Materialize wrote copy-both for `tokio-postgres` and the
  `postgres-replication` decoder. Materialize and supabase/etl both run them in production. The decoder returns
  errors rather than panicking, and decodes every message protocol version 1 sends, unchanged TOAST included.

## Decision

cdcx depends on `tokio-postgres` and `postgres-replication` from `github.com/MaterializeInc/rust-postgres`.
Both are pinned to the same exact commit, with default features off, as supabase/etl declares them. The
repository holds several crates, so each crate cdcx uses gets its own git line at that commit.

cdcx follows the same calls as supabase/etl. The connection uses `replication_mode(ReplicationMode::Logical)`.
The stream comes from `copy_both_simple::<Bytes>("START_REPLICATION SLOT … LOGICAL … (\"proto_version\" '1',
\"publication_names\" …)")`. Messages are decoded by `postgres_replication::protocol`. cdcx splits the copy-both stream
into its sending and receiving halves: a status task sends standby status on the sending half while the reader
decodes the receiving half, so the connection stays alive while the caller holds a batch. It leaves out
`messages 'true'`, because cdcx reads no logical decoding messages and the option needs Postgres 14.

The same `tokio-postgres` serves catalog queries, on a plain connection of their own, so cdcx has one Postgres
client.

## Consequences

- cdcx owns only the bounded-read logic on top of the fork: the stop at a commit boundary, and the standby status,
  sent every second from its own task, which keeps the connection alive and confirms the caller's stored position. Integration tests run it against Postgres
  in Docker.
- The `cdcx` crate cannot be published to crates.io while it has git dependencies. Python wheels are not
  affected.
- Upgrading means moving both pins to one new commit of the fork, then running the integration tests.
- The protocol itself does not set cdcx's oldest Postgres: version 1 without `messages` is read from Postgres 10 on.
