# Spanner reads change streams and tables through the official google-cloud-spanner crate

A Spanner read queries a change stream's read function (`READ_<stream>`) once per partition, and a snapshot runs
range queries; both are SQL queries over gRPC, authenticated with Google credentials. The client must stream
partial result sets, resume them after a transient error, and decode Spanner's values and types.

## Considered Options

- `google-cloud-spanner`, Google's own client in the `google-cloud-rust` project, on crates.io.
- `gcloud-spanner`, the community client RisingWave's Spanner source is built on.
- Generated gRPC stubs over `tonic`, with cdcx streaming, resuming and decoding results itself.

## Decision

cdcx depends on `google-cloud-spanner` (with `google-cloud-auth` for credentials and `google-cloud-wkt` for
timestamps), built on rustls with its default crypto provider and without its built-in metrics. It is maintained by
Google next to every other Google Cloud client for Rust, resumes a broken result stream from its last resume token,
and gives each query's column types in its metadata, which cdcx maps from. The community client works, but is
maintained by one person and is the one Google's own client replaces; generated stubs would make cdcx write the
streaming and resuming the client already does.

A connection names the database's resource name and one explicit kind of credentials: Application Default
Credentials, a service account key in Google's JSON form, or the emulator's host. The client itself sends every
connection to the emulator that `SPANNER_EMULATOR_HOST` names, so a connection fails while the variable is set,
unless its credentials name that same emulator. Each change stream, catalog and planning query is a single-use
read-only transaction; a snapshot chunk's partitions share one batch read-only transaction that lives only while the
chunk is read.

## Consequences

- The workspace's minimum Rust version is the client's, 1.93.
- No gRPC protocol or value decoder is written in cdcx; a new Spanner type is a client upgrade and a mapping.
- A process that has `SPANNER_EMULATOR_HOST` set, as one left from tests may, cannot reach Spanner until it unsets
  it.
- Integration tests run against Google's emulator image, which is built for amd64 only.
