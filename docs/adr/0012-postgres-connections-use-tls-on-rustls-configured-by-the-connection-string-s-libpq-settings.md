# Postgres connections use TLS on rustls, configured by the connection string's libpq settings

A source reached over a network needs TLS, and managed services require it. The caller already describes the
connection in a libpq connection string, and the replication fork's tokio-postgres parses libpq's TLS settings
(`sslmode`, `sslrootcert`, `sslcert`, `sslkey`) but leaves applying them to the TLS connector it is given.

supabase/etl uses rustls on aws-lc-rs, with the stream adapter of tokio-postgres-rustls adapted into its own code,
because that crate is built against crates.io tokio-postgres and its fork is not. Materialize uses OpenSSL.

## Considered Options

- OpenSSL (postgres-openssl): a system library to link, or to vendor into every Python wheel.
- native-tls: the platform's TLS, so a different library and certificate store on every platform.
- rustls: pure Rust TLS, on aws-lc-rs (its default, with post-quantum key exchange) or ring (deprecated by rustls
  for lacking it).
- tokio-postgres-rustls as a dependency, with crates.io tokio-postgres patched to the fork, or its stream adapter
  ported.
- Certificates from the system store, from webpki-roots, or only from `sslrootcert`.

## Decision

cdcx uses rustls on aws-lc-rs, passed explicitly to every connection, so no other crate's features choose the
provider. The stream adapter is ported from tokio-postgres-rustls with attribution: depending on the crate would
need a `[patch.crates-io]` that applies only inside this workspace, so a Rust project depending on cdcx would not
compile.

The connection string's settings mean what libpq makes them mean:
- `sslmode=disable` connects without TLS; `prefer`, the default, uses TLS when the server offers it.
- `prefer` and `require` encrypt without checking the certificate, as libpq does, but `require` with
  `sslrootcert` checks the chain as `verify-ca` does.
- `verify-ca` checks the chain to `sslrootcert`; `verify-full` checks the host name too.
- `verify-ca` and `verify-full` need `sslrootcert`: no system store is read, so what a connection trusts is in its
  connection string. `sslrootcert=system` is not supported.
- `sslcert` and `sslkey` together give a client certificate; one without the other is an error.

SCRAM channel binding is not offered, so a connection string that requires it fails to connect.

## Consequences

- One TLS implementation on every platform, built into the Python wheel with no system library.
- A server checked by `verify-full` needs a certificate naming the host the connection string gives; `hostaddr`
  connects to an address while the certificate is checked against `host`.
- A service whose certificate comes from a public CA needs that CA's root in `sslrootcert`.
- Integration tests run a server whose certificate its own CA signed, and check each mode against it.
