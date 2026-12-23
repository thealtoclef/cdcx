# A native Cloud SQL connector uses Google's Admin crates and a direct TLS tunnel

Cloud SQL language connectors are supported for Java, Python, Go, and Node.js, but not Rust. The repository already
uses Google's official Rust authentication and Spanner clients, and cdcx needs MySQL and PostgreSQL connections
without requiring a separate Cloud SQL Auth Proxy process. Google's official Rust crates expose the Cloud SQL
Admin API and credentials, but no database data-plane connector.

## Considered Options

- Keep only an externally managed Cloud SQL Auth Proxy sidecar.
- Bundle Google's compiled Go proxy and launch it as a child process.
- Build a Rust connector that uses Google's Admin API and auth crates, then injects the resulting TLS stream into
  the database driver.
- Build the connector and add a loopback bridge for drivers that cannot accept a preconnected stream.

## Decision

Add `cdcx-cloud-sql` using `google-cloud-auth` for ADC credentials and `google-cloud-sql-v1` for
`getConnectSettings` and `generateEphemeralCert`. The connector selects the requested `PRIMARY` or `PRIVATE`
address, verifies the instance CA and server name with rustls, and returns a mutually authenticated TLS stream to
Cloud SQL's server-side proxy on port 3307. It reuses connection material until shortly before certificate expiry,
with a shorter cap when IAM database login tokens are enabled.

`CloudSqlConnector::connect` is the direct transport seam. For the pinned `mysql_async` driver, which has no public
constructor accepting an already-established stream, `CloudSqlBridge` supplies an in-process loopback TCP relay
for the same connector. Callers can use the bridge's loopback port in the existing MySQL and PostgreSQL connection
strings; no child process is required. The Python package exposes the same bridge as `cdcx.cloud_sql.CloudSqlBridge`,
owning the connector and Tokio runtime for the bridge's lifetime.

## Consequences

- The first implementation supports public and private IP selection. Private Service Connect DNS metadata, custom
  CA modes and legacy Common Name fallback need parity work before they can be treated as supported.
- The MySQL driver still owns its protocol TLS and reconnect logic behind the bridge. Direct stream injection
  requires a driver constructor that installs a connector-owned TLS stream and disables MySQL's own TLS upgrade;
  that remains a separate driver change.
- The connector does not create a network path to Cloud SQL, checkpoint state, retry policies, or background
  refresh workers. The caller owns connection lifetime and durable progress.
- The loopback bridge has no client authentication. Any process on the host can use its connector credentials,
  including automatic IAM database authentication, so callers must run it only in a trusted environment.
