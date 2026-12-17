# MySQL connections use TLS on rustls, configured by the connection URL

A MySQL read opens a catalog connection and two binlog dump connections, one after the other; a snapshot opens one
connection per chunk. Managed
servers (Cloud SQL, RDS, Azure) serve TLS with a certificate their own CA signs, which no public root holds, and
can require TLS (`require_secure_transport`).

## Considered Options

- An options struct for TLS, or the connection URL mysql_async already reads.
- The CA file: a cdcx URL parameter, or only the built-in roots.

## Decision

TLS is configured by the connection URL, on mysql_async's rustls with aws-lc-rs, the provider the Postgres
connections use: `require_ssl=true` turns it on, `verify_ca=false` accepts any certificate, `verify_identity=false`
skips the host name check, `built_in_roots=false` drops the public roots. mysql_async takes a CA file only through
its builder, so cdcx reads one more parameter, `ssl_ca=<path to a PEM file>`, named as MySQL's client names it,
and passes the rest of the URL on; `ssl_ca` without `require_ssl=true` is an error. Every connection of a read
uses the same settings.

mysql_async builds its TLS configuration on rustls' process-wide default provider, which rustls cannot choose when
the process links both aws-lc-rs and ring. Before a TLS connection cdcx installs aws-lc-rs as that default, unless
the application installed one.

## Consequences

- A managed server's CA is passed as a file; the connection is checked against it and the host name.
- A server whose certificate does not name its host is checked against its CA with `verify_identity=false`.
  mysql_async's release 0.37.1 ignores that setting under current rustls (it matches a name mismatch by the
  error's text, which rustls changed), so cdcx depends on a commit of its main branch that fixes it until a
  release does. A git dependency keeps cdcx off crates.io, as the Postgres fork already does.
