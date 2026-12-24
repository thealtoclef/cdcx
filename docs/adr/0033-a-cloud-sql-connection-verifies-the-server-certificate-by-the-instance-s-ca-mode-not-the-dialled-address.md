# A Cloud SQL connection verifies the server certificate by the instance's CA mode, not the dialled address

The native Cloud SQL connector first gave rustls the instance's `dnsName` as the server name, or the selected IP
address when `dnsName` was empty, and left hostname verification to rustls. Many managed instances have no
`dnsName`. Their server certificate carries the Subject CN `project:instance` and a SAN such as
`<id>.<region>.sql.goog` that neither the IP address nor the instance's `dnsNames` match, so every connection to
them failed. Cloud SQL server certificates do not follow standard hostname verification. Google's official
connectors (Go, Java, Python, Node.js) replace that verification with their own rules, chosen by the instance's
`serverCaMode` from `connectSettings`.

## Considered Options

- Keep standard rustls hostname verification, using a `dnsNames` entry as the server name when one is present.
  This still fails for instances whose certificate SAN is not listed in the metadata.
- Accept any certificate signed by the instance CA. A per-instance CA makes this safe, but a shared CAS CA signs
  certificates for many instances, so a certificate for another instance would pass.
- Port the official connectors' rules: verify the chain against the instance CA, then verify the identity
  according to the CA mode.

## Decision

The connector rejects `connectSettings` whose `region` is not the region in the connection name.
`CloudSqlServerVerifier` is a rustls `ServerCertVerifier` built from those settings. It verifies the certificate
chain against `serverCaCert` without a hostname. It then checks the identity by CA mode and never against the
address dialled:

- In every mode, a SAN that matches one of `dnsNames` or `dnsName` identifies the instance. Names are compared
  without a trailing dot and case-insensitively.
- `GOOGLE_MANAGED_INTERNAL_CA`, or no mode: the Subject CN `project:instance` also identifies the instance,
  because that CA signs certificates for this instance only.
- `GOOGLE_MANAGED_CAS_CA`, `CUSTOMER_MANAGED_CAS_CA`, or any mode added later: only a SAN match is accepted. If
  the metadata lists no DNS name, building the verifier fails, before a key is generated or a connection opened.

A DNS name in the metadata that is not a valid server name fails the build too, rather than being skipped. A
rejection is a typed `ServerVerificationError`. It tells an invalid chain apart from an identity mismatch, and
a mismatch names the instance, the identity expected and the CN and SANs found. The connector sends the first DNS
name as SNI, or no SNI when the instance has none, and requires TLS 1.3, as the official connectors do. The
loopback bridge logs a failed connection at ERROR under `cdcx.cloud_sql`, because the database driver behind it
sees only a closed socket.

## Consequences

- Instances without `dnsName` on the legacy internal CA connect through the native connector. Callers do not need
  the external Cloud SQL Auth Proxy for them.
- A shared-CA instance that lists no matching DNS name fails loudly. It never falls back to the CN.
- The official connectors' rules for a connector dialled by domain name, `customSubjectAlternativeNames`, and
  Private Service Connect address selection are not ported, because the connector dials only by connection name
  and by public or private IP address.
- Verification reads the certificate's CN and SANs with `x509-parser`, which the MySQL driver already brings in.
