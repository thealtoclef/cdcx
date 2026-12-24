# cdcx supports MySQL 8.0 from 8.0.26 and the long-term support releases

cdcx first supported only the MySQL long-term support (LTS) releases from 8.4, because 8.0 reached its end of life
on 2026-04-30. Managed services still run 8.0, though: Cloud SQL keeps it in extended support until 2029 and
creates 8.0 instances on 8.0.46 by default. Production databases stay on 8.0 for years after its community end of
life, and every read from them failed. The statement that reports the end of the binlog was the first to fail:
`SHOW BINARY LOG STATUS` arrived in 8.2, and 8.0 knows only `SHOW MASTER STATUS`, which 8.4 removed.

Before 8.0.34, MySQL added and renamed features in 8.0 patch releases. `log_replica_updates`, the setting cdcx
checks on a replica, exists only from 8.0.26; older servers name it `log_slave_updates`. Cloud SQL offers 8.0.18
and 8.0.26 to 8.0.46.

## Considered Options

- Keep 8.4 as the minimum and wait for servers to upgrade.
- Support every 8.0 release, checking `log_slave_updates` on servers before 8.0.26.
- Support 8.0 from 8.0.26, the first release with every statement and setting name cdcx uses.
- Support 8.0 only from its newest patch release.
- Pick the status statement from the server's version, or run one and fall back to the other on a syntax error.

## Decision

cdcx supports MySQL 8.0 from 8.0.26, and the LTS releases 8.4 and 9.7. A server older than 8.0.26 is an error naming
its version and the minimum. Releases before 8.0.26 would need a second name for one setting, kept for servers no
one creates any more. A minimum set at the newest patch release would reject servers that work and move with every
release.

cdcx picks the status statement from the version the server gives in its connection handshake, with no extra query:
`SHOW MASTER STATUS` before 8.2, `SHOW BINARY LOG STATUS` from 8.2. Both return the same columns in the same order. A
fallback on a syntax error would hide which statement a server ran. Innovation releases (26.7, 26.10, ...) are
neither supported nor tested: each is replaced within months, and managed services offer LTS releases.

The integration tests run on 8.0, 8.4 and 9.7, each the image tag's newest patch release; `CDCX_TEST_MYSQL` picks
the tag, 9.7 by default. 8.0.26 itself is not tested. A test that needs a setting other than the image's default
starts its server with it on the command line, so no test depends on a version's defaults. A test of a feature an
older release lacks, such as GTID tags before 8.3, ends without asserting on that release.

## Consequences

- A server on 8.0.18 cannot be read until it is upgraded within 8.0.
- When 8.0 support ends at the managed services, the version branch and the 8.0 tests go.
- A server on an Innovation release may work, but nothing shows it does.
- MariaDB is not supported: its GTIDs and binlog events differ.
