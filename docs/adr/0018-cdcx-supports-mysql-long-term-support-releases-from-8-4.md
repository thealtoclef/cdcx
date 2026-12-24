# cdcx supports MySQL long-term support releases from 8.4

> Superseded by `0034-cdcx-supports-mysql-8-0-from-8-0-26-and-the-long-term-support-releases.md`: cdcx
> supports MySQL 8.0 from 8.0.26 as well, because managed services still run it.

MySQL 8.0 reached its end of life on 2026-04-30. MySQL ships two kinds of release: long-term support (LTS) releases,
8.4 and 9.7, each supported for years with fixes only, and Innovation releases (26.7, 26.10, ...), each supported
only until the next one, a few months later, and carrying features not yet in an LTS release.

## Considered Options

- Support 8.0 for servers not yet upgraded, or start at 8.4.
- Support and test Innovation releases too, or only LTS releases.

## Decision

cdcx supports the MySQL LTS releases from 8.4: 8.4 and 9.7, the ones not past their end of life when this was
implemented. Innovation releases are neither supported nor tested: each is replaced within months, and the
managed services production databases run on offer LTS releases. A new LTS release is added to the tests when it
ships.

The integration tests run on 8.4 and 9.7; `CDCX_TEST_MYSQL` picks the image tag, 9.7 by default. A test that needs a
setting other than the image's default starts its server with it on the command line, so no test depends on a
version's defaults.

## Consequences

- cdcx uses `SHOW BINARY LOG STATUS`, which 8.4 introduced, with no version branch.
- A server on an Innovation release may work, but nothing shows it does.
- MariaDB is not supported: its GTIDs and binlog events differ.
