# Integration tests start their own databases with testcontainers

cdcx is tested against real databases: replication behaviour (slots, keepalives, TOAST, truncates) cannot be
mocked faithfully. Until now the tests needed Postgres started by hand with `docker compose up -d`, were marked
ignored so `cargo test` passed without it, and shared one server, so replication slot limits and leftover objects
coupled the tests to each other.

## Considered Options

- A compose file started by hand before the tests.
- testcontainers: each test run starts the containers it needs from code and removes them afterwards.

## Decision

The tests start their databases with testcontainers, as test-only dependencies, in Rust and in Python.

- Rust: every integration test starts its own container of its engine, which the test drops when it ends.
  testcontainers-rs has no reaper, so a container shared through a static would outlive the test process. Each
  engine's tests run against its newest supported version by default; an environment variable `CDCX_TEST_<ENGINE>`
  names another image tag, so the suite runs against every supported version, and a test of a feature newer than
  the server returns early.
- Python: one container per engine for the test session, through session-scoped pytest fixtures. The tests use
  distinct table, slot and publication names. Python's testcontainers removes the containers when the session ends.

The integration tests run with plain `cargo test` and `pytest`. They need a Docker daemon. When it is not at
`/var/run/docker.sock` (OrbStack, colima), `DOCKER_HOST` points to it.

## Consequences

- No compose file to start or stop, and no state shared between test runs.
- `cargo test` fails without Docker, with a message saying so.
- Each Rust integration test pays a container start (about a second); they run in parallel.
