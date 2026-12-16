"""Integration fixtures: one Postgres container per test session, started by testcontainers."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from testcontainers.community.postgres import PostgresContainer


class Postgres:
    def __init__(self, container: PostgresContainer) -> None:
        self.container = container
        host = container.get_container_host_ip()
        port = container.get_exposed_port(5432)
        self.connection = (
            f"host={host} port={port} user={container.username} password={container.password} dbname={container.dbname}"
        )

    def sql(self, statement: str) -> str:
        result = self.container.exec(
            [
                "psql",
                "-U",
                self.container.username,
                "-d",
                self.container.dbname,
                "-tA",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                statement,
            ]
        )
        output = result.output.decode().strip()
        if result.exit_code != 0:
            raise RuntimeError(f"{statement}: {output}")
        return output


@pytest.fixture(scope="session")
def pg() -> Iterator[Postgres]:
    container = PostgresContainer("postgres:18", driver=None).with_command(
        "-c fsync=off -c wal_level=logical -c max_replication_slots=32 -c max_wal_senders=32"
    )
    with container:
        yield Postgres(container)
