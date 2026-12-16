"""Integration fixtures: one Postgres and one MySQL container per test session, started by testcontainers."""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
from testcontainers.community.mysql import MySqlContainer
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


class Mysql:
    def __init__(self, container: MySqlContainer) -> None:
        self.container = container
        host = container.get_container_host_ip()
        port = container.get_exposed_port(3306)
        self.connection = f"mysql://root:{container.root_password}@{host}:{port}/{container.dbname}"

    def sql(self, statement: str) -> str:
        result = self.container.exec(
            [
                "mysql",
                "-uroot",
                f"-p{self.container.root_password}",
                "-D",
                self.container.dbname,
                "-N",
                "-B",
                "-e",
                statement,
            ]
        )
        output = result.output.decode()
        if result.exit_code != 0:
            raise RuntimeError(f"{statement}: {output}")
        # the client warns that a password on the command line is insecure
        return "\n".join(line for line in output.splitlines() if not line.startswith("mysql: [Warning]")).strip()


@pytest.fixture(scope="session")
def my() -> Iterator[Mysql]:
    tag = os.environ.get("CDCX_TEST_MYSQL", "9.7")
    with MySqlContainer(f"mysql:{tag}", username="root", password="test") as container:
        yield Mysql(container)
