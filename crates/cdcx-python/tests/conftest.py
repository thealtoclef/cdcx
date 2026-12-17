"""Integration fixtures: one Postgres, one MySQL and one Spanner emulator container per test session, started by
testcontainers, and the checks every source's tests share."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pyarrow as pa
import pytest
from cdcx.postgres import SnapshotChunk
from cdcx.spanner import SpannerEmulator
from testcontainers.community.mysql import MySqlContainer
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy


def assert_parallel_chunks_equal_one_serial_read(
    *, chunks: list[SnapshotChunk], read_chunk: Callable[[SnapshotChunk], Iterable[pa.RecordBatch]], ids: range
) -> None:
    """Reads the chunks one after another, then from 4 threads at once: the rows are the same, and are `ids`."""

    def rows(chunk: SnapshotChunk) -> list[dict[str, Any]]:
        return pa.Table.from_batches(list(read_chunk(chunk))).select(["id", "body"]).to_pylist()

    serial = [row for chunk in chunks for row in rows(chunk)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        parallel = [row for chunk_rows in pool.map(rows, chunks) for row in chunk_rows]

    assert sorted(parallel, key=lambda row: row["id"]) == sorted(serial, key=lambda row: row["id"])
    assert sorted(row["id"] for row in parallel) == list(ids)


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


SPANNER_INSTANCE = "projects/test/instances/cdcx"
SPANNER_DATABASE = f"{SPANNER_INSTANCE}/databases/db"
SPANNER_STREAM = "changes"


class Spanner:
    """One database of the emulator, with a change stream of every table that records whole rows."""

    def __init__(self, container: DockerContainer) -> None:
        host = container.get_container_host_ip()
        self.rest = f"http://{host}:{container.get_exposed_port(9020)}/v1"
        self.connection: SpannerEmulator = {
            "database": SPANNER_DATABASE,
            "credentials": "emulator",
            "emulator_host": f"{host}:{container.get_exposed_port(9010)}",
        }
        # the emulator logs that it listens a moment before its forwarded REST port accepts requests
        deadline = time.monotonic() + 30
        while True:
            try:
                self._call("GET", "/projects/test/instances")
                break
            except (urllib.error.URLError, ConnectionError):
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.1)
        self._wait(
            self._call(
                "POST",
                "/projects/test/instances",
                {
                    "instanceId": "cdcx",
                    "instance": {
                        "config": "projects/test/instanceConfigs/emulator-config",
                        "displayName": "cdcx",
                        "nodeCount": 1,
                    },
                },
            )
        )
        self._wait(
            self._call(
                "POST",
                f"/{SPANNER_INSTANCE}/databases",
                {
                    "createStatement": "CREATE DATABASE `db`",
                    "extraStatements": [
                        f"CREATE CHANGE STREAM {SPANNER_STREAM} FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')"
                    ],
                },
            )
        )

    def ddl(self, *statements: str) -> None:
        self._wait(self._call("PATCH", f"/{SPANNER_DATABASE}/ddl", {"statements": list(statements)}))

    def dml(self, *statements: str) -> None:
        """Runs the statements in one read-write transaction."""
        session = self._call("POST", f"/{SPANNER_DATABASE}/sessions", {})["name"]
        transaction: dict[str, Any] = {"begin": {"readWrite": {}}}
        for seqno, sql in enumerate(statements, start=1):
            result = self._call(
                "POST", f"/{session}:executeSql", {"sql": sql, "transaction": transaction, "seqno": str(seqno)}
            )
            if "begin" in transaction:
                transaction = {"id": result["metadata"]["transaction"]["id"]}
        self._call("POST", f"/{session}:commit", {"transactionId": transaction["id"]})
        self._call("DELETE", f"/{session}")

    def _wait(self, operation: dict[str, Any]) -> None:
        while not operation.get("done"):
            time.sleep(0.05)
            operation = self._call("GET", f"/{operation['name']}")
        if "error" in operation:
            raise RuntimeError(operation["error"])

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(
            self.rest + path, data=data, method=method, headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(request) as response:
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as err:
            raise RuntimeError(f"{method} {path}: {err.read().decode()}") from err


@pytest.fixture(scope="session")
def sp() -> Iterator[Spanner]:
    tag = os.environ.get("CDCX_TEST_SPANNER", "1.5.61")
    container = (
        DockerContainer(f"gcr.io/cloud-spanner-emulator/emulator:{tag}")
        .with_exposed_ports(9010, 9020)
        .waiting_for(LogMessageWaitStrategy("gRPC server listening"))
    )
    with container:
        yield Spanner(container)
