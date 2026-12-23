from collections.abc import Iterator
from types import TracebackType
from typing import Literal, Self

import pyarrow as pa

from cdcx._types import BinlogHealth, SlotHealth, SnapshotChunk, SpannerConnection

__version__: str

class CdcxError(RuntimeError): ...

class CloudSqlBridge:
    """A native Cloud SQL connector and loopback bridge for one context."""

    def __init__(
        self,
        *,
        instance: str,
        ip_type: Literal["public", "private"],
        iam_database_authentication: bool = False,
    ) -> None: ...
    @property
    def port(self) -> int: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None: ...

class MysqlChanges(Iterator[tuple[tuple[str, str], pa.RecordBatch, str]]):
    @property
    def position(self) -> str | None: ...
    def __iter__(self) -> MysqlChanges: ...
    def __next__(self) -> tuple[tuple[str, str], pa.RecordBatch, str]: ...

class MysqlSnapshot(Iterator[pa.RecordBatch]):
    def __iter__(self) -> MysqlSnapshot: ...
    def __next__(self) -> pa.RecordBatch: ...

class PostgresChanges(Iterator[tuple[tuple[str, str], pa.RecordBatch, str]]):
    @property
    def position(self) -> str | None: ...
    def __iter__(self) -> PostgresChanges: ...
    def __next__(self) -> tuple[tuple[str, str], pa.RecordBatch, str]: ...

class PostgresSnapshot(Iterator[pa.RecordBatch]):
    def __iter__(self) -> PostgresSnapshot: ...
    def __next__(self) -> pa.RecordBatch: ...

class SpannerChanges(Iterator[tuple[tuple[str, str], pa.RecordBatch, str]]):
    @property
    def position(self) -> str | None: ...
    def __iter__(self) -> SpannerChanges: ...
    def __next__(self) -> tuple[tuple[str, str], pa.RecordBatch, str]: ...

class SpannerSnapshot(Iterator[pa.RecordBatch]):
    def __iter__(self) -> SpannerSnapshot: ...
    def __next__(self) -> pa.RecordBatch: ...

def postgres_discover_tables(*, connection: str, publication: str) -> list[tuple[tuple[str, str], str | None]]: ...
def postgres_prepare(*, connection: str, slot: str, publication: str, tables: list[tuple[str, str]]) -> str: ...
def postgres_drop_slot(*, connection: str, slot: str) -> None: ...
def postgres_slot_health(*, connection: str, slot: str) -> SlotHealth | None: ...
def postgres_current_position(connection: str) -> str: ...
def postgres_read(
    *,
    connection: str,
    slot: str,
    publication: str,
    tables: list[tuple[str, str]],
    start: str,
    stop: str,
    slot_wait: float,
    stored: str | None,
    batch_rows: int = 10_000,
    batch_bytes: int = 1 << 30,
) -> PostgresChanges: ...
def postgres_plan_snapshot(
    *,
    connection: str,
    table: tuple[str, str],
    position: str,
    position_wait: float,
    chunk_rows: int = 100_000,
    lock_timeout: float | None = None,
    statement_timeout: float | None = None,
) -> list[SnapshotChunk]: ...
def postgres_snapshot(
    *,
    connection: str,
    chunk: SnapshotChunk,
    position: str,
    position_wait: float,
    batch_rows: int = 10_000,
    batch_bytes: int = 1 << 30,
    lock_timeout: float | None = None,
    statement_timeout: float | None = None,
) -> PostgresSnapshot: ...
def mysql_discover_tables(*, connection: str, schema: str) -> list[tuple[tuple[str, str], str | None]]: ...
def mysql_current_position(*, connection: str, kind: Literal["file", "gtid"], replica: bool = False) -> str: ...
def mysql_binlog_health(*, connection: str, position: str, replica: bool = False) -> BinlogHealth: ...
def mysql_read(
    *,
    connection: str,
    tables: list[tuple[str, str]],
    start: str,
    stop: str,
    server_id: int,
    replica: bool = False,
    batch_rows: int = 10_000,
    batch_bytes: int = 1 << 30,
) -> MysqlChanges: ...
def mysql_plan_snapshot(
    *,
    connection: str,
    table: tuple[str, str],
    chunk_rows: int = 100_000,
    lock_timeout: float | None = None,
    statement_timeout: float | None = None,
) -> list[SnapshotChunk]: ...
def mysql_snapshot(
    *,
    connection: str,
    chunk: SnapshotChunk,
    batch_rows: int = 10_000,
    batch_bytes: int = 1 << 30,
    lock_timeout: float | None = None,
    statement_timeout: float | None = None,
) -> MysqlSnapshot: ...
def spanner_discover_tables(
    *, connection: SpannerConnection, change_stream: str
) -> list[tuple[tuple[str, str], str | None]]: ...
def spanner_current_position(connection: SpannerConnection) -> str: ...
def spanner_read(
    *,
    connection: SpannerConnection,
    change_stream: str,
    tables: list[tuple[str, str]],
    start: str,
    stop: str,
    batch_rows: int = 10_000,
    batch_bytes: int = 1 << 30,
) -> SpannerChanges: ...
def spanner_plan_snapshot(
    *, connection: SpannerConnection, table: tuple[str, str], chunk_rows: int = 100_000
) -> list[SnapshotChunk]: ...
def spanner_snapshot(
    *,
    connection: SpannerConnection,
    chunk: SnapshotChunk,
    batch_rows: int = 10_000,
    batch_bytes: int = 1 << 30,
    data_boost: bool = False,
) -> SpannerSnapshot: ...
