from collections.abc import Iterator

import pyarrow as pa

from cdcx._types import SnapshotChunk

__version__: str

class CdcxError(RuntimeError): ...

class PostgresChanges(Iterator[tuple[tuple[str, str], pa.RecordBatch, str]]):
    @property
    def position(self) -> str | None: ...
    def __iter__(self) -> PostgresChanges: ...
    def __next__(self) -> tuple[tuple[str, str], pa.RecordBatch, str]: ...

class PostgresSnapshot(Iterator[pa.RecordBatch]):
    def __iter__(self) -> PostgresSnapshot: ...
    def __next__(self) -> pa.RecordBatch: ...

def postgres_prepare(*, connection: str, slot: str, publication: str, tables: list[tuple[str, str]]) -> str: ...
def postgres_drop_slot(*, connection: str, slot: str) -> None: ...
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
    *, connection: str, table: tuple[str, str], chunk_rows: int = 100_000
) -> list[SnapshotChunk]: ...
def postgres_snapshot(
    *, connection: str, chunk: SnapshotChunk, batch_rows: int = 10_000, batch_bytes: int = 1 << 30
) -> PostgresSnapshot: ...
