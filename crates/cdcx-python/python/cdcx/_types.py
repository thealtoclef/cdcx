"""Plain value types the Python API passes around."""

from __future__ import annotations

from typing import TypedDict


class SnapshotPartition(TypedDict):
    """A partition of a table, which a snapshot reads apart; `bound` says which rows it held when planned."""

    name: str
    bound: str


class SnapshotChunk(TypedDict):
    """A primary key range of a table's snapshot, within one partition of a partitioned table; the caller stores it
    as JSON and passes it back to read it.

    `table` may come back as a list, as JSON gives it.
    """

    table: tuple[str, str]
    partition: SnapshotPartition | None
    key: list[str]
    key_types: list[str]
    start: list[str | None] | None
    end: list[str | None] | None
