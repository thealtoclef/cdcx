"""Plain value types the Python API passes around."""

from __future__ import annotations

from typing import Literal, TypedDict


class SnapshotPartition(TypedDict):
    """A partition of a table, which a snapshot reads apart; `bound` says which rows it held when planned."""

    name: str
    bound: str


class ChunkSplit(TypedDict):
    """What a chunk's bounds range over: the row identity's columns, the leading column of the index `index` in a
    table without a row identity, the pages of a table without one while its storage is `storage`, or nothing, for
    a table read as a whole."""

    kind: Literal["identity", "index", "pages", "table"]
    index: str | None
    storage: str | None


class SnapshotChunk(TypedDict):
    """A range of a table's snapshot, within one partition of a partitioned table; the caller stores it as JSON and
    passes it back to read it.

    `table` may come back as a list, as JSON gives it.
    """

    table: tuple[str, str]
    partition: SnapshotPartition | None
    key: list[str]
    key_types: list[str]
    start: list[str | None] | None
    end: list[str | None] | None
    split: ChunkSplit


class BinlogHealth(TypedDict):
    """A usable MySQL binlog position; the backlog estimate is available only for file positions."""

    backlog_bytes: int | None


class SlotHealth(TypedDict):
    """A PostgreSQL replication slot's status and WAL retention, without acknowledging any WAL."""

    plugin: str | None
    active: bool
    restart_lsn: str | None
    confirmed_flush_lsn: str | None
    wal_status: str | None
    safe_wal_size: int | None
    retained_wal_bytes: int | None
    invalidation_reason: str | None


class SpannerApplicationDefault(TypedDict):
    """A Spanner database, reached with Google's Application Default Credentials."""

    database: str
    credentials: Literal["application_default"]


class SpannerServiceAccountKey(TypedDict):
    """A Spanner database, reached with a service account key, as the JSON Google issues it."""

    database: str
    credentials: Literal["service_account_key"]
    service_account_key: str


class SpannerEmulator(TypedDict):
    """A database of the Spanner emulator at `emulator_host` (`host:port`), reached over plain gRPC."""

    database: str
    credentials: Literal["emulator"]
    emulator_host: str


SpannerConnection = SpannerApplicationDefault | SpannerServiceAccountKey | SpannerEmulator
"""A Spanner database, as `projects/<project>/instances/<instance>/databases/<database>`, and how to reach it."""
