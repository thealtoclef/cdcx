"""Postgres change data capture through a pgoutput replication slot, and table snapshots with the same types."""

from __future__ import annotations

from cdcx._cdcx import PostgresChanges, PostgresSnapshot
from cdcx._cdcx import postgres_current_position as current_position
from cdcx._cdcx import postgres_discover_tables as discover_tables
from cdcx._cdcx import postgres_drop_slot as drop_slot
from cdcx._cdcx import postgres_plan_snapshot as plan_snapshot
from cdcx._cdcx import postgres_prepare as prepare
from cdcx._cdcx import postgres_read as read
from cdcx._cdcx import postgres_slot_health as slot_health
from cdcx._cdcx import postgres_snapshot as snapshot
from cdcx._types import SlotHealth, SnapshotChunk

__all__ = [
    "PostgresChanges",
    "PostgresSnapshot",
    "SlotHealth",
    "SnapshotChunk",
    "current_position",
    "discover_tables",
    "drop_slot",
    "plan_snapshot",
    "prepare",
    "read",
    "slot_health",
    "snapshot",
]
