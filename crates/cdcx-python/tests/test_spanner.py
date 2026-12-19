"""Spanner reads and snapshots through the Python API, against the Spanner emulator."""

from __future__ import annotations

import json

import cdcx
import pyarrow as pa
import pytest
from cdcx import spanner
from conftest import SPANNER_STREAM, Spanner, assert_parallel_chunks_equal_one_serial_read


def test_discovers_only_watched_tables_and_reports_table_blockers(sp: Spanner) -> None:
    sp.ddl(
        "CREATE SCHEMA discovery",
        "CREATE TABLE discovery.items (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE TABLE discovery.partial (id INT64 NOT NULL, sent STRING(20), omitted STRING(20)) PRIMARY KEY (id)",
        "CREATE TABLE discovery.single (payload STRING(20)) PRIMARY KEY ()",
        "CREATE TABLE discovery.sharded (id INT64 NOT NULL, shard INT64 AS (MOD(id, 4)) STORED)"
        " PRIMARY KEY (id, shard)",
        "CREATE TABLE py_discovery_default (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE TABLE py_discovery_unwatched (id INT64 NOT NULL) PRIMARY KEY (id)",
        "CREATE VIEW discovery.ignored SQL SECURITY INVOKER AS SELECT i.id FROM discovery.items AS i",
        "CREATE CHANGE STREAM discovery_selected"
        " FOR discovery.items, discovery.partial(sent), discovery.single, discovery.sharded, py_discovery_default"
        " OPTIONS (value_capture_type = 'NEW_ROW')",
    )
    tables = dict(spanner.discover_tables(connection=sp.connection, change_stream="discovery_selected"))

    assert tables.keys() == {
        ("", "py_discovery_default"),
        ("discovery", "items"),
        ("discovery", "partial"),
        ("discovery", "single"),
        ("discovery", "sharded"),
    }
    assert tables["", "py_discovery_default"] is None
    assert tables["discovery", "items"] is None
    assert "only some columns" in (tables["discovery", "partial"] or "")
    assert "PRIMARY KEY ()" in (tables["discovery", "single"] or "")
    assert "shard" in (tables["discovery", "sharded"] or "")

    all_tables = dict(spanner.discover_tables(connection=sp.connection, change_stream=SPANNER_STREAM))
    assert all_tables["discovery", "partial"] is None
    assert all_tables["", "py_discovery_default"] is None
    assert all_tables["", "py_discovery_unwatched"] is None
    assert ("discovery", "ignored") not in all_tables


def test_discovery_fails_for_a_missing_change_stream(sp: Spanner) -> None:
    with pytest.raises(cdcx.CdcxError, match="Change stream discovery_missing does not exist"):
        spanner.discover_tables(connection=sp.connection, change_stream="discovery_missing")


def test_reads_changes_as_pyarrow_batches_and_chains_positions(sp: Spanner) -> None:
    sp.ddl("CREATE TABLE py_basic (id INT64 NOT NULL, name STRING(10)) PRIMARY KEY (id)")
    start = spanner.current_position(sp.connection)
    sp.dml("INSERT INTO py_basic (id, name) VALUES (1, 'a'), (2, 'b')")
    sp.dml("UPDATE py_basic SET name = 'c' WHERE id = 1")
    sp.dml("DELETE FROM py_basic WHERE id = 2")
    stop = spanner.current_position(sp.connection)

    changes = spanner.read(
        connection=sp.connection, change_stream=SPANNER_STREAM, tables=[("", "py_basic")], start=start, stop=stop
    )
    items = list(changes)

    assert len(items) == 1
    table, batch, position = items[0]
    assert table == ("", "py_basic")
    assert isinstance(batch, pa.RecordBatch)
    assert batch.to_pydict()["_cdc_op"] == ["insert", "insert", "update", "delete"]
    assert batch.to_pydict()["name"] == ["a", "b", "c", None]
    assert position.endswith("Z")
    assert changes.position == stop

    sp.dml("INSERT INTO py_basic (id, name) VALUES (3, 'd')")
    later = spanner.current_position(sp.connection)
    again = spanner.read(
        connection=sp.connection,
        change_stream=SPANNER_STREAM,
        tables=[("", "py_basic")],
        start=changes.position,
        stop=later,
    )
    assert [b.to_pydict()["id"] for _, b, _ in again] == [[3]]


def test_snapshots_a_table_through_json_stored_chunks(sp: Spanner) -> None:
    sp.ddl("CREATE TABLE py_snap (id INT64 NOT NULL, name STRING(10)) PRIMARY KEY (id)")
    sp.dml("INSERT INTO py_snap (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")

    chunks = spanner.plan_snapshot(connection=sp.connection, table=("", "py_snap"), chunk_rows=2)
    stored = [json.loads(json.dumps(chunk)) for chunk in chunks]
    batches = [
        batch
        for chunk in stored
        for batch in spanner.snapshot(connection=sp.connection, chunk=chunk, batch_rows=10, data_boost=True)
    ]

    assert len(chunks) == 3
    assert sorted(i for batch in batches for i in batch.to_pydict()["id"]) == [1, 2, 3, 4, 5]
    assert {op for batch in batches for op in batch.to_pydict()["_cdc_op"]} == {"snapshot"}


def test_stores_a_chunk_bound_on_a_null_key_as_json_null(sp: Spanner) -> None:
    sp.ddl("CREATE TABLE py_null_key (part STRING(10), id INT64 NOT NULL) PRIMARY KEY (part, id)")
    sp.dml("INSERT INTO py_null_key (part, id) VALUES (NULL, 1), (NULL, 2), ('x', 3), ('x', 4)")

    chunks = spanner.plan_snapshot(connection=sp.connection, table=("", "py_null_key"), chunk_rows=1)
    stored = [json.loads(json.dumps(chunk)) for chunk in chunks]
    ids = [
        i
        for chunk in stored
        for batch in spanner.snapshot(connection=sp.connection, chunk=chunk)
        for i in batch.to_pydict()["id"]
    ]

    assert stored[1]["start"] == [None, "2"]
    assert sorted(ids) == [1, 2, 3, 4]


def test_rejects_a_connection_key_its_credentials_do_not_take(sp: Spanner) -> None:
    connection = {**sp.connection, "service_account_key": "{}"}

    with pytest.raises(cdcx.CdcxError, match="service_account_key"):
        spanner.current_position(connection)  # ty: ignore[invalid-argument-type]


def test_fails_with_a_message_naming_the_change_stream(sp: Spanner) -> None:
    position = spanner.current_position(sp.connection)

    with pytest.raises(cdcx.CdcxError, match="missing_stream"):
        spanner.read(
            connection=sp.connection,
            change_stream="missing_stream",
            tables=[("", "py_basic")],
            start=position,
            stop=position,
        )


def test_chunks_read_in_parallel_threads_together_equal_one_serial_read(sp: Spanner) -> None:
    sp.ddl("CREATE TABLE py_parallel (id INT64 NOT NULL, body STRING(20)) PRIMARY KEY (id)")
    sp.dml(
        "INSERT INTO py_parallel (id, body) SELECT i, CONCAT('row ', CAST(i AS STRING))"
        " FROM UNNEST(GENERATE_ARRAY(1, 400)) AS i"
    )
    chunks = spanner.plan_snapshot(connection=sp.connection, table=("", "py_parallel"), chunk_rows=50)

    assert len(chunks) == 8
    assert_parallel_chunks_equal_one_serial_read(
        chunks=chunks,
        read_chunk=lambda chunk: spanner.snapshot(connection=sp.connection, chunk=chunk, batch_rows=20),
        ids=range(1, 401),
    )
