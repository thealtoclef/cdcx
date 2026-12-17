"""MySQL reads and snapshots through the Python API, against a real MySQL."""

from __future__ import annotations

import json

import cdcx
import pyarrow as pa
import pytest
from cdcx import mysql
from conftest import Mysql, assert_parallel_chunks_equal_one_serial_read

SERVER_ID = 4343


def test_reads_changes_as_pyarrow_batches_and_chains_positions(my: Mysql) -> None:
    my.sql("CREATE TABLE py_basic (id int PRIMARY KEY, name varchar(10))")
    start = mysql.current_position(connection=my.connection, kind="file")
    my.sql(
        "INSERT INTO py_basic VALUES (1, 'a'), (2, 'b'); UPDATE py_basic SET name = 'c' WHERE id = 1;"
        " DELETE FROM py_basic WHERE id = 2"
    )
    stop = mysql.current_position(connection=my.connection, kind="file")

    changes = mysql.read(
        connection=my.connection, tables=[("test", "py_basic")], start=start, stop=stop, server_id=SERVER_ID
    )
    items = list(changes)

    assert len(items) == 1
    table, batch, position = items[0]
    assert table == ("test", "py_basic")
    assert isinstance(batch, pa.RecordBatch)
    assert batch.to_pydict()["_cdc_op"] == ["insert", "insert", "update", "delete"]
    assert batch.to_pydict()["name"] == ["a", "b", "c", "b"]
    assert position.startswith("file:")
    assert changes.position == stop
    assert [field.name for field in batch.schema if (field.metadata or {}).get(b"cdcx.identity") == b"true"] == ["id"]

    my.sql("INSERT INTO py_basic VALUES (3, 'd')")
    later = mysql.current_position(connection=my.connection, kind="file")
    again = mysql.read(
        connection=my.connection,
        tables=[("test", "py_basic")],
        start=changes.position,
        stop=later,
        server_id=SERVER_ID,
    )
    assert [b.to_pydict()["id"] for _, b, _ in again] == [[3]]


def test_snapshots_a_table_through_json_stored_chunks(my: Mysql) -> None:
    my.sql("CREATE TABLE py_snap (id int PRIMARY KEY, name varchar(10))")
    my.sql("INSERT INTO py_snap VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")

    chunks = mysql.plan_snapshot(connection=my.connection, table=("test", "py_snap"), chunk_rows=2)
    stored = [json.loads(json.dumps(chunk)) for chunk in chunks]
    batches = [
        batch for chunk in stored for batch in mysql.snapshot(connection=my.connection, chunk=chunk, batch_rows=10)
    ]

    assert len(chunks) == 3
    assert [i for batch in batches for i in batch.to_pydict()["id"]] == [1, 2, 3, 4, 5]
    assert {op for batch in batches for op in batch.to_pydict()["_cdc_op"]} == {"snapshot"}


def test_snapshots_a_partitioned_table_one_partition_at_a_time(my: Mysql) -> None:
    my.sql(
        "CREATE TABLE py_parts (id int PRIMARY KEY) PARTITION BY RANGE (id)"
        " (PARTITION p0 VALUES LESS THAN (3), PARTITION p1 VALUES LESS THAN MAXVALUE)"
    )
    my.sql("INSERT INTO py_parts VALUES (1), (2), (3), (4), (5)")

    chunks = mysql.plan_snapshot(connection=my.connection, table=("test", "py_parts"), chunk_rows=10)
    stored = [json.loads(json.dumps(chunk)) for chunk in chunks]
    ids = [
        [i for batch in mysql.snapshot(connection=my.connection, chunk=chunk) for i in batch.to_pydict()["id"]]
        for chunk in stored
    ]

    assert [chunk["partition"] for chunk in chunks] == [
        {"name": "p0", "bound": "RANGE (`id`) VALUES LESS THAN (3)"},
        {"name": "p1", "bound": "RANGE (`id`) VALUES FROM (3) LESS THAN (MAXVALUE)"},
    ]
    assert ids == [[1, 2], [3, 4, 5]]


def test_raises_cdcx_error_naming_the_problem(my: Mysql) -> None:
    with pytest.raises(cdcx.CdcxError, match="kind"):
        mysql.current_position(connection=my.connection, kind="lsn")  # ty: ignore[invalid-argument-type]
    start = mysql.current_position(connection=my.connection, kind="file")
    with pytest.raises(cdcx.CdcxError, match="test.missing"):
        mysql.read(connection=my.connection, tables=[("test", "missing")], start=start, stop=start, server_id=SERVER_ID)


def test_chunks_read_in_parallel_threads_together_equal_one_serial_read(my: Mysql) -> None:
    my.sql("CREATE TABLE py_parallel (id int PRIMARY KEY, body varchar(20))")
    my.sql(
        "SET SESSION cte_max_recursion_depth = 2000; INSERT INTO py_parallel WITH RECURSIVE n (i) AS"
        " (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) SELECT i, CONCAT('row ', i) FROM n"
    )
    chunks = mysql.plan_snapshot(connection=my.connection, table=("test", "py_parallel"), chunk_rows=250)

    assert len(chunks) == 8
    assert_parallel_chunks_equal_one_serial_read(
        chunks=chunks,
        read_chunk=lambda chunk: mysql.snapshot(connection=my.connection, chunk=chunk, batch_rows=100),
        ids=range(1, 2001),
    )
