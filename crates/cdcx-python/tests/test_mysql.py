"""MySQL reads and snapshots through the Python API, against a real MySQL."""

from __future__ import annotations

import json

import cdcx
import pyarrow as pa
import pytest
from cdcx import mysql
from conftest import Mysql, assert_parallel_chunks_equal_one_serial_read

SERVER_ID = 4343


def test_discovers_only_usable_identities(my: Mysql) -> None:
    my.sql(
        """CREATE DATABASE `discover'my`;
        CREATE TABLE `discover'my`.plain (id int PRIMARY KEY);
        CREATE TABLE `discover'my`.composite (a int NOT NULL, b int NOT NULL, UNIQUE (a, b));
        CREATE TABLE `discover'my`.nullable (a int NOT NULL, b int, UNIQUE (a, b));
        CREATE TABLE `discover'my`.prefixed (v varchar(20) NOT NULL, UNIQUE (v(5)));
        CREATE TABLE `discover'my`.virtual_key (a int NOT NULL, b int AS (a + 1) VIRTUAL NOT NULL, UNIQUE (b));
        CREATE TABLE `discover'my`.expression_key (a int NOT NULL, UNIQUE ((a + 1)));
        CREATE TABLE `discover'my`.no_index (id int);
        CREATE VIEW `discover'my`.ignored AS SELECT * FROM `discover'my`.plain;"""
    )
    schema = "discover'my"
    tables = dict(mysql.discover_tables(connection=my.connection, schema=schema))
    assert {table for table, reason in tables.items() if reason is None} == {(schema, "plain"), (schema, "composite")}
    assert {table for table, reason in tables.items() if reason is not None} == {
        (schema, "nullable"),
        (schema, "prefixed"),
        (schema, "virtual_key"),
        (schema, "expression_key"),
        (schema, "no_index"),
    }
    assert "unique index" in (tables[schema, "nullable"] or "")


def test_discovers_identity_only_when_visible_metadata_is_conclusive(my: Mysql) -> None:
    my.sql(
        """CREATE DATABASE discovery_privileges;
        CREATE USER 'discovery_limited'@'%' IDENTIFIED BY 'discovery-test';
        CREATE TABLE discovery_privileges.visible_alternative (
            id int NOT NULL UNIQUE, payload int NOT NULL UNIQUE
        );
        CREATE TABLE discovery_privileges.known_missing (id int NOT NULL, payload int, UNIQUE (id, payload));
        GRANT SELECT (payload) ON discovery_privileges.visible_alternative TO 'discovery_limited'@'%';
        GRANT SELECT (payload) ON discovery_privileges.known_missing TO 'discovery_limited'@'%';"""
    )
    host = my.connection.split("@", 1)[1].rsplit("/", 1)[0]
    connection = f"mysql://discovery_limited:discovery-test@{host}/discovery_privileges"

    schema = "discovery_privileges"
    tables = dict(mysql.discover_tables(connection=connection, schema=schema))
    assert tables[schema, "visible_alternative"] is None
    assert "unique index" in (tables[schema, "known_missing"] or "")

    my.sql(
        """CREATE TABLE discovery_privileges.hidden_key (id int NOT NULL UNIQUE, payload int);
        GRANT SELECT (payload) ON discovery_privileges.hidden_key TO 'discovery_limited'@'%';"""
    )
    with pytest.raises(cdcx.CdcxError, match=r"Cannot determine the row identity of discovery_privileges\.hidden_key"):
        mysql.discover_tables(connection=connection, schema="discovery_privileges")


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
    assert position.split(":")[1] == my.sql("SELECT @@server_uuid")
    assert changes.position == stop
    assert [field.name for field in batch.schema if (field.metadata or {}).get(b"cdcx.identity") == b"true"] == ["id"]

    my.sql("INSERT INTO py_basic VALUES (3, 'd')")
    later = mysql.current_position(connection=my.connection, kind="file")
    again = mysql.read(
        connection=my.connection,
        tables=[("test", "py_basic")],
        start=json.loads(json.dumps(position)),
        stop=later,
        server_id=SERVER_ID,
    )
    assert [b.to_pydict()["id"] for _, b, _ in again] == [[3]]


def test_reports_file_backlog_and_rejects_unverified_positions(my: Mysql) -> None:
    my.sql("CREATE TABLE py_binlog_health (id int PRIMARY KEY)")
    start = mysql.current_position(connection=my.connection, kind="file", replica=True)
    my.sql("INSERT INTO py_binlog_health VALUES (1)")
    stop = mysql.current_position(connection=my.connection, kind="file")

    assert mysql.binlog_health(connection=my.connection, position=stop)["backlog_bytes"] == 0
    backlog = mysql.binlog_health(connection=my.connection, position=start, replica=True)["backlog_bytes"]
    assert backlog is not None and backlog > 0

    _, _, raw = start.split(":", 2)
    with pytest.raises(cdcx.CdcxError, match="UUID"):
        mysql.binlog_health(connection=my.connection, position=f"file:{raw}")


def test_snapshots_a_table_through_json_stored_chunks(my: Mysql) -> None:
    my.sql("CREATE TABLE py_snap (id int PRIMARY KEY, name varchar(10))")
    my.sql("INSERT INTO py_snap VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")

    chunks = mysql.plan_snapshot(
        connection=my.connection, table=("test", "py_snap"), chunk_rows=2, lock_timeout=1, statement_timeout=5
    )
    stored = [json.loads(json.dumps(chunk)) for chunk in chunks]
    batches = [
        batch
        for chunk in stored
        for batch in mysql.snapshot(connection=my.connection, chunk=chunk, batch_rows=10, statement_timeout=5)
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
