"""Postgres reads, snapshots and source setup through the Python API, against a real Postgres."""

from __future__ import annotations

import datetime
import json
import time
from typing import Any

import cdcx
import pyarrow as pa
import pytest
from cdcx import postgres
from cdcx._types import ChunkSplit
from conftest import Postgres, assert_parallel_chunks_equal_one_serial_read


def make_source(*, pg: Postgres, name: str) -> None:
    pg.sql(
        f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'slot_{name}';"
        f" DROP PUBLICATION IF EXISTS pub_{name}; DROP TABLE IF EXISTS {name};"
        f" CREATE TABLE {name} (id int PRIMARY KEY, name text);"
        f" CREATE PUBLICATION pub_{name} FOR TABLE {name};"
    )
    pg.sql(f"SELECT pg_create_logical_replication_slot('slot_{name}', 'pgoutput')")


IDENTITY_SPLIT: ChunkSplit = {"kind": "identity", "index": None, "storage": None}


def reached(pg: Postgres) -> dict[str, Any]:
    """The position a snapshot of `pg` must reach: its current one, which a primary has already flushed."""
    return {"position": postgres.current_position(pg.connection), "position_wait": 0.0}


def snapshot(*, pg: Postgres, name: str, **kwargs: Any) -> list[pa.RecordBatch]:
    batches: list[pa.RecordBatch] = []
    start = reached(pg)
    for chunk in postgres.plan_snapshot(connection=pg.connection, **start, table=("public", name)):
        batches.extend(postgres.snapshot(connection=pg.connection, **start, chunk=chunk, **kwargs))
    return batches


def read(*, pg: Postgres, name: str, start: str, stop: str, **kwargs: Any) -> postgres.PostgresChanges:
    kwargs.setdefault("slot_wait", 5.0)
    kwargs.setdefault("stored", None)
    return postgres.read(
        connection=pg.connection,
        slot=f"slot_{name}",
        publication=f"pub_{name}",
        tables=[("public", name)],
        start=start,
        stop=stop,
        **kwargs,
    )


def test_reports_slot_health_without_advancing_it(pg: Postgres) -> None:
    make_source(pg=pg, name="py_slot_health")
    before = postgres.slot_health(connection=pg.connection, slot="slot_py_slot_health")
    assert before is not None
    assert before["plugin"] == "pgoutput"
    assert not before["active"]
    assert before["confirmed_flush_lsn"] is not None
    pg.sql("INSERT INTO py_slot_health VALUES (1)")

    health = postgres.slot_health(connection=pg.connection, slot="slot_py_slot_health")
    assert health is not None
    assert health["retained_wal_bytes"] is not None and health["retained_wal_bytes"] > 0
    assert health["confirmed_flush_lsn"] == before["confirmed_flush_lsn"]
    assert postgres.slot_health(connection=pg.connection, slot="slot_py_never_created") is None


def test_accepts_snapshot_timeouts_on_planning_and_page_reads(pg: Postgres) -> None:
    make_source(pg=pg, name="py_bounded_query")
    pg.sql("INSERT INTO py_bounded_query VALUES (1, 'a')")
    start = postgres.current_position(pg.connection)
    (chunk,) = postgres.plan_snapshot(
        connection=pg.connection,
        table=("public", "py_bounded_query"),
        position=start,
        position_wait=0,
        lock_timeout=1,
        statement_timeout=5,
    )
    (batch,) = postgres.snapshot(
        connection=pg.connection,
        chunk=chunk,
        position=start,
        position_wait=0,
        statement_timeout=5,
    )
    assert batch.to_pydict()["id"] == [1]


def test_discovers_only_published_tables_and_reports_table_blockers(pg: Postgres) -> None:
    pg.sql(
        """CREATE SCHEMA "discover'pg";
        CREATE TABLE "discover'pg".plain (id int PRIMARY KEY);
        CREATE TABLE "discover'pg".keyless (id int);
        CREATE TABLE "discover'pg".indexed (a int NOT NULL, b int NOT NULL, payload text);
        CREATE UNIQUE INDEX identity_idx ON "discover'pg".indexed (a, b) INCLUDE (payload);
        ALTER TABLE "discover'pg".indexed REPLICA IDENTITY USING INDEX identity_idx;
        CREATE TABLE "discover'pg".conflict (id int PRIMARY KEY, code int NOT NULL);
        CREATE UNIQUE INDEX discovery_conflicting_key ON "discover'pg".conflict (code);
        ALTER TABLE "discover'pg".conflict REPLICA IDENTITY USING INDEX discovery_conflicting_key;
        CREATE TABLE "discover'pg".partial (id int PRIMARY KEY, payload text);
        CREATE TABLE "discover'pg".filtered (id int PRIMARY KEY);
        CREATE TABLE "discover'pg".unpublished (id int PRIMARY KEY);
        CREATE TABLE "discover'pg".partitioned (id int PRIMARY KEY) PARTITION BY RANGE (id);
        CREATE TABLE "discover'pg".child PARTITION OF "discover'pg".partitioned FOR VALUES FROM (0) TO (10);
        CREATE TABLE public.discovery_public (id int PRIMARY KEY);
        CREATE PUBLICATION "discover'pub" FOR TABLE
            "discover'pg".plain, "discover'pg".keyless, "discover'pg".indexed, "discover'pg".conflict,
            "discover'pg".partial (id), "discover'pg".filtered WHERE (id > 0), "discover'pg".partitioned,
            public.discovery_public WITH (publish_via_partition_root = true);"""
    )
    slots = pg.sql("SELECT count(*) FROM pg_replication_slots")
    schema = "discover'pg"
    tables = dict(postgres.discover_tables(connection=pg.connection, publication="discover'pub"))

    assert {table for table, reason in tables.items() if reason is None} == {
        (schema, "conflict"),
        (schema, "indexed"),
        (schema, "keyless"),
        (schema, "partitioned"),
        (schema, "plain"),
        ("public", "discovery_public"),
    }
    assert {table for table, reason in tables.items() if reason is not None} == {
        (schema, "filtered"),
        (schema, "partial"),
    }
    assert "filters rows" in (tables[schema, "filtered"] or "")
    assert "lists columns" in (tables[schema, "partial"] or "")
    assert pg.sql("SELECT count(*) FROM pg_replication_slots") == slots


def test_discovers_all_tables_publication_across_schemas(pg: Postgres) -> None:
    pg.sql(
        """CREATE SCHEMA discovery_all;
        CREATE TABLE discovery_all.items (id int PRIMARY KEY);
        CREATE TABLE public.discovery_all_items (id int PRIMARY KEY);
        CREATE UNLOGGED TABLE discovery_all.unlogged (id int PRIMARY KEY);
        CREATE VIEW discovery_all.ignored AS SELECT * FROM discovery_all.items;
        CREATE PUBLICATION discovery_everything FOR ALL TABLES;"""
    )
    tables = dict(postgres.discover_tables(connection=pg.connection, publication="discovery_everything"))

    assert tables["discovery_all", "items"] is None
    assert tables["public", "discovery_all_items"] is None
    assert ("discovery_all", "unlogged") not in tables
    assert ("discovery_all", "ignored") not in tables


def test_distinguishes_an_empty_publication_from_an_unknown_one(pg: Postgres) -> None:
    publication = "p" * int(pg.sql("SHOW max_identifier_length"))
    pg.sql(f"CREATE PUBLICATION {publication};")

    assert postgres.discover_tables(connection=pg.connection, publication=publication) == []
    with pytest.raises(cdcx.CdcxError, match="Publication .* does not exist"):
        postgres.discover_tables(connection=pg.connection, publication=f"{publication}x")


def test_discovers_schema_publication_when_search_path_shadows_catalogs(pg: Postgres) -> None:
    pg.sql(
        """CREATE SCHEMA discovery_shadow;
        CREATE TABLE discovery_shadow.pg_class (id int PRIMARY KEY);
        CREATE TABLE discovery_shadow.pg_namespace (id int PRIMARY KEY);
        CREATE TABLE discovery_shadow.pg_index (id int PRIMARY KEY);
        CREATE TABLE discovery_shadow.pg_attribute (id int PRIMARY KEY);
        CREATE TABLE discovery_shadow.pg_publication (id int PRIMARY KEY);
        CREATE PUBLICATION discovery_schema_pub FOR TABLES IN SCHEMA discovery_shadow;"""
    )
    connection = f"{pg.connection} options='-c search_path=discovery_shadow,pg_catalog'"

    assert dict(postgres.discover_tables(connection=connection, publication="discovery_schema_pub")) == {
        ("discovery_shadow", name): None
        for name in ("pg_attribute", "pg_class", "pg_index", "pg_namespace", "pg_publication")
    }


def test_reads_changes_as_pyarrow_batches_and_chains_positions(pg: Postgres) -> None:
    make_source(pg=pg, name="py_basic")
    start = postgres.current_position(pg.connection)
    pg.sql(
        "INSERT INTO py_basic VALUES (1, 'a'), (2, 'b'); UPDATE py_basic SET name = 'c' WHERE id = 1;"
        " DELETE FROM py_basic WHERE id = 2;"
    )
    stop = postgres.current_position(pg.connection)

    changes = read(pg=pg, name="py_basic", start=start, stop=stop)
    items = list(changes)

    assert len(items) == 1
    table, batch, position = items[0]
    assert table == ("public", "py_basic")
    assert isinstance(batch, pa.RecordBatch)
    assert batch.column_names[:2] == ["id", "name"]
    assert batch.to_pydict()["_cdc_op"] == ["insert", "insert", "update", "delete"]
    assert batch.to_pydict()["name"] == ["a", "b", "c", None]
    assert isinstance(position, str) and "/" in position
    assert changes.position == stop

    pg.sql("INSERT INTO py_basic VALUES (3, 'd')")
    later = postgres.current_position(pg.connection)
    again = list(read(pg=pg, name="py_basic", start=changes.position, stop=later))
    assert [b.to_pydict()["id"] for _, b, _ in again] == [[3]]


def test_position_is_none_until_the_read_ends(pg: Postgres) -> None:
    make_source(pg=pg, name="py_pending")
    start = postgres.current_position(pg.connection)
    pg.sql("INSERT INTO py_pending SELECT generate_series(1, 3)")
    stop = postgres.current_position(pg.connection)

    changes = read(pg=pg, name="py_pending", start=start, stop=stop, batch_rows=2)
    assert changes.position is None
    first = next(changes)
    assert first[1].num_rows == 2
    assert changes.position is None
    rest = list(changes)
    assert sum(b.num_rows for _, b, _ in rest) == 1
    assert changes.position == stop


def test_stored_position_confirms_the_slot(pg: Postgres) -> None:
    make_source(pg=pg, name="py_stored")
    start = postgres.current_position(pg.connection)
    pg.sql("INSERT INTO py_stored VALUES (1)")
    stop = postgres.current_position(pg.connection)

    list(read(pg=pg, name="py_stored", start=start, stop=stop, stored=start))
    # the caller stores the end of the first read, then the next read starts there and confirms it
    list(read(pg=pg, name="py_stored", start=stop, stop=stop, stored=stop))

    confirmed = pg.sql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'slot_py_stored'")
    assert confirmed == stop


def test_rejects_a_stored_position_after_the_start(pg: Postgres) -> None:
    make_source(pg=pg, name="py_stored_ahead")
    start = postgres.current_position(pg.connection)
    pg.sql("INSERT INTO py_stored_ahead VALUES (1)")
    stop = postgres.current_position(pg.connection)

    with pytest.raises(cdcx.CdcxError, match="Stored position"):
        list(read(pg=pg, name="py_stored_ahead", start=start, stop=stop, stored=stop))


def test_errors_raise_cdcx_error_with_the_reason(pg: Postgres) -> None:
    make_source(pg=pg, name="py_error")
    start = postgres.current_position(pg.connection)

    with pytest.raises(cdcx.CdcxError, match="public.missing does not exist"):
        list(
            postgres.read(
                connection=pg.connection,
                slot="slot_py_error",
                publication="pub_py_error",
                tables=[("public", "missing")],
                start=start,
                stop=start,
                slot_wait=5.0,
                stored=None,
            )
        )
    with pytest.raises(cdcx.CdcxError, match="Invalid Postgres LSN"):
        read(pg=pg, name="py_error", start="nope", stop=start)
    with pytest.raises(cdcx.CdcxError, match="at least one row"):
        read(pg=pg, name="py_error", start=start, stop=start, batch_rows=0)


def test_keeps_the_connection_while_python_holds_a_batch(pg: Postgres) -> None:
    make_source(pg=pg, name="py_held")
    start = postgres.current_position(pg.connection)
    pg.sql("INSERT INTO py_held VALUES (1); INSERT INTO py_held VALUES (2)")
    stop = postgres.current_position(pg.connection)
    pg.sql("ALTER SYSTEM SET wal_sender_timeout = '2s'")
    pg.sql("SELECT pg_reload_conf()")
    try:
        changes = read(pg=pg, name="py_held", start=start, stop=stop, batch_rows=1)
        next(changes)
        time.sleep(5)
        active = pg.sql("SELECT active_pid IS NOT NULL FROM pg_replication_slots WHERE slot_name = 'slot_py_held'")
        assert active == "t", "the server ended the session while Python held a batch"
        assert sum(b.num_rows for _, b, _ in changes) == 1
    finally:
        pg.sql("ALTER SYSTEM RESET wal_sender_timeout")
        pg.sql("SELECT pg_reload_conf()")


def test_waits_for_the_slot_up_to_slot_wait(pg: Postgres) -> None:
    make_source(pg=pg, name="py_busy")
    start = postgres.current_position(pg.connection)
    holder = read(pg=pg, name="py_busy", start=start, stop=start)

    with pytest.raises(cdcx.CdcxError, match="in use by process"):
        read(pg=pg, name="py_busy", start=start, stop=start, slot_wait=0.2)
    del holder


def test_truncates_arrays_and_intervals(pg: Postgres) -> None:
    pg.sql(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'slot_py_rich';"
        " DROP PUBLICATION IF EXISTS pub_py_rich; DROP TABLE IF EXISTS py_rich;"
        " CREATE TABLE py_rich (id int PRIMARY KEY, tags text[], span interval);"
        " CREATE PUBLICATION pub_py_rich FOR TABLE py_rich;"
    )
    pg.sql("SELECT pg_create_logical_replication_slot('slot_py_rich', 'pgoutput')")
    start = postgres.current_position(pg.connection)
    pg.sql("INSERT INTO py_rich VALUES (1, '{a,b}', '1 day 00:00:01'); TRUNCATE py_rich")
    stop = postgres.current_position(pg.connection)

    ((_, batch, _),) = list(read(pg=pg, name="py_rich", start=start, stop=stop))

    assert batch.to_pydict()["_cdc_op"] == ["insert", "truncate"]
    assert batch.to_pydict()["tags"] == [["a", "b"], None]
    assert batch.schema.field("span").type == pa.month_day_nano_interval()
    assert batch.schema.field("tags").type == pa.list_(pa.string())
    assert batch.to_pydict()["span"] == [pa.MonthDayNano([0, 1, 1_000_000_000]), None]


def test_snapshot_matches_the_change_batches_of_the_same_rows(pg: Postgres) -> None:
    make_source(pg=pg, name="py_snap")
    pg.sql("ALTER TABLE py_snap ADD COLUMN amount numeric(10, 2), ADD COLUMN at timestamptz, ADD COLUMN tags date[]")
    start = postgres.current_position(pg.connection)
    pg.sql(
        "INSERT INTO py_snap SELECT i, 'n' || i, i / 4.0,"
        " CASE WHEN i = 5 THEN 'infinity' ELSE '2024-01-01 07:00+07' END::timestamptz, '{2024-01-01}'"
        " FROM generate_series(1, 5) i"
    )
    stop = postgres.current_position(pg.connection)

    snapshot_batches = snapshot(pg=pg, name="py_snap", batch_rows=2)
    changes = [batch for _, batch, _ in read(pg=pg, name="py_snap", start=start, stop=stop)]

    assert [batch.num_rows for batch in snapshot_batches] == [2, 2, 1]
    snapshot_table = pa.Table.from_batches(snapshot_batches)
    changes_table = pa.Table.from_batches(changes)
    assert snapshot_table.schema == changes_table.schema
    data = ["id", "name", "amount", "at", "tags"]
    assert snapshot_table.select(data).to_pylist() == changes_table.select(data).to_pylist()
    assert set(snapshot_table.column("_cdc_op").to_pylist()) == {"snapshot"}
    assert snapshot_table.schema.field("at").type == pa.timestamp("us", tz="UTC")
    amount = snapshot_table.schema.field("amount").type
    assert isinstance(amount, pa.OpaqueType)
    assert (amount.vendor_name, amount.type_name, amount.storage_type) == ("PostgreSQL", "numeric(10,2)", pa.string())
    assert snapshot_table.column("at")[4].as_py() == datetime.datetime.max.replace(tzinfo=datetime.UTC)


def test_snapshot_of_a_missing_table_raises(pg: Postgres) -> None:
    with pytest.raises(cdcx.CdcxError, match="does not exist"):
        postgres.plan_snapshot(connection=pg.connection, **reached(pg), table=("public", "py_missing"))


def test_plans_a_snapshot_as_primary_key_range_chunks_of_plain_values(pg: Postgres) -> None:
    pg.sql(
        "DROP TABLE IF EXISTS py_chunks; CREATE TABLE py_chunks (id int PRIMARY KEY, body text);"
        " INSERT INTO py_chunks SELECT i, 'row ' || i FROM generate_series(1, 2000) i"
    )

    start = reached(pg)
    chunks = postgres.plan_snapshot(connection=pg.connection, **start, table=("public", "py_chunks"), chunk_rows=500)

    assert chunks == [
        {
            "table": ("public", "py_chunks"),
            "partition": None,
            "key": ["id"],
            "key_types": ["integer"],
            "start": None,
            "end": ["501"],
            "split": IDENTITY_SPLIT,
        },
        {
            "table": ("public", "py_chunks"),
            "partition": None,
            "key": ["id"],
            "key_types": ["integer"],
            "start": ["501"],
            "end": ["1001"],
            "split": IDENTITY_SPLIT,
        },
        {
            "table": ("public", "py_chunks"),
            "partition": None,
            "key": ["id"],
            "key_types": ["integer"],
            "start": ["1001"],
            "end": ["1501"],
            "split": IDENTITY_SPLIT,
        },
        {
            "table": ("public", "py_chunks"),
            "partition": None,
            "key": ["id"],
            "key_types": ["integer"],
            "start": ["1501"],
            "end": None,
            "split": IDENTITY_SPLIT,
        },
    ]
    ids = [
        i
        for chunk in chunks
        for batch in postgres.snapshot(connection=pg.connection, **start, chunk=chunk)
        for i in batch.column("id").to_pylist()
    ]
    assert sorted(ids) == list(range(1, 2001))


def test_snapshots_a_table_without_a_primary_key_through_json_stored_page_range_chunks(pg: Postgres) -> None:
    pg.sql(
        "DROP TABLE IF EXISTS py_heap; CREATE TABLE py_heap (id int, body text);"
        " INSERT INTO py_heap SELECT i, repeat('x', 200) FROM generate_series(1, 3000) i"
    )

    start = reached(pg)
    chunks = postgres.plan_snapshot(connection=pg.connection, **start, table=("public", "py_heap"), chunk_rows=500)
    stored = [json.loads(json.dumps(chunk)) for chunk in chunks]
    ids = [
        i
        for chunk in stored
        for batch in postgres.snapshot(connection=pg.connection, **start, chunk=chunk)
        for i in batch.column("id").to_pylist()
    ]

    assert len(chunks) > 1
    assert {chunk["split"]["kind"] for chunk in chunks} == {"pages"}
    assert sorted(ids) == list(range(1, 3001))


def test_snapshot_reads_composites_as_tagged_row_literals_and_money_as_minor_units(pg: Postgres) -> None:
    pg.sql(
        "DROP TABLE IF EXISTS py_shapes; DROP TYPE IF EXISTS py_address;"
        " CREATE TYPE py_address AS (street text, zip int);"
        " CREATE TABLE py_shapes (id int PRIMARY KEY, home py_address, cash money);"
        " INSERT INTO py_shapes VALUES (1, ROW('Main St', 12345), 12.5)"
    )

    (batch,) = snapshot(pg=pg, name="py_shapes", batch_bytes=1 << 20)

    home = batch.schema.field("home").type
    assert isinstance(home, pa.OpaqueType)
    assert (home.type_name, home.storage_type) == ("py_address", pa.string())
    assert batch.to_pydict()["home"] == ['("Main St",12345)']
    assert batch.to_pydict()["cash"] == [1250]


def test_tags_json_uuid_and_types_without_an_arrow_equivalent(pg: Postgres) -> None:
    pg.sql(
        "DROP TABLE IF EXISTS py_tags;"
        " CREATE TABLE py_tags (id int PRIMARY KEY, doc jsonb, uid uuid, span int4range);"
        " INSERT INTO py_tags VALUES (1, '{\"a\": 1}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '[1,5)')"
    )

    (batch,) = snapshot(pg=pg, name="py_tags")

    assert batch.schema.field("doc").type == pa.json_()
    assert batch.schema.field("uid").type == pa.uuid()
    assert batch.schema.field("span").type == pa.opaque(pa.string(), "int4range", "PostgreSQL")
    row = batch.to_pylist()[0]
    assert row["doc"] == '{"a": 1}'
    assert str(row["uid"]) == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
    assert row["span"] == "[1,5)"


def test_prepares_the_slot_then_drops_it(pg: Postgres) -> None:
    pg.sql(
        "DROP PUBLICATION IF EXISTS pub_py_prepared; DROP TABLE IF EXISTS py_prepared;"
        " CREATE TABLE py_prepared (id int PRIMARY KEY); CREATE PUBLICATION pub_py_prepared FOR TABLE py_prepared"
    )

    start = postgres.prepare(
        connection=pg.connection,
        slot="slot_py_prepared",
        publication="pub_py_prepared",
        tables=[("public", "py_prepared")],
    )
    pg.sql("INSERT INTO py_prepared VALUES (1)")
    stop = postgres.current_position(pg.connection)

    assert [b.to_pydict()["id"] for _, b, _ in read(pg=pg, name="py_prepared", start=start, stop=stop)] == [[1]]
    postgres.drop_slot(connection=pg.connection, slot="slot_py_prepared")
    assert pg.sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'slot_py_prepared'") == "0"


def test_reads_a_chunk_stored_as_json(pg: Postgres) -> None:
    pg.sql(
        "DROP TABLE IF EXISTS py_stored_chunk; CREATE TABLE py_stored_chunk (id int PRIMARY KEY);"
        " INSERT INTO py_stored_chunk SELECT generate_series(1, 3)"
    )
    start = reached(pg)
    (chunk,) = postgres.plan_snapshot(connection=pg.connection, **start, table=("public", "py_stored_chunk"))

    stored = json.loads(json.dumps(chunk))

    (batch,) = postgres.snapshot(connection=pg.connection, **start, chunk=stored)
    assert batch.column("id").to_pylist() == [1, 2, 3]


def test_rejects_invalid_snapshot_arguments_and_a_missing_slot(pg: Postgres) -> None:
    pg.sql("DROP TABLE IF EXISTS py_invalid; CREATE TABLE py_invalid (id int PRIMARY KEY)")
    start = reached(pg)
    (chunk,) = postgres.plan_snapshot(connection=pg.connection, **start, table=("public", "py_invalid"))

    with pytest.raises(cdcx.CdcxError, match="at least one row"):
        postgres.plan_snapshot(connection=pg.connection, **start, table=("public", "py_invalid"), chunk_rows=0)
    with pytest.raises(cdcx.CdcxError, match="between one byte"):
        postgres.snapshot(connection=pg.connection, **start, chunk=chunk, batch_bytes=0)
    with pytest.raises(cdcx.CdcxError, match="does not exist"):
        postgres.drop_slot(connection=pg.connection, slot="slot_py_never_made")
    # a position the primary has not flushed is another server's
    with pytest.raises(cdcx.CdcxError, match="Position FFFFFFFF/0 is past the WAL the primary has flushed"):
        postgres.plan_snapshot(
            connection=pg.connection, table=("public", "py_invalid"), position="FFFFFFFF/0", position_wait=0.0
        )
    with pytest.raises(cdcx.CdcxError, match="Position wait must be"):
        postgres.snapshot(connection=pg.connection, chunk=chunk, position="0/0", position_wait=-1.0)


def test_chunks_read_in_parallel_threads_together_equal_one_serial_read(pg: Postgres) -> None:
    pg.sql(
        "DROP TABLE IF EXISTS py_parallel; CREATE TABLE py_parallel (id int PRIMARY KEY, body text);"
        " INSERT INTO py_parallel SELECT i, 'row ' || i FROM generate_series(1, 2000) i"
    )
    start = reached(pg)
    chunks = postgres.plan_snapshot(connection=pg.connection, **start, table=("public", "py_parallel"), chunk_rows=250)

    assert len(chunks) == 8
    assert_parallel_chunks_equal_one_serial_read(
        chunks=chunks,
        read_chunk=lambda chunk: postgres.snapshot(connection=pg.connection, **start, chunk=chunk, batch_rows=100),
        ids=range(1, 2001),
    )
