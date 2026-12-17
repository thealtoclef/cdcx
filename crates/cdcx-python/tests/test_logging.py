"""The events cdcx logs in Rust, received by Python's logging on the `cdcx.<engine>` loggers."""

from __future__ import annotations

import logging

import pytest
from cdcx import mysql
from conftest import Mysql

SERVER_ID = 4545


def test_forwards_read_events_and_warnings_to_python_logging(my: Mysql, caplog: pytest.LogCaptureFixture) -> None:
    my.sql(
        "CREATE TABLE py_logged (id int PRIMARY KEY, label varchar(20)) PARTITION BY RANGE (id)"
        " (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))"
    )
    start = mysql.current_position(connection=my.connection, kind="file")
    my.sql("INSERT INTO py_logged VALUES (1, 'secret-label'), (11, 'other'); ALTER TABLE py_logged DROP PARTITION p0")
    stop = mysql.current_position(connection=my.connection, kind="file")
    # set after the import, which pyo3-log must still honour, as it caches no level
    caplog.set_level(logging.DEBUG, logger="cdcx")

    list(
        mysql.read(
            connection=my.connection, tables=[("test", "py_logged")], start=start, stop=stop, server_id=SERVER_ID
        )
    )

    records = [record for record in caplog.records if record.name == "cdcx.mysql"]
    messages = [record.getMessage() for record in records]
    assert any(record.levelno == logging.INFO and "Read ended" in record.getMessage() for record in records), messages
    warnings = [record.getMessage() for record in records if record.levelno == logging.WARNING]
    assert len(warnings) == 1, messages
    assert "test.py_logged" in warnings[0] and "DROP PARTITION p0" in warnings[0], warnings
    assert not any("secret-label" in message or my.connection in message for message in messages), messages
