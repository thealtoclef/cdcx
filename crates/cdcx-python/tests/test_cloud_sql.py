"""Native Cloud SQL bridge configuration and lifecycle."""

from __future__ import annotations

import json
import socket
from pathlib import Path
from typing import Literal, cast

import cdcx
import pytest
from cdcx import cloud_sql


@pytest.fixture
def fake_adc(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    credentials = tmp_path / "adc.json"
    credentials.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "test-client",
                "client_secret": "test-secret",
                "refresh_token": "unused",
                "token_uri": "http://127.0.0.1:1/token",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(credentials))


def test_rejects_malformed_connection_name() -> None:
    with pytest.raises(cdcx.CdcxError, match="Invalid Cloud SQL connection name"):
        cloud_sql.CloudSqlBridge(instance="project:region", ip_type="public")


def test_rejects_unknown_ip_type() -> None:
    with pytest.raises(cdcx.CdcxError, match="Invalid Cloud SQL IP type"):
        cloud_sql.CloudSqlBridge(instance="project:region:instance", ip_type=cast(Literal["public", "private"], "psc"))


def test_starts_and_closes_native_bridge(fake_adc: None) -> None:
    with (
        cloud_sql.CloudSqlBridge(
            instance="test-project:us-central1:test-instance",
            ip_type="private",
            iam_database_authentication=True,
        ) as bridge,
        socket.create_connection(("127.0.0.1", bridge.port), timeout=2) as connection,
    ):
        assert connection

    with pytest.raises(cdcx.CdcxError, match="Cloud SQL bridge is closed"):
        _ = bridge.port
    bridge.close()


def test_exit_accepts_protocol_keyword_arguments(fake_adc: None) -> None:
    bridge = cloud_sql.CloudSqlBridge(instance="test-project:us-central1:test-instance", ip_type="public")
    bridge.__exit__(exc_type=None, exc_value=None, traceback=None)
    with pytest.raises(cdcx.CdcxError, match="Cloud SQL bridge is closed"):
        _ = bridge.port
    bridge.close()
