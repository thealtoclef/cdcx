"""Native Cloud SQL bridge configuration and lifecycle."""

from __future__ import annotations

import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Literal, Self, cast

import cdcx
import pytest
from cdcx import cloud_sql


def write_adc(*, monkeypatch: pytest.MonkeyPatch, directory: Path, token_uri: str) -> None:
    credentials = directory / "adc.json"
    credentials.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "test-client",
                "client_secret": "test-secret",
                "refresh_token": "unused",
                "token_uri": token_uri,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(credentials))


@pytest.fixture
def fake_adc(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    write_adc(monkeypatch=monkeypatch, directory=tmp_path, token_uri="http://127.0.0.1:1/token")


class _TokenServer:
    """Loopback OAuth token endpoint that records refresh requests and rejects them."""

    def __init__(self) -> None:
        outer = self
        self.requests: list[bytes] = []
        self.received = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                outer.requests.append(self.rfile.read(length))
                payload = b'{"error":"invalid_scope"}'
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                outer.received.set()

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def token_uri(self) -> str:
        host, port = cast(tuple[str, int], self.server.server_address)
        return f"http://{host}:{port}/token"

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object,
    ) -> None:
        del exc_type, exc_value, traceback
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def test_rejects_malformed_connection_name() -> None:
    with pytest.raises(cdcx.CdcxError, match="Invalid Cloud SQL connection name"):
        cloud_sql.CloudSqlBridge(instance="project:region", ip_type="public")


def test_rejects_unknown_ip_type() -> None:
    with pytest.raises(cdcx.CdcxError, match="Invalid Cloud SQL IP type"):
        cloud_sql.CloudSqlBridge(instance="project:region:instance", ip_type=cast(Literal["public", "private"], "psc"))


def test_refreshes_user_adc_without_requesting_scopes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    with _TokenServer() as server:
        write_adc(monkeypatch=monkeypatch, directory=tmp_path, token_uri=server.token_uri)
        with (
            cloud_sql.CloudSqlBridge(instance="test-project:us-central1:test-instance", ip_type="private") as bridge,
            socket.create_connection(("127.0.0.1", bridge.port), timeout=2),
        ):
            assert server.received.wait(timeout=5)

        assert server.requests
        assert b'"refresh_token"' in server.requests[0]
        assert b'"scope"' not in server.requests[0]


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
