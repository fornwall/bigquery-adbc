"""Tests of an installed wheel, through the C driver manager and without BigQuery."""

from __future__ import annotations

import importlib.metadata
import importlib.util
import json
import os
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import adbc_driver_manager
import pytest

import bigquery_adbc as driver

pytestmark = pytest.mark.wheel


def test_wheel_contents() -> None:
    distribution = importlib.metadata.distribution("bigquery-adbc")
    assert distribution.version == driver.__version__
    # Redistributing the driver requires its dependencies' notices.
    licenses = {"LICENSE", "NOTICE", "licenses/THIRD_PARTY_LICENSES.txt", "licenses/RUST-STD.html"}
    assert set(distribution.metadata.get_all("License-File")) == licenses
    for name in licenses:
        assert distribution.read_text(f"licenses/{name}"), name

    package = Path(driver.__file__).resolve().parent
    libraries = [path for path in package.iterdir() if path.suffix in {".so", ".dylib", ".dll"}]
    assert libraries == [Path(driver.driver_path())]


def test_library_loads_without_an_entrypoint() -> None:
    # The manager derives the entrypoint from the library's file name.
    with adbc_driver_manager.AdbcDatabase(driver=driver.driver_path(), uri="bigquery:///project") as database:
        assert database.get_option(driver.DatabaseOptions.PROJECT_ID) == "project"


def test_options_and_errors_cross_the_c_interface() -> None:
    # Cython types these keys as `str` and rejects its subclasses, so they need `.value`.
    prefetch = driver.ConnectionOptions.QUERY_PREFETCH_CONCURRENCY.value
    progress = driver.StatementOptions.PROGRESS.value
    with (
        driver.connect(
            "bigquery:///project",
            {driver.DatabaseOptions.AUTHENTICATION_TYPE: driver.AuthenticationType.ANONYMOUS},
        ) as database,
        adbc_driver_manager.AdbcConnection(database) as connection,
        adbc_driver_manager.AdbcStatement(connection) as statement,
    ):
        assert database.get_option(driver.DatabaseOptions.AUTHENTICATION_TYPE) == "anonymous"
        statement.set_options(**{prefetch: 3})
        assert statement.get_option_int(prefetch) == 3
        assert statement.get_option_float(progress) == 0.0
        with pytest.raises(adbc_driver_manager.NotSupportedError, match=r"bigquery\.invalid_option") as error:
            statement.set_options(**{"bigquery.invalid_option": "invalid"})
        assert error.value.status_code == adbc_driver_manager.AdbcStatusCode.NOT_IMPLEMENTED


class _SecondPageDenied(BaseHTTPRequestHandler):
    """BigQuery REST: a query that answers its first page and refuses the next."""

    def _reply(self, status: int, body: dict[str, object]) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        self._reply(
            200,
            {
                "jobComplete": True,
                "jobReference": {"projectId": "project", "jobId": "job", "location": "EU"},
                "schema": {"fields": [{"name": "answer", "type": "INTEGER"}]},
                "rows": [{"f": [{"v": "1"}]}],
                "totalRows": "2",
                "pageToken": "next",
            },
        )

    def do_GET(self) -> None:
        error = {"reason": "accessDenied", "message": "denied by the mock"}
        self._reply(403, {"error": {"code": 403, "message": error["message"], "errors": [error]}})

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def second_page_denied() -> Iterator[str]:
    with ThreadingHTTPServer(("127.0.0.1", 0), _SecondPageDenied) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield f"http://127.0.0.1:{server.server_port}"
        server.shutdown()


# PyArrow, which the DB-API module needs, publishes no wheel for Windows on ARM.
@pytest.mark.skipif(importlib.util.find_spec("pyarrow") is None, reason="PyArrow is not installed")
def test_mid_stream_failure_details_reach_the_caller(second_page_denied: str) -> None:
    from bigquery_adbc import dbapi

    # Only the C driver manager covers this: its AdbcErrorFromArrayStream sets the private_driver
    # that routes AdbcErrorGetDetail* back to this driver. The Rust manager never calls it.
    with (
        dbapi.connect(
            "bigquery:///project",
            db_kwargs={
                driver.DatabaseOptions.AUTHENTICATION_TYPE: driver.AuthenticationType.ANONYMOUS,
                driver.DatabaseOptions.ENDPOINT: second_page_denied,
            },
            conn_kwargs={driver.ConnectionOptions.QUERY_USE_STORAGE_API_DISABLED_CLIENT: "true"},
            autocommit=True,
        ) as connection,
        connection.cursor() as cursor,
    ):
        cursor.execute("SELECT 1")
        with pytest.raises(dbapi.ProgrammingError, match="denied by the mock") as failure:
            cursor.fetchall()

    # The manager's stubs declare str keys, but it returns bytes.
    assert {os.fsdecode(key): value for key, value in failure.value.details} == {
        "bigquery.error.reason": b"accessDenied",
        "bigquery.error.http_status": b"403",
        "bigquery.job_id": b"project:EU.job",
    }
