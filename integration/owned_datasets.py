"""The BigQuery datasets of one pytest run, shared by the Python, DuckDB and Driver Foundry suites."""

from __future__ import annotations

import os
import secrets
import signal
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import adbc_driver_manager.dbapi
import pytest
from adbc_driver_manager import AdbcConnection, AdbcDatabase, AdbcStatement

PRIMARY = f"bigquery_adbc_client_{datetime.now(UTC):%Y%m%d_%H%M%S}_{secrets.token_hex(4)}"
SECONDARY = f"{PRIMARY}_secondary"


def project() -> str:
    return os.environ["BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT"]


def library() -> str:
    """The driver that scripts/run-client-tests.sh built."""
    return os.environ["BIGQUERY_ADBC_LIBRARY"]


def backend_options() -> dict[str, str]:
    """Nothing for real BigQuery, or the options that reach the emulator the environment names."""
    rest = os.environ.get("ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT")
    storage = os.environ.get("ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT")
    if not rest and not storage:
        return {}
    # With only one endpoint, the rest of the traffic would go to Google.
    if not rest or not storage:
        raise RuntimeError("set both ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT and ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT")
    return {
        "bigquery.auth_type": "anonymous",
        "bigquery.endpoint": rest,
        "bigquery.storage_endpoint": storage,
        "bigquery.gcs_endpoint": rest,
        "bigquery.dataproc_endpoint": rest,
        "bigquery.vertex_endpoint": rest,
    }


def _execute(sql: str) -> None:
    # Unlike the driver manager's DB-API layer, these classes leave signals alone.
    with (
        AdbcDatabase(driver=library(), uri=f"bigquery:///{project()}", **backend_options()) as database,
        AdbcConnection(database) as connection,
        AdbcStatement(connection) as statement,
    ):
        statement.set_sql_query(sql)
        statement.execute_update()


@contextmanager
def _owned(dataset: str) -> Iterator[None]:
    path = f"`{project()}.{dataset}`"
    # A CREATE that fails on the client can still land in BigQuery, so drop the dataset either way.
    try:
        # If the process is killed, its tables expire.
        _execute(f"CREATE SCHEMA {path} OPTIONS (location = 'US', default_table_expiration_days = 1)")
        yield
    finally:
        _execute(f"DROP SCHEMA IF EXISTS {path} CASCADE")


@pytest.fixture(scope="session")
def datasets(request: pytest.FixtureRequest) -> Iterator[None]:
    """Create PRIMARY and SECONDARY, and drop them when the run ends, also on Ctrl-C and SIGTERM.

    Clients report a Ctrl-C during a query as a failed query, after which pytest would go on with
    the next test, so it also has to be told to stop.
    """

    def ignore_signals() -> None:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)

    def on_signal(signum: int, _frame: object) -> None:
        # A second Ctrl-C must not end the cleanup halfway.
        ignore_signals()
        request.session.shouldstop = signal.Signals(signum).name
        raise KeyboardInterrupt

    # The DB-API layer replaces the SIGINT handler during a call, to cancel it.
    blocking_call = adbc_driver_manager.dbapi._blocking_call

    def stoppable_call(function: Callable[..., Any], args: Any, kwargs: Any, cancel: Callable[[], None]) -> Any:
        def stop_and_cancel() -> None:
            request.session.shouldstop = "SIGINT"
            cancel()

        return blocking_call(function, args, kwargs, stop_and_cancel)

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    with pytest.MonkeyPatch.context() as patch, _owned(PRIMARY), _owned(SECONDARY):
        patch.setattr(adbc_driver_manager.dbapi, "_blocking_call", stoppable_call)
        try:
            yield
        finally:
            ignore_signals()
