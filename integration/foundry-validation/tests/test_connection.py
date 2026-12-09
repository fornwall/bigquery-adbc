from __future__ import annotations

import secrets
from collections.abc import Iterator

import adbc_driver_manager.dbapi
import adbc_drivers_validation.tests.connection as connection_tests
import pytest
from adbc_drivers_validation import model

from . import bigquery


def pytest_generate_tests(metafunc) -> None:
    connection_tests.generate_tests([bigquery.get_quirks()], metafunc)


class TestConnection(connection_tests.TestConnection):
    @pytest.fixture
    def get_statistics_table(
        self, driver: model.DriverQuirks, conn: adbc_driver_manager.dbapi.Connection
    ) -> Iterator[tuple[str | None, str | None, str]]:
        """Write upstream's rows with a query: the approximate row count lags a bulk ingest by minutes."""
        table = f"statistics{secrets.token_hex(8)}"
        with conn.cursor() as cursor:
            cursor.execute(
                f"CREATE TABLE {driver.quote_identifier(table)} AS SELECT * FROM UNNEST("
                "[STRUCT(1 AS id, 'foo' AS name, 1.5 AS value), (2, 'bar', 2.5), (3, NULL, 3.5)])"
            )
            yield driver.features.current_catalog, driver.features.current_schema, table
            driver.try_drop_table(cursor, table_name=table)
