"""DuckDB with its community ADBC extension, which reaches BigQuery through this checkout's driver."""

from __future__ import annotations

import itertools
import json
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path

import duckdb
import owned_datasets
import pytest
from owned_datasets import datasets  # noqa: F401


def connect() -> duckdb.DuckDBPyConnection:
    """Open an in-memory database with the extension, which the first use downloads."""
    connection = duckdb.connect()
    connection.execute("INSTALL adbc FROM community; LOAD adbc")
    return connection


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class Duck:
    """A DuckDB connection, and the ways its extension runs GoogleSQL on one connection profile."""

    def __init__(self, connection: duckdb.DuckDBPyConnection, profile: str) -> None:
        self.connection = connection
        self.profile = profile

    def sql(self, statement: str) -> list[tuple]:
        """Run DuckDB's own SQL."""
        return self.connection.execute(statement).fetchall()

    def scan(self, query: str) -> str:
        """The DuckDB table function that reads a GoogleSQL query."""
        return f"read_adbc({literal(self.profile)}, {literal(query)})"

    def query(self, query: str) -> list[tuple]:
        return self.sql(f"FROM {self.scan(query)}")

    def execute(self, statement: str) -> list[tuple]:
        return self.sql(f"CALL adbc_execute({literal(self.profile)}, {literal(statement)})")

    def attach(self) -> None:
        """Attach the project as `bq`. GoogleSQL quotes names with backticks, which is not the default."""
        self.sql(f"ATTACH {literal(self.profile)} AS bq (TYPE adbc, DELIMITER '``')")


MakeProfile = Callable[..., str]


def pytest_report_header() -> str:
    """Name the extension build, which is not pinned."""
    with closing(connect()) as connection:
        query = "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'adbc'"
        [(build,)] = connection.execute(query).fetchall()
    return f"duckdb {duckdb.__version__}, adbc extension {build}"


@pytest.fixture
def make_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> MakeProfile:
    """Write a connection profile with these database options, and return its URI."""
    monkeypatch.setenv("ADBC_PROFILE_PATH", str(tmp_path))
    names = (f"profile_{index}" for index in itertools.count())

    def make(**options: str | bool | int) -> str:
        name = next(names)
        # TOML reads these strings, booleans and integers as JSON writes them.
        lines = [f"{json.dumps(key)} = {json.dumps(value)}\n" for key, value in options.items()]
        driver = json.dumps(owned_datasets.library())
        document = f"profile_version = 1\ndriver = {driver}\n[Options]\n{''.join(lines)}"
        (tmp_path / f"{name}.toml").write_text(document, encoding="utf-8")
        return f"profile://{name}"

    return make


@pytest.fixture
def duck(datasets: None, make_profile: MakeProfile) -> Iterator[Duck]:  # noqa: F811
    """GoogleSQL resolves unqualified names in the run's first dataset."""
    uri = f"bigquery:///{owned_datasets.project()}"
    profile = make_profile(uri=uri, **{"bigquery.dataset_id": owned_datasets.PRIMARY})
    with closing(connect()) as connection:
        yield Duck(connection, profile)
