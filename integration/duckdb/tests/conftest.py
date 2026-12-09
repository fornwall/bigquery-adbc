"""Fixtures wiring DuckDB, the `adbc` extension, and this checkout's driver.

Profiles go into one session-scoped directory on `ADBC_PROFILE_PATH`, so a test needing a driver
option writes another profile.
"""

from __future__ import annotations

import itertools
import os
import re
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from typing import NamedTuple

import duckdb
import owned_datasets
import pytest
from owned_datasets import datasets  # noqa: F401

import extension
import profiles
import sql
from sql import Session

ATTACHED_CATALOG = "bq"

MakeProfile = Callable[..., str]


class Table(NamedTuple):
    """A BigQuery table name, quoted as a GoogleSQL `path` or as an `attached` DuckDB name."""

    project: str
    dataset: str
    name: str

    @property
    def path(self) -> str:
        return sql.qualified(self.project, self.dataset, self.name)

    @property
    def attached(self) -> str:
        return sql.attached(ATTACHED_CATALOG, self.dataset, self.name)


NewTable = Callable[[str], Table]

_UNSAFE_NAME = re.compile(r"[^a-z0-9_]+")
_counter = itertools.count()


def pytest_report_header() -> str:
    """Name the extension build, which is not pinned. The first run downloads it here."""
    with closing(extension.connect()) as connection:
        [(build,)] = connection.execute(
            "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'adbc'"
        ).fetchall()
    return f"duckdb {duckdb.__version__}, adbc extension {build}"


@pytest.fixture(scope="session")
def project() -> str:
    return owned_datasets.project()


@pytest.fixture(scope="session")
def dataset(datasets: None) -> str:  # noqa: F811
    return owned_datasets.PRIMARY


@pytest.fixture(scope="session")
def secondary_dataset(datasets: None) -> str:  # noqa: F811
    """For anything that must cross a schema boundary."""
    return owned_datasets.SECONDARY


@pytest.fixture(scope="session")
def driver_library() -> str:
    """The extension loads the driver by absolute path."""
    return owned_datasets.library()


@pytest.fixture(scope="session")
def profile_directory(tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("adbc-profiles")
    os.environ["ADBC_PROFILE_PATH"] = str(directory)
    return directory


@pytest.fixture(scope="session")
def make_profile(profile_directory: Path, driver_library: str, project: str, dataset: str) -> MakeProfile:
    """Write a profile for the run's project and dataset; an option passed as `None` drops a default."""

    def make(name_hint: str, /, **options: profiles.ProfileOption | None) -> str:
        name = f"{_UNSAFE_NAME.sub('_', name_hint.lower())}_{next(_counter)}"
        resolved = {"uri": f"bigquery:///{project}", "bigquery.dataset_id": dataset, **options}
        return profiles.write_profile(
            profile_directory,
            name,
            driver=driver_library,
            options={key: value for key, value in resolved.items() if value is not None},
        )

    return make


@pytest.fixture(scope="session")
def profile(make_profile: MakeProfile) -> str:
    return make_profile("default")


@pytest.fixture
def duck() -> Iterator[duckdb.DuckDBPyConnection]:
    """One per test: cached catalog entries and `SET` values last as long as the connection."""
    with closing(extension.connect()) as connection:
        yield connection


@pytest.fixture
def session(duck: duckdb.DuckDBPyConnection, profile: str) -> Session:
    return Session(duck, profile)


@pytest.fixture(scope="session")
def bigquery(profile: str) -> Iterator[Session]:
    """A session-scoped client for building test fixtures."""
    with closing(extension.connect()) as connection:
        yield Session(connection, profile)


@pytest.fixture
def attached(duck: duckdb.DuckDBPyConnection, profile: str) -> duckdb.DuckDBPyConnection:
    duck.execute(sql.attach(profile, ATTACHED_CATALOG))
    return duck


@pytest.fixture
def name(request: pytest.FixtureRequest) -> Callable[[str], str]:
    """Return a factory for unique BigQuery object names that embed the creating test."""
    stem = _UNSAFE_NAME.sub("_", request.node.name.lower()).strip("_")
    return lambda suffix="t": f"{stem}_{suffix}_{next(_counter)}"


@pytest.fixture
def new_table(name: Callable[[str], str], project: str, dataset: str) -> NewTable:
    """Return a factory for uniquely named tables in the run's primary dataset."""
    return lambda suffix: Table(project, dataset, name(suffix))
