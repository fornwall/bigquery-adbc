from __future__ import annotations

from collections.abc import Generator

import owned_datasets
import pytest
from adbc_drivers_validation import model
from adbc_drivers_validation.tests.conftest import (  # noqa: F401
    conn,
    conn_factory,
    db_kwargs,
    manual_test,
    noci,
    pytest_addoption,
    pytest_collection_modifyitems,
)
from owned_datasets import datasets  # noqa: F401

from . import bigquery

# Upstream skips these as "not implemented". BigQuery has no CHECK or UNIQUE constraints, and bulk
# ingest cannot create its temporary tables.
_UNSUPPORTED_TESTS = {
    "test_get_objects_constraints_check",
    "test_get_objects_constraints_unique",
    "test_temporary",
    "test_temporary_get_objects",
}


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item: pytest.Function) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    """Fail a test that skips for any other reason than a limitation of BigQuery.

    The query fixtures give those reasons themselves, starting with "BigQuery".
    """
    report = yield
    if report.skipped and item.originalname not in _UNSUPPORTED_TESTS:
        _, _, reason = report.longrepr
        if not reason.removeprefix("Skipped: ").startswith("BigQuery "):
            report.outcome = "failed"
            report.longrepr = f"unexpected skip: {reason}"
    return report


@pytest.fixture(scope="session")
def driver(request: pytest.FixtureRequest) -> model.DriverQuirks:
    assert request.param == "bigquery:current"
    return bigquery.get_quirks()


@pytest.fixture(scope="session")
def driver_path(datasets: None) -> str:  # noqa: F811
    return owned_datasets.library()
