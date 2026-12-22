from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import Mock, call

import pyarrow
import pytest

import bigquery_adbc as driver
from bigquery_adbc import ConnectionOptions, dbapi


def test_import_defers_distribution_metadata_until_version_is_read() -> None:
    # importlib.metadata costs more to import than the rest of the package.
    script = (
        "import sys, bigquery_adbc as driver\n"
        "assert 'importlib.metadata' not in sys.modules\n"
        "assert driver.__version__ and driver.__version__ == vars(driver)['__version__']\n"
        "assert not hasattr(driver, 'missing')\n"
    )
    subprocess.run([sys.executable, "-c", script], check=True)


def test_driver_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    bundled, override = tmp_path / "bundled.so", tmp_path / "override.so"
    monkeypatch.setattr(driver, "_BUNDLED_LIBRARY", bundled)

    monkeypatch.delenv("BIGQUERY_ADBC_LIBRARY", raising=False)
    with pytest.raises(FileNotFoundError, match="Install a wheel"):
        driver.driver_path()
    bundled.touch()
    assert driver.driver_path() == str(bundled)

    monkeypatch.setenv("BIGQUERY_ADBC_LIBRARY", override.name)
    with pytest.raises(FileNotFoundError, match=re.escape(f"BIGQUERY_ADBC_LIBRARY is not a file: {override}")):
        driver.driver_path()
    override.touch()
    assert driver.driver_path() == str(override)


@pytest.fixture
def manager(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Stands in for the driver manager, and records what it is asked to open and close."""
    manager = Mock()
    for name in ("AdbcDatabase", "AdbcConnection"):
        handle = getattr(manager, name).return_value
        handle.__enter__ = lambda self: self
        handle.__exit__ = lambda self, *_: self.close()
        handle.close.return_value = None
        monkeypatch.setattr(driver.adbc_driver_manager, name, getattr(manager, name))
    monkeypatch.setattr(dbapi, "Connection", manager.Connection)
    monkeypatch.setattr(driver, "driver_path", lambda: "/absolute/driver.so")
    return manager


@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        ({}, {}),
        (
            {"uri": "bigquery:///data", "db_kwargs": {"bigquery.project_id": "billing"}},
            {"uri": "bigquery:///data", "bigquery.project_id": "billing"},
        ),
        (
            {"project": "my-project", "dataset": "my_dataset", "location": "EU", "credentials_file": Path("key.json")},
            {
                "bigquery.project_id": "my-project",
                "bigquery.dataset_id": "my_dataset",
                "bigquery.location": "EU",
                "bigquery.auth_type": "json_credential_file",
                "bigquery.auth.credentials": Path("key.json"),
            },
        ),
    ],
    ids=["nothing", "uri-and-options", "keywords"],
)
@pytest.mark.parametrize("connect", [driver.connect, dbapi.connect])
def test_connect_sets_database_options(
    manager: Mock, connect: Any, arguments: dict[str, Any], expected: dict[str, object]
) -> None:
    connect(**arguments)
    manager.AdbcDatabase.assert_called_once_with(
        driver="/absolute/driver.so", entrypoint="AdbcDriverBigqueryInit", **expected
    )


@pytest.mark.parametrize(
    ("arguments", "db_kwargs", "conflict"),
    [
        ({"uri": "secret"}, {"uri": "secret"}, "uri and db_kwargs['uri']"),
        ({"uri": "secret", "project": "secret"}, {}, "project and uri"),
        ({"dataset": "secret"}, {"uri": "secret"}, "dataset and db_kwargs['uri']"),
        ({"project": "secret"}, {"bigquery.project_id": "secret"}, "project and db_kwargs['bigquery.project_id']"),
        (
            {"location": "secret"},
            {"ADBC.BigQuery.SQL.Location": "secret"},
            "location and db_kwargs['ADBC.BigQuery.SQL.Location']",
        ),
        (
            {"credentials_file": "secret"},
            {driver.DatabaseOptions.AUTHENTICATION_TYPE: "secret"},
            "credentials_file and db_kwargs['bigquery.auth_type']",
        ),
    ],
)
def test_connect_rejects_a_setting_given_twice(
    arguments: dict[str, Any], db_kwargs: dict[str, str], conflict: str
) -> None:
    with pytest.raises(ValueError, match=re.escape(conflict)) as caught:
        driver.connect(**arguments, db_kwargs=db_kwargs)
    assert "secret" not in str(caught.value)


def test_dbapi_connect_passes_its_options_on(manager: Mock) -> None:
    # Pyrefly checks this file, so these calls also show that enum-keyed mappings are accepted:
    # the key type of a Mapping is invariant.
    db_options = {driver.DatabaseOptions.AUTHENTICATION_TYPE: driver.AuthenticationType.ANONYMOUS}
    conn_options = {ConnectionOptions.CURRENT_DB_SCHEMA: "dataset"}
    backend = Mock()

    connection = dbapi.connect(db_kwargs=db_options, conn_kwargs=conn_options, autocommit=True, backend=backend)

    assert connection is manager.Connection.return_value
    database, handle = manager.AdbcDatabase.return_value, manager.AdbcConnection.return_value
    assert manager.mock_calls == [
        call.AdbcDatabase(driver="/absolute/driver.so", entrypoint=driver.ENTRYPOINT, **db_options),
        call.AdbcConnection(database, **conn_options),
        call.Connection(database, handle, conn_kwargs=conn_options, autocommit=True, backend=backend),
    ]


@pytest.mark.parametrize(
    ("failing", "closed"),
    [
        ("AdbcConnection", ["AdbcDatabase().close"]),
        ("Connection", ["AdbcConnection().close", "AdbcDatabase().close"]),
    ],
)
def test_dbapi_connect_closes_its_handles_on_failure(manager: Mock, failing: str, closed: list[str]) -> None:
    getattr(manager, failing).side_effect = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        dbapi.connect("bigquery:///project")
    assert [name for name, _, _ in manager.mock_calls if name.endswith("close")] == closed


def test_dbapi_connect_rejects_autocommit_in_conn_kwargs() -> None:
    with pytest.raises(ValueError, match=re.escape("adbc.connection.autocommit")):
        dbapi.connect("bigquery:///project", conn_kwargs={ConnectionOptions.AUTOCOMMIT: "false"}, autocommit=True)


@pytest.mark.parametrize(
    ("arrow_type", "type_object", "equal"),
    [
        (pyarrow.large_string(), dbapi.STRING, True),
        (pyarrow.json_(), dbapi.STRING, True),
        (pyarrow.binary(), dbapi.STRING, False),
        (pyarrow.int64(), dbapi.NUMBER, True),
        (pyarrow.decimal128(9, 2), dbapi.NUMBER, True),
        (pyarrow.decimal256(76, 38), dbapi.NUMBER, True),
        (pyarrow.json_(), dbapi.NUMBER, False),
        (pyarrow.binary(), dbapi.BINARY, True),
        (pyarrow.string(), dbapi.BINARY, False),
        (pyarrow.timestamp("us"), dbapi.DATETIME, True),
        (pyarrow.int64(), dbapi.DATETIME, False),
    ],
)
def test_type_objects_support_both_comparison_operators(
    arrow_type: pyarrow.DataType, type_object: object, equal: bool
) -> None:
    # The manager's type objects answer `!=` with True for every Arrow type.
    assert (arrow_type == type_object) is (type_object == arrow_type) is equal
    assert (arrow_type != type_object) is (type_object != arrow_type) is not equal


def test_binary_returns_independent_bytes() -> None:
    source = bytearray(b"\x00\xff")
    # PEP 249 defines Binary(string); `bytes("abc")` would raise TypeError.
    results = [dbapi.Binary(value) for value in ("smörgås", b"\x00\xff", source, memoryview(source))]
    source[0] = 1
    assert results == ["smörgås".encode(), *[b"\x00\xff"] * 3]
