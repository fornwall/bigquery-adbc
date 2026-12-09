"""The DB-API 2.0 (PEP 249) interface to BigQuery.

Connections and cursors are those of :mod:`adbc_driver_manager.dbapi`, which add methods such as
``fetch_arrow_table`` and ``adbc_ingest`` to the standard ones. This module requires PyArrow.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

try:
    # Match the driver manager's PyArrow availability check.
    import pyarrow.dataset
except ImportError as _error:
    raise ImportError(
        "bigquery_adbc.dbapi requires PyArrow. Install it with: "
        "pip install 'bigquery-adbc[dbapi]'. The low-level "
        "bigquery_adbc.connect() API works without PyArrow."
    ) from _error

import adbc_driver_manager
import pyarrow as _pyarrow
from adbc_driver_manager import dbapi as _dbapi

from . import ConnectionOptions, DatabaseOptions, _OptionValue
from . import connect as _driver_connect

if TYPE_CHECKING:
    # The manager's Connection declares its backend parameter with this private type.
    from adbc_driver_manager._dbapi_backend import DbapiBackend


class _TypeSet(type(_dbapi.STRING)):
    """A PEP 249 type object that compares an Arrow extension type by its storage type.

    BigQuery JSON columns are ``arrow.json`` strings, so they compare equal to ``STRING``.
    The manager's type objects inherit ``frozenset.__ne__``, which makes ``!=`` true
    for every Arrow type.
    """

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _pyarrow.BaseExtensionType):
            other = other.storage_type
        return super().__eq__(other)

    def __ne__(self, other: object) -> bool:
        return not self.__eq__(other)


# PEP 249 globals and exception hierarchy.
apilevel = _dbapi.apilevel
threadsafety = _dbapi.threadsafety
paramstyle = _dbapi.paramstyle

Warning = _dbapi.Warning
Error = _dbapi.Error
InterfaceError = _dbapi.InterfaceError
DatabaseError = _dbapi.DatabaseError
DataError = _dbapi.DataError
OperationalError = _dbapi.OperationalError
IntegrityError = _dbapi.IntegrityError
InternalError = _dbapi.InternalError
ProgrammingError = _dbapi.ProgrammingError
NotSupportedError = _dbapi.NotSupportedError

# PEP 249 constructors and type objects.
Date = _dbapi.Date
Time = _dbapi.Time
Timestamp = _dbapi.Timestamp
DateFromTicks = _dbapi.DateFromTicks
TimeFromTicks = _dbapi.TimeFromTicks
TimestampFromTicks = _dbapi.TimestampFromTicks
STRING = _TypeSet(_dbapi.STRING)
BINARY = _TypeSet(_dbapi.BINARY)
# Include NUMERIC and BIGNUMERIC in PEP 249 numeric-column comparisons.
# Arrow's decimal type ids are independent of precision and scale.
NUMBER = _TypeSet(_dbapi.NUMBER | {_pyarrow.decimal128(38, 9).id, _pyarrow.decimal256(76, 38).id})
DATETIME = _TypeSet(_dbapi.DATETIME)
ROWID = _TypeSet(_dbapi.ROWID)


def Binary(value: str | bytes | bytearray | memoryview) -> bytes:
    """Return ``value`` as bytes to bind as a parameter. A string is encoded as UTF-8."""

    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)


Connection = _dbapi.Connection
Cursor = _dbapi.Cursor


def connect(
    uri: str | None = None,
    db_kwargs: Mapping[str, _OptionValue] | Mapping[DatabaseOptions, _OptionValue] | None = None,
    # The manager's Connection declares string connection options.
    conn_kwargs: Mapping[str, str] | Mapping[ConnectionOptions, str] | None = None,
    *,
    project: str | None = None,
    dataset: str | None = None,
    location: str | None = None,
    credentials_file: str | Path | None = None,
    autocommit: bool = False,
    backend: DbapiBackend | None = None,
) -> Connection:
    """Connect to BigQuery.

    ::

        with dbapi.connect(project="my-project", autocommit=True) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1 AS n")
                print(cursor.fetchone())

    Leaving the ``with`` block closes the connection, which rolls back an open transaction.

    :param project: The project that runs and pays for jobs.
    :param dataset: The dataset unqualified table names resolve in.
    :param location: The location queries and transactions run in, such as ``US`` or
        ``europe-west1``. By default BigQuery infers a query's location from the datasets it reads.
    :param credentials_file: The path of a JSON credential file, such as a service account key. By
        default the driver uses Application Default Credentials.
    :param uri: A connection URI, such as ``bigquery:///my-project?DatasetId=my_dataset``, instead of
        the parameters above.
    :param db_kwargs: Other options of the database, by :class:`~bigquery_adbc.DatabaseOptions` key.
        They override the URI. Setting an option both here and by a parameter above raises
        :exc:`ValueError`.
    :param conn_kwargs: Options of the connection, by :class:`~bigquery_adbc.ConnectionOptions` key.
    :param autocommit: Whether each statement commits on its own. By default, as PEP 249 requires,
        statements join a transaction that lasts until ``commit()`` or ``rollback()``.
    :param backend: How results become Python objects; see
        :class:`adbc_driver_manager.dbapi.Connection`. The default uses PyArrow.
    """

    connection_options: dict[str, str] = dict(conn_kwargs.items()) if conn_kwargs else {}
    if ConnectionOptions.AUTOCOMMIT in connection_options:
        raise ValueError(
            f"conn_kwargs must not set {ConnectionOptions.AUTOCOMMIT.value!r}; pass autocommit= to connect() instead"
        )

    db = None
    conn = None
    try:
        db = _driver_connect(
            uri,
            db_kwargs,
            project=project,
            dataset=dataset,
            location=location,
            credentials_file=credentials_file,
        )
        conn = adbc_driver_manager.AdbcConnection(db, **connection_options)
        return Connection(
            db,
            conn,
            conn_kwargs=connection_options,
            autocommit=autocommit,
            backend=backend,
        )
    except BaseException:
        # Close every handle opened so far, and re-raise the original failure
        # (including KeyboardInterrupt) even if a close fails.
        for resource in (conn, db):
            if resource is not None:
                with suppress(BaseException):
                    resource.close()
        raise


__all__ = [
    "BINARY",
    "DATETIME",
    "NUMBER",
    "ROWID",
    "STRING",
    "Binary",
    "Connection",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Date",
    "DateFromTicks",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Time",
    "TimeFromTicks",
    "Timestamp",
    "TimestampFromTicks",
    "Warning",
    "apilevel",
    "connect",
    "paramstyle",
    "threadsafety",
]
