"""Google BigQuery for Python, exchanging data as Apache Arrow.

Most programs want :mod:`bigquery_adbc.dbapi`, the DB-API 2.0 interface. :func:`connect` in this
module opens the Arrow Database Connectivity (ADBC) handles beneath it, which do not need PyArrow.
The enums name the options both accept.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from pathlib import Path

import adbc_driver_manager

from ._options import (
    AuthenticationType,
    ConnectionOptions,
    CreateDisposition,
    CredentialsType,
    DatabaseOptions,
    ParameterMode,
    QueryPriority,
    StatementOptions,
    WriteDisposition,
)

ENTRYPOINT = "AdbcDriverBigqueryInit"

_DISTRIBUTION_NAME = "bigquery-adbc"
_LIBRARY_ENV = "BIGQUERY_ADBC_LIBRARY"
_LIBRARY_NAMES = {"darwin": "libadbc_driver_bigquery.dylib", "win32": "adbc_driver_bigquery.dll"}
_BUNDLED_LIBRARY = Path(__file__).resolve().parent / _LIBRARY_NAMES.get(sys.platform, "libadbc_driver_bigquery.so")
# The option values adbc_driver_manager accepts: a bool becomes "true" or "false", an int,
# float or bytes value sets a typed option, and a path is passed as its string.
_OptionValue = str | bytes | int | float | Path
# The options each keyword of connect() sets, in every spelling the driver accepts.
_KEYWORD_OPTIONS = {
    "project": ("bigquery.project_id", "adbc.bigquery.sql.project_id"),
    "dataset": ("bigquery.dataset_id", "adbc.bigquery.sql.dataset_id"),
    "location": ("bigquery.location", "adbc.bigquery.sql.location"),
    "credentials_file": (
        "bigquery.auth.credentials",
        "adbc.bigquery.sql.auth_credentials",
        "bigquery.auth_type",
        "adbc.bigquery.sql.auth_type",
    ),
}


def __getattr__(name: str) -> str:
    # importlib.metadata and its email parser cost as much to import as the rest of this package,
    # so __version__ is read on first use.
    if name != "__version__":
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    import importlib.metadata

    try:
        version = importlib.metadata.version(_DISTRIBUTION_NAME)
    except importlib.metadata.PackageNotFoundError:
        # Only an uninstalled source tree lacks distribution metadata.
        version = "0.0.0+unknown"
    globals()["__version__"] = version
    return version


def driver_path() -> str:
    """Return the absolute path of the driver's shared library, to load it with another ADBC client.

    This is the library in the package, unless the environment variable ``BIGQUERY_ADBC_LIBRARY``
    names another build.
    """

    override = os.environ.get(_LIBRARY_ENV)
    if override:
        path = Path(override).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"{_LIBRARY_ENV} is not a file: {path}")
        return str(path)
    if not _BUNDLED_LIBRARY.is_file():
        raise FileNotFoundError(
            f"The BigQuery driver library is missing: {_BUNDLED_LIBRARY}. Install a wheel, or set "
            f"{_LIBRARY_ENV} to the path of a library you built."
        )
    return str(_BUNDLED_LIBRARY)


def connect(
    uri: str | None = None,
    # Mapping keys are invariant, so enum-keyed mappings need their own member.
    db_kwargs: Mapping[str, _OptionValue] | Mapping[DatabaseOptions, _OptionValue] | None = None,
    *,
    project: str | None = None,
    dataset: str | None = None,
    location: str | None = None,
    credentials_file: str | Path | None = None,
) -> adbc_driver_manager.AdbcDatabase:
    """Open a low-level ADBC database, for use with :mod:`adbc_driver_manager`.

    ::

        database = bigquery_adbc.connect(project="my-project")

    The parameters are those of :func:`bigquery_adbc.dbapi.connect`.

    Credentials that are incomplete, or that the authentication type does not
    use, are reported when a connection is opened on the database.
    """

    options: dict[str, _OptionValue] = dict(db_kwargs.items()) if db_kwargs else {}
    # Where each option comes from. The driver ignores the case of its own option names, but not of uri.
    sources = {key.lower(): f"db_kwargs['{key}']" for key in options}
    if uri is not None:
        if "uri" in sources:
            raise ValueError(f"uri and {sources['uri']} cannot both be set")
        sources["uri"] = "uri"
        options[DatabaseOptions.URI] = uri

    keywords = {"project": project, "dataset": dataset, "location": location, "credentials_file": credentials_file}
    for keyword, value in keywords.items():
        if value is None:
            continue
        # A URI has its own project, credentials, dataset and location.
        for option in ("uri", *_KEYWORD_OPTIONS[keyword]):
            if option in sources:
                raise ValueError(f"{keyword} and {sources[option]} cannot both be set")
        options[_KEYWORD_OPTIONS[keyword][0]] = value
    if credentials_file is not None:
        options[DatabaseOptions.AUTHENTICATION_TYPE] = AuthenticationType.JSON_CREDENTIAL_FILE
    return adbc_driver_manager.AdbcDatabase(driver=driver_path(), entrypoint=ENTRYPOINT, **options)


__all__ = [
    "ENTRYPOINT",
    "AuthenticationType",
    "ConnectionOptions",
    "CreateDisposition",
    "CredentialsType",
    "DatabaseOptions",
    "ParameterMode",
    "QueryPriority",
    "StatementOptions",
    "WriteDisposition",
    "__version__",
    "connect",
    "driver_path",
]
