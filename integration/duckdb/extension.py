"""Open DuckDB connections with the `adbc` community extension loaded."""

from __future__ import annotations

import duckdb


def connect(**config: str | bool | int | float | list[str]) -> duckdb.DuckDBPyConnection:
    """Return an in-memory DuckDB connection with the extension loaded, downloading it on first use."""
    connection = duckdb.connect(config=config)
    try:
        connection.execute("INSTALL adbc FROM community")
        connection.execute("LOAD adbc")
    except BaseException:
        connection.close()
        raise
    return connection
