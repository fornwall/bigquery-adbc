"""The low-level and DB-API modules, pandas and Polars on BigQuery. Rust tests cover the driver itself."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from datetime import time as datetime_time
from decimal import Decimal
from typing import Any

import adbc_driver_manager
import owned_datasets
import pyarrow as pa
import pytest
from owned_datasets import datasets  # noqa: F401

import bigquery_adbc as driver
from bigquery_adbc import dbapi

pytestmark = pytest.mark.bigquery

# Scalar columns that pandas and Polars both represent, and the row that they return.
SCALARS = """
    42 AS value,
    NUMERIC '123.456789012' AS decimal_value,
    FROM_HEX('0001ff') AS binary_value,
    DATE '2024-02-29' AS date_value,
    TIME '23:59:58.123456' AS time_value,
    DATETIME '2024-02-29 23:59:58.123456' AS datetime_value,
    TIMESTAMP '2024-02-29 23:59:58.123456+00' AS timestamp_value
"""
SCALAR_ROW = {
    "value": 42,
    "decimal_value": Decimal("123.456789012"),
    "binary_value": b"\x00\x01\xff",
    "date_value": date(2024, 2, 29),
    "time_value": datetime_time(23, 59, 58, 123456),
    "datetime_value": datetime.fromisoformat("2024-02-29 23:59:58.123456"),
    "timestamp_value": datetime(2024, 2, 29, 23, 59, 58, 123456, UTC),
}


def _connect(**options: Any) -> dbapi.Connection:
    uri = f"bigquery:///{owned_datasets.project()}"
    database = {**owned_datasets.backend_options(), driver.DatabaseOptions.DATASET_ID: owned_datasets.PRIMARY}
    return dbapi.connect(uri, database, **options)


@pytest.fixture
def connection(datasets: None) -> Iterator[dbapi.Connection]:  # noqa: F811
    with _connect(autocommit=True) as connection:
        yield connection


@pytest.fixture
def cursor(connection: dbapi.Connection) -> Iterator[dbapi.Cursor]:
    with connection.cursor() as cursor:
        yield cursor


def test_low_level_query() -> None:
    with (
        driver.connect(f"bigquery:///{owned_datasets.project()}", owned_datasets.backend_options()) as database,
        adbc_driver_manager.AdbcConnection(database) as connection,
        adbc_driver_manager.AdbcStatement(connection) as statement,
    ):
        statement.set_sql_query("SELECT 1 AS answer")
        stream, rows = statement.execute_query()
        assert pa.RecordBatchReader.from_stream(stream).read_all().to_pylist() == [{"answer": 1}]
        assert rows == 1


def test_description_type_codes_match_pep249_type_objects(cursor: dbapi.Cursor) -> None:
    columns = {
        "string": ("'a'", dbapi.STRING),
        "json": ("JSON '{}'", dbapi.STRING),
        "geography": ("ST_GEOGPOINT(1, 2)", dbapi.STRING),
        "bytes": ("b'a'", dbapi.BINARY),
        "int64": ("1", dbapi.NUMBER),
        "float64": ("1.5", dbapi.NUMBER),
        "numeric": ("NUMERIC '1.5'", dbapi.NUMBER),
        "bignumeric": ("BIGNUMERIC '1.5'", dbapi.NUMBER),
        "date": ("DATE '2026-01-02'", dbapi.DATETIME),
        "time": ("TIME '03:04:05'", dbapi.DATETIME),
        "datetime": ("DATETIME '2026-01-02 03:04:05'", dbapi.DATETIME),
        "timestamp": ("TIMESTAMP '2026-01-02 03:04:05+00'", dbapi.DATETIME),
    }
    cursor.execute("SELECT " + ", ".join(f"{sql} AS {name}" for name, (sql, _) in columns.items()))
    type_codes = {name: type_code for name, type_code, *_ in cursor.description}
    assert [name for name, (_, type_object) in columns.items() if type_codes[name] != type_object] == []


def test_rowcount_and_executemany(cursor: dbapi.Cursor) -> None:
    # DDL reports no count.
    cursor.execute("CREATE TABLE counted (value INT64)")
    assert cursor.rowcount == -1
    cursor.executemany("INSERT INTO counted VALUES (?)", [(3,), (1,), (2,)])
    assert cursor.rowcount == 3
    cursor.execute("UPDATE counted SET value = value + 10 WHERE value = 1")
    assert cursor.rowcount == 1
    cursor.execute("SELECT value FROM counted ORDER BY value")
    assert cursor.rowcount == 3
    assert cursor.fetchone() == (2,)
    assert cursor.fetchall() == [(3,), (11,)]


def test_scripts_return_the_result_of_their_last_statement(cursor: dbapi.Cursor) -> None:
    cursor.execute("SELECT 1 AS first_value; SELECT 'foobar' AS second_value")
    assert cursor.rowcount == 1
    assert cursor.fetch_arrow_table().to_pylist() == [{"second_value": "foobar"}]

    # A last statement without a result discards the earlier SELECT's.
    cursor.execute("CREATE TEMP TABLE staging AS SELECT 1 AS id; SELECT * FROM staging; DROP TABLE staging;")
    assert not cursor.description
    assert cursor.rowcount == -1
    assert cursor.fetch_arrow_table().num_rows == 0


def test_arrow_fetching_and_parameter_binding(cursor: dbapi.Cursor) -> None:
    cursor.execute("SELECT 'batch' AS kind")
    assert cursor.fetch_record_batch().read_next_batch().to_pylist() == [{"kind": "batch"}]
    cursor.execute("SELECT ? * 2 AS doubled", pa.record_batch([pa.array([7, 8])], names=[""]))
    assert cursor.fetch_arrow_table().column("doubled").to_pylist() == [14, 16]
    cursor.execute("SELECT @number AS number, @text AS text", {"number": 42, "text": "named"})
    assert cursor.fetchone() == (42, "named")


def test_bulk_ingest(cursor: dbapi.Cursor) -> None:
    data = pa.table({"id": [1, 2, 3], "name": ["one", "two", None]})
    options = {"catalog_name": owned_datasets.project(), "db_schema_name": owned_datasets.PRIMARY}
    assert cursor.adbc_ingest("ingested", data, mode="create", **options) == 3
    cursor.execute("SELECT id, name FROM ingested ORDER BY id")
    assert cursor.fetch_arrow_table().to_pylist() == data.to_pylist()


def test_commit_and_rollback(datasets: None) -> None:  # noqa: F811
    connection = _connect()
    try:
        with connection.cursor() as cursor:
            cursor.executemany("CREATE TEMP TABLE transaction_values (value INT64)", None)
            connection.commit()

            cursor.executemany("INSERT transaction_values VALUES (42)", None)
            connection.rollback()
            cursor.execute("SELECT COUNT(*) FROM transaction_values")
            assert cursor.fetchone() == (0,)

            cursor.executemany("INSERT transaction_values VALUES (7)", None)
            connection.commit()
            cursor.execute("SELECT value FROM transaction_values")
            assert cursor.fetchone() == (7,)
    finally:
        connection.adbc_connection.set_autocommit(True)
        connection.close()


def test_pandas_read_sql(connection: dbapi.Connection, cursor: dbapi.Cursor) -> None:
    import pandas

    frame = pandas.read_sql(
        f"""SELECT {SCALARS}, BIGNUMERIC '1.00000000000000000000000000000000000001' AS big_decimal_value,
            CAST(NULL AS STRING) AS optional_text""",
        connection,
        dtype_backend="pyarrow",
    )
    assert pandas.isna(frame.at[0, "optional_text"])
    assert frame.drop(columns="optional_text").iloc[0].to_dict() == {
        **SCALAR_ROW,
        "big_decimal_value": Decimal("1.00000000000000000000000000000000000001"),
    }
    assert {name: dtype.pyarrow_dtype for name, dtype in frame.dtypes.items()} == {
        "value": pa.int64(),
        "decimal_value": pa.decimal128(38, 9),
        "binary_value": pa.binary(),
        "date_value": pa.date32(),
        "time_value": pa.time64("us"),
        "datetime_value": pa.timestamp("us"),
        "timestamp_value": pa.timestamp("us", "UTC"),
        "big_decimal_value": pa.decimal256(76, 38),
        "optional_text": pa.string(),
    }

    cursor.execute("SELECT 1 AS value")
    assert cursor.fetch_df().to_dict(orient="records") == [{"value": 1}]


def test_pandas_to_sql(connection: dbapi.Connection, cursor: dbapi.Cursor) -> None:
    import pandas

    frame = pandas.DataFrame(
        {
            "id": pandas.array([2, 1, 3], dtype="int64[pyarrow]"),
            "name": pandas.array(["two", "one", None], dtype="string[pyarrow]"),
            "exact": pandas.array([Decimal("2.5"), Decimal("1.25"), None], pandas.ArrowDtype(pa.decimal128(38, 9))),
            "payload": pandas.array([b"\x02", b"\x01", None], pandas.ArrowDtype(pa.binary())),
        }
    )

    def to_sql(rows: pandas.DataFrame, if_exists: str) -> int | None:
        return rows.to_sql("pandas_values", connection, schema=owned_datasets.PRIMARY, if_exists=if_exists, index=False)

    # An empty frame creates the table from its schema.
    assert to_sql(frame.iloc[:0], "fail") == 0
    with pytest.raises(ValueError, match="Table 'pandas_values' already"):
        to_sql(frame, "fail")
    assert to_sql(frame, "append") == 3

    cursor.execute("SELECT id, name, exact, payload FROM pandas_values ORDER BY id")
    assert cursor.fetchall() == [
        (1, "one", Decimal("1.25"), b"\x01"),
        (2, "two", Decimal("2.5"), b"\x02"),
        (3, None, None, None),
    ]


def test_polars_read_database(connection: dbapi.Connection) -> None:
    import polars

    frame = polars.read_database(
        f"""SELECT {SCALARS}, @parameter AS parameter, ['alpha', 'beta'] AS tags,
            STRUCT(TRUE AS enabled, 3 AS count) AS metadata""",
        connection,
        execute_options={"parameters": {"parameter": 7}},
    )
    nested = {"parameter": 7, "tags": ["alpha", "beta"], "metadata": {"enabled": True, "count": 3}}
    assert frame.to_dicts() == [SCALAR_ROW | nested]
    assert frame.schema == {
        "value": polars.Int64,
        "decimal_value": polars.Decimal(38, 9),
        "binary_value": polars.Binary,
        "date_value": polars.Date,
        "time_value": polars.Time,
        "datetime_value": polars.Datetime("us"),
        "timestamp_value": polars.Datetime("us", "UTC"),
        "parameter": polars.Int64,
        "tags": polars.List(polars.String),
        "metadata": polars.Struct({"enabled": polars.Boolean, "count": polars.Int64}),
    }

    sql = "SELECT value FROM UNNEST(GENERATE_ARRAY(0, 256)) AS value ORDER BY value"
    batches = polars.read_database(sql, connection, iter_batches=True, batch_size=4)
    assert polars.concat(batches).get_column("value").to_list() == list(range(257))


def test_polars_write_database(connection: dbapi.Connection, cursor: dbapi.Cursor) -> None:
    import polars

    frame = polars.DataFrame({"id": [2, 1, 3], "name": ["two", "one", None]})
    table = f"{owned_datasets.project()}.{owned_datasets.PRIMARY}.polars_values"

    def write(rows: polars.DataFrame, mode: str) -> int:
        return rows.write_database(table, connection, if_table_exists=mode, engine="adbc")

    # Appending creates a missing table.
    assert write(frame.head(1), "append") == 1
    assert write(frame.tail(2), "append") == 2
    with pytest.raises(adbc_driver_manager.Error) as error:
        write(frame, "fail")
    assert error.value.status_code == adbc_driver_manager.AdbcStatusCode.ALREADY_EXISTS
    cursor.execute("SELECT id, name FROM polars_values ORDER BY id")
    assert cursor.fetchall() == [(1, "one"), (2, "two"), (3, None)]

    assert write(polars.DataFrame(schema={"replacement": polars.Binary}), "replace") == 0
    cursor.execute("SELECT replacement FROM polars_values")
    assert cursor.fetchall() == []
