"""Writing to BigQuery with adbc_execute(), and by bulk ingest into an attached catalog."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, time
from decimal import Decimal

import duckdb
import owned_datasets
import pytest
from conftest import Duck

# A DuckDB value, the BigQuery type it is stored as, and the value read back in Python.
TYPES = (
    ("1::BIGINT", "INT64", 1),
    ("(-2)::TINYINT", "INT64", -2),
    ("3::UINTEGER", "INT64", 3),
    ("1.5::DOUBLE", "FLOAT64", 1.5),
    ("2.5::FLOAT", "FLOAT64", 2.5),
    ("TRUE", "BOOL", True),
    ("'héllo 🚀'", "STRING", "héllo 🚀"),
    (r"'\x00\x01\xff'::BLOB", "BYTES", b"\x00\x01\xff"),
    ("DATE '2024-02-29'", "DATE", date(2024, 2, 29)),
    ("TIME '01:02:03.456789'", "TIME", time(1, 2, 3, 456789)),
    ("TIMESTAMP '2024-06-01 12:00:00.123456'", "DATETIME", datetime.fromisoformat("2024-06-01 12:00:00.123456")),
    ("TIMESTAMPTZ '2024-06-01 12:00:00+02'", "TIMESTAMP", datetime(2024, 6, 1, 10, tzinfo=UTC)),
    ("(-1.25)::DECIMAL(10, 2)", "NUMERIC(10, 2)", Decimal("-1.25")),
    ("[10, 20]::BIGINT[]", "ARRAY<INT64>", [10, 20]),
    ("[{'b': 'x'}]", "ARRAY<STRUCT<b STRING>>", [{"b": "x"}]),
    # Without an array inside, which Storage Write refuses in a NULL struct.
    ("{'a': 1::BIGINT, 'c': {'b': 'x'}}", "STRUCT<a INT64, c STRUCT<b STRING>>", {"a": 1, "c": {"b": "x"}}),
)


def table(name: str, dataset: str = owned_datasets.PRIMARY) -> str:
    return f"bq.{dataset}.{name}"


def test_types(duck: Duck) -> None:
    columns = ", ".join(f"CASE WHEN present THEN {value} END AS c{index}" for index, (value, _, _) in enumerate(TYPES))
    duck.attach()
    duck.sql(f"CREATE TABLE {table('types')} AS SELECT {columns} FROM (VALUES (TRUE), (FALSE)) AS t(present)")
    schema = duck.query(
        "SELECT data_type FROM INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'types' ORDER BY ordinal_position"
    )
    assert schema == [(kind,) for _, kind, _ in TYPES]
    # BigQuery stores a NULL array as an empty one.
    nulls = tuple([] if kind.startswith("ARRAY") else None for _, kind, _ in TYPES)
    assert duck.query("SELECT * FROM types ORDER BY c0 IS NULL") == [tuple(value for _, _, value in TYPES), nulls]


def test_inserts_append(duck: Duck) -> None:
    duck.attach()
    duck.sql(f"CREATE TABLE {table('appended')} (i BIGINT, s VARCHAR)")
    assert duck.sql(f"INSERT INTO {table('appended')} VALUES (0, 'row 0')") == [(1,)]
    # DuckDB streams these in chunks of 2,048 rows.
    rows = "SELECT i, 'row ' || i FROM range(1, 20000) AS t(i)"
    assert duck.sql(f"INSERT INTO {table('appended')} {rows}") == [(19_999,)]
    # The aggregates catch a dropped or duplicated row.
    totals = duck.query("SELECT COUNT(*), SUM(i), COUNT(DISTINCT s) FROM appended")
    assert totals == [(20_000, 20_000 * 19_999 // 2, 20_000)]


@pytest.mark.parametrize("rows", [0, 2])
def test_create_table_as_select_in_another_dataset(duck: Duck, rows: int) -> None:
    """The extension creates the table with an empty ingest, then appends the rows."""
    dataset = owned_datasets.SECONDARY
    duck.attach()
    created = duck.sql(f"CREATE TABLE {table(f'made_{rows}', dataset)} AS SELECT i FROM range({rows}) AS t(i)")
    assert created == [(rows,)]
    assert duck.query(f"SELECT i FROM {dataset}.made_{rows} ORDER BY i") == [(i,) for i in range(rows)]


def test_a_null_for_a_required_column_writes_nothing(duck: Duck) -> None:
    """DuckDB declares every column nullable, so the driver has to accept that of a required one."""
    duck.execute("CREATE TABLE required (i INT64 NOT NULL, s STRING)")
    duck.attach()
    duck.sql(f"INSERT INTO {table('required')} VALUES (1, 'x')")
    with pytest.raises(duckdb.IOException, match="Field 'i' is required but has null value"):
        duck.sql(f"INSERT INTO {table('required')} VALUES (NULL, 'y')")
    assert duck.query("SELECT i, s FROM required") == [(1, "x")]


def test_a_statement_can_read_and_write(duck: Duck) -> None:
    duck.execute("CREATE TABLE copied (i INT64)")
    duck.attach()
    duck.sql("SET adbc_mix_reads_writes = true")
    scan = duck.scan("SELECT i FROM UNNEST(GENERATE_ARRAY(1, 4)) AS i")
    assert duck.sql(f"INSERT INTO {table('copied')} FROM {scan}") == [(4,)]
    assert duck.query("SELECT COUNT(*), SUM(i) FROM copied") == [(4, 10)]


def test_execute(duck: Duck) -> None:
    """The extension asks for neither a result nor a row count."""
    assert duck.execute("SELECT 1 AS discarded") == [(True,)]
    duck.execute("CREATE TABLE executed (id INT64)")
    duck.execute("BEGIN INSERT INTO executed VALUES (1); INSERT INTO executed VALUES (2); END")
    assert duck.query("SELECT id FROM executed ORDER BY id") == [(1,), (2,)]
    for statement, message in (
        ("CREATE TABLE SELECT WHERE", "Syntax error"),
        ("-- nothing but a comment\n", "without a SQL query"),
    ):
        with pytest.raises(duckdb.IOException, match=re.escape(message)):
            duck.execute(statement)
