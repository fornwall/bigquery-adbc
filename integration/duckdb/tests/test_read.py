"""Reading BigQuery with read_adbc() and through an attached catalog."""

from __future__ import annotations

import re
from contextlib import closing
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import duckdb
import owned_datasets
import pytest
from conftest import Duck, MakeProfile, connect

# A GoogleSQL value, the DuckDB type it is read as, and its value in Python.
TYPES = (
    ("-9223372036854775807", "BIGINT", -9223372036854775807),
    ("1.5", "DOUBLE", 1.5),
    ("NUMERIC '-1.25'", "DECIMAL(38,9)", Decimal("-1.25")),
    ("TRUE", "BOOLEAN", True),
    (r"'héllo 🚀 \'quoted\''", "VARCHAR", "héllo 🚀 'quoted'"),
    (r"b'\x00\xff'", "BLOB", b"\x00\xff"),
    ("DATE '2024-02-29'", "DATE", date(2024, 2, 29)),
    ("DATETIME '2024-02-29 12:34:56.789'", "TIMESTAMP", datetime.fromisoformat("2024-02-29 12:34:56.789")),
    ("TIME '01:02:03.456789'", "TIME", time(1, 2, 3, 456789)),
    (
        "TIMESTAMP '2024-06-01 12:00:00.000001+02'",
        "TIMESTAMP WITH TIME ZONE",
        datetime(2024, 6, 1, 10, microsecond=1, tzinfo=UTC),
    ),
    # DuckDB's conversion to Python counts a month as 30 days.
    ("INTERVAL '1-2 3 4:5:6.7' YEAR TO SECOND", "INTERVAL", timedelta(423, 14706, 700000)),
    # DuckDB knows the extension type arrow.json but not geoarrow.wkt.
    ("""JSON '{"a":[1,2]}'""", "JSON", '{"a":[1,2]}'),
    ("ST_GEOGPOINT(1, 2)", "VARCHAR", "POINT(1 2)"),
    ("[1, 2]", "BIGINT[]", [1, 2]),
    (
        "STRUCT(1 AS a, [STRUCT('x' AS b)] AS c)",
        "STRUCT(a BIGINT, c STRUCT(b VARCHAR)[])",
        {"a": 1, "c": [{"b": "x"}]},
    ),
)


def test_types(duck: Duck) -> None:
    columns = ", ".join(f"IF(present, {value}, NULL) AS c{index}" for index, (value, _, _) in enumerate(TYPES))
    query = f"SELECT {columns} FROM UNNEST([TRUE, FALSE]) AS present ORDER BY present DESC"
    relation = duck.connection.sql(f"FROM {duck.scan(query)}")
    assert [str(kind) for kind in relation.types] == [kind for _, kind, _ in TYPES]
    # BigQuery returns a NULL array as an empty one.
    nulls = tuple([] if kind.endswith("[]") else None for _, kind, _ in TYPES)
    assert relation.fetchall() == [tuple(value for _, _, value in TYPES), nulls]


def test_large_results_are_read_whole_or_abandoned(duck: Duck) -> None:
    count = 300_000
    scan = duck.scan(f"SELECT x FROM UNNEST(GENERATE_ARRAY(1, {count})) AS x ORDER BY x")
    assert duck.sql(f"SELECT COUNT(*), SUM(x) FROM {scan}") == [(count, count * (count + 1) // 2)]
    assert duck.sql(f"SELECT x FROM {scan} LIMIT 1") == [(1,)]


@pytest.mark.parametrize(
    ("query", "error", "message"),
    [
        # Binding asks for the schema with a dry run.
        ("SELEC 1", duckdb.BinderException, 'Syntax error: Unexpected identifier "SELEC"'),
        ("SELECT 1 / 0 AS value", duckdb.IOException, "division by zero: 1 / 0"),
    ],
)
def test_a_failed_query_reports_bigquerys_message(duck: Duck, query: str, error: type, message: str) -> None:
    with pytest.raises(error, match=re.escape(message)):
        duck.query(query)


def test_attached_tables(duck: Duck) -> None:
    dataset, secondary = owned_datasets.PRIMARY, owned_datasets.SECONDARY
    duck.execute("CREATE TABLE people AS SELECT 1 AS id, [10, 20] AS tags, STRUCT('x' AS b) AS info")
    duck.execute("CREATE TABLE nobody (id INT64)")
    # BigQuery resolves the names in a view without the default dataset of the query that reads it.
    duck.execute(f"CREATE VIEW ids AS SELECT id FROM {dataset}.people")
    duck.attach()

    schemas = duck.sql("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'bq'")
    assert {(dataset,), (secondary,)} <= set(schemas)
    described = duck.sql(f"DESCRIBE bq.{dataset}.people")
    assert [column[:2] for column in described] == [
        ("id", "BIGINT"),
        ("tags", "BIGINT[]"),
        ("info", "STRUCT(b VARCHAR)"),
    ]
    assert duck.sql(f"FROM bq.{dataset}.people") == [(1, [10, 20], {"b": "x"})]
    assert duck.sql(f"FROM bq.{dataset}.ids") == [(1,)]
    assert duck.sql(f"FROM bq.{dataset}.nobody") == []


def test_parallel_scans(duck: Duck) -> None:
    """DuckDB scans on several threads. Each scan has a connection of its own."""
    duck.execute("CREATE TABLE numbers AS SELECT n FROM UNNEST([1, 2, 3]) AS n")
    duck.attach()
    attached = f"FROM bq.{owned_datasets.PRIMARY}.numbers"
    scans = [attached] * 4 + [f"FROM {duck.scan(f'SELECT {n} AS n')}" for n in range(4)]
    assert duck.sql(f"SELECT COUNT(*), SUM(n) FROM ({' UNION ALL '.join(scans)})") == [(16, 30)]


def test_profiles_have_separate_options(duck: Duck, make_profile: MakeProfile) -> None:
    # The other profile has no URI, and a TOML boolean.
    options = {
        "bigquery.project_id": owned_datasets.project(),
        "bigquery.dataset_id": owned_datasets.SECONDARY,
        "bigquery.allow_untrusted_endpoint": True,
    }
    other = Duck(duck.connection, make_profile(**options))
    duck.execute("CREATE TABLE only_in_first (id INT64)")
    query = "SELECT COUNT(*) AS n FROM INFORMATION_SCHEMA.TABLES WHERE table_name = 'only_in_first'"
    assert [client.query(query) for client in (duck, other, duck)] == [[(1,)], [(0,)], [(1,)]]


@pytest.mark.parametrize(
    ("option", "value", "message"),
    [
        ("bigquery.datasset_id", "d", r'unknown BigQuery database option "bigquery\.datasset_id"'),
        # The manager passes a TOML integer as one, and no database option takes it.
        ("bigquery.allow_untrusted_endpoint", 1, r"bigquery\.allow_untrusted_endpoint .*string.* integer"),
    ],
)
def test_an_invalid_option_is_reported(make_profile: MakeProfile, option: str, value: str | int, message: str) -> None:
    profile = make_profile(uri="bigquery:///project", **{option: value})
    with closing(connect()) as connection, pytest.raises(duckdb.Error, match=message):
        Duck(connection, profile).query("SELECT 1")
