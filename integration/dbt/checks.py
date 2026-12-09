"""What the integration suite requires of dbt's artifacts and of BigQuery, read without the tested driver."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import datetime, timedelta
from pathlib import Path

from google.cloud import bigquery

NODE_PREFIX = "model.bigquery_adbc_integration."
# dbt reports this inlined model as skipped; its unit test must still pass.
EPHEMERAL_MODEL = f"{NODE_PREFIX}int_order_items"
REFRESHED_VIEW = "exotic_refreshed_materialized_view"
# Column types after the seeds load, where the driver declares them, and of the flexible column names.
COLUMN_TYPES = {
    "customers": {
        "customer_id": "INTEGER",
        "customer_name": "STRING",
        "region": "STRING",
        "signup_date": "DATE",
        "is_active": "BOOLEAN",
    },
    "orders": {
        "order_id": "INTEGER",
        "customer_id": "INTEGER",
        "ordered_at": "TIMESTAMP",
        "status": "STRING",
        "shipping_amount": "NUMERIC",
    },
    "order_items": {
        "order_id": "INTEGER",
        "line_number": "INTEGER",
        "sku": "STRING",
        "quantity": "INTEGER",
        "unit_price": "NUMERIC",
        "discount_amount": "NUMERIC",
    },
    "exotic_wide_types": {
        "row_id": "INTEGER",
        "label": "STRING",
        "event_date": "DATE",
        "event_datetime": "DATETIME",
        "event_time": "TIME",
        "event_ts": "TIMESTAMP",
        "precise_amount": "NUMERIC(20, 4)",
        "huge_amount": "BIGNUMERIC",
        "ratio": "FLOAT",
        "flag": "BOOLEAN",
    },
    "exotic_empty": {"row_id": "INTEGER", "label": "STRING"},
    "exotic_encoded_types": {"row_id": "INTEGER", "payload": "BYTES", "document": "JSON", "location": "GEOGRAPHY"},
    "exotic_csv_edges": {
        "row_id": "INTEGER",
        "label": "STRING",
        "optional_label": "STRING",
        "literal_null": "STRING",
        "signed_value": "INTEGER",
        "percent_ratio": "FLOAT",
        "event_ts": "TIMESTAMP",
    },
    "select": {"order": "INTEGER", "Mixed Case": "STRING", "dash-name": "STRING", "名前-列": "STRING"},
    # sync_all_columns replaced retired_column with current_details.
    "exotic_schema_sync": {
        "customer_id": "INTEGER",
        "order_id": "INTEGER",
        "order_date": "DATE",
        "load_wave": "INTEGER",
        "wave_payload": "STRING",
        "original_wave": "INTEGER",
        "current_details": "RECORD",
    },
}
# How many rows of each relation satisfy a condition once every phase has run.
ROW_COUNTS = {
    ("customers", "true"): 4,
    ("orders", "true"): 5,
    ("order_items", "true"): 6,
    ("exotic_wide_types", "true"): 3,
    ("exotic_wide_types", "label is null"): 1,
    ("exotic_empty", "true"): 0,
    ("exotic_encoded_types", "true"): 3,
    ("exotic_csv_edges", "true"): 3,
    ("fct_orders", "true"): 5,
    ("typed_features", "true"): 4,
    ("exotic_seed_source_projection", "true"): 5,
    ("exotic_range_partitioned", "true"): 5,
    ("exotic_authorized_view", "true"): 3,
    ("exotic_materialized_view", "true"): 3,
    (REFRESHED_VIEW, "true"): 3,
    ("exotic_bigquery_types", "duration = interval '1-2 3 10:20:30.456' year to second"): 1,
    ("exotic_result_edges", "true"): 1,
    ("exotic_empty_result", "true"): 0,
    ("select", "true"): 1,
    ("daily_revenue", "true"): 3,
    ("incremental_order_totals", "true"): 5,
    ("incremental_order_totals", "load_wave = 2"): 5,
    ("exotic_dynamic_overwrite", "true"): 3,
    ("exotic_dynamic_overwrite", "load_wave = 2"): 3,
    # The second wave copies two of three partitions.
    ("exotic_copied_partitions", "true"): 3,
    ("exotic_copied_partitions", "load_wave = 1 and order_date = date '2026-01-12'"): 1,
    ("exotic_schema_evolution", "true"): 5,
    ("exotic_schema_evolution", "doubled_total is not null"): 5,
    ("exotic_schema_sync", "true"): 6,
    ("exotic_schema_sync", "load_wave = 2 and original_wave = 1"): 2,
    ("customers_snapshot", "true"): 4,
}


def expect(what: str, got: object, want: object) -> None:
    if got != want:
        raise RuntimeError(f"{what} is {got!r}, expected {want!r}")


def read_results(artifact: Path) -> dict[str, dict]:
    """The results of one dbt invocation, by unique ID."""
    results = json.loads(artifact.read_text())["results"]
    by_id = {result["unique_id"]: result for result in results}
    expect(f"the number of results in {artifact}", len(results), len(by_id))
    return by_id


def check_nodes(results: dict[str, dict], expected: dict[str, int]) -> None:
    """Require these numbers of each type of node, all successful.

    dbt exits with success when a selection matches nothing, so its exit status proves no coverage.
    """
    unsuccessful = {
        unique_id: result["status"]
        for unique_id, result in results.items()
        # sources.json capitalizes its statuses.
        if result["status"].lower() not in ("success", "pass")
        and (unique_id, result["status"]) != (EPHEMERAL_MODEL, "skipped")
    }
    expect("the unsuccessful nodes", unsuccessful, {})
    expect("the nodes that ran", dict(Counter(unique_id.split(".", 1)[0] for unique_id in results)), expected)


def fields_by_path(
    fields: Iterable[bigquery.SchemaField], prefix: str = ""
) -> Iterator[tuple[str, bigquery.SchemaField]]:
    for field in fields:
        yield f"{prefix}{field.name}", field
        yield from fields_by_path(field.fields, f"{prefix}{field.name}.")


def check_descriptions(client: bigquery.Client, manifest: Path, built: Iterable[str]) -> None:
    """Require the descriptions that persist_docs asks for on every relation an invocation built."""
    nodes = json.loads(manifest.read_text())["nodes"]
    for unique_id in built:
        node = nodes.get(unique_id, {})
        persist = node.get("config", {}).get("persist_docs") or {}
        if not persist:
            continue
        table = client.get_table(node["relation_name"].replace("`", ""))
        if persist.get("relation"):
            expect(f"the description of {table.table_id}", table.description, node["description"])
        if persist.get("columns"):
            documented = {name: column["description"] for name, column in node["columns"].items()}
            fields = dict(fields_by_path(table.schema))
            expect(
                f"the column descriptions of {table.table_id}",
                {name: fields[name].description or "" if name in fields else None for name in documented},
                documented,
            )


def check_adapter_response(client: bigquery.Client, result: dict, *, code: str, rows: int | None) -> dict:
    """Require what dbt reports of a node's last statement to match its job, and return the job."""
    response = result["adapter_response"]
    job = client.get_job(response["job_id"])
    want = {
        "code": code,
        "rows_affected": rows,
        "job_id": job.job_id,
        "query_id": job.job_id,
        "project_id": job.project,
        "location": job.location,
        "bytes_processed": job.total_bytes_processed,
        "bytes_billed": job.total_bytes_billed,
        "slot_ms": job.slot_millis,
    }
    expect(f"the adapter response of {result['unique_id']}", {key: response.get(key) for key in want}, want)
    return job.to_api_repr()


def job_options(resource: dict) -> tuple[dict[str, str], str | None]:
    configuration = resource["configuration"]
    return configuration.get("labels", {}), configuration.get("jobTimeoutMs")


def expected_job_options(unique_id: str, invocation_id: str, timeout_seconds: int) -> tuple[dict[str, str], str]:
    """The labels and timeout dbt sends with each job of a node. The driver adds no label of its own."""
    # dbt_project.yml's query-comment, as dbt makes it a label value.
    comment = re.sub(r"[^a-z0-9_-]", "_", f"bigquery-adbc integration: {unique_id}".lower())[:63]
    return {"dbt_invocation_id": invocation_id, "query_comment": comment}, str(timeout_seconds * 1000)


def check_incremental_jobs(
    client: bigquery.Client, run_results: Path, results: dict[str, dict], *, dataset: str, started: datetime
) -> None:
    """Check the statements of the second incremental wave and the jobs that ran them."""
    invocation_id = json.loads(run_results.read_text())["metadata"]["invocation_id"]
    merge = f"{NODE_PREFIX}incremental_order_totals"
    job = check_adapter_response(client, results[merge], code="MERGE", rows=5)
    # profiles.yml's job_execution_timeout_seconds.
    expect("the options of the MERGE job", job_options(job), expected_job_options(merge, invocation_id, 300))
    # A script has no single row count.
    check_adapter_response(client, results[f"{NODE_PREFIX}exotic_dynamic_overwrite"], code="SCRIPT", rows=None)

    # dbt discards the ID of a copy job, so find the jobs by their destination. Each copies one
    # partition of a temporary table, under the timeout that the model sets for itself.
    copied = f"{NODE_PREFIX}exotic_copied_partitions"
    copies = {}
    # The margin absorbs clock skew between this host and BigQuery.
    for listed in client.list_jobs(min_creation_time=started - timedelta(minutes=1)):
        resource = listed.to_api_repr()
        if copy := resource["configuration"].get("copy"):
            destination = copy["destinationTable"]
            if destination["datasetId"] == dataset:
                partition = copy["sourceTable"]["tableId"].partition("$")[2]
                copies[destination["tableId"]] = (partition, copy["writeDisposition"], *job_options(resource))
    options = expected_job_options(copied, invocation_id, 900)
    want = {f"exotic_copied_partitions${day}": (day, "WRITE_TRUNCATE", *options) for day in ("20260110", "20260111")}
    expect("the partition copies", copies, want)


def check_materialized_view_refresh(client: bigquery.Client, results: dict[str, dict]) -> None:
    """Require dbt to refresh an unchanged materialized view rather than alter or replace it.

    dbt refreshes it only if the configuration that it reads back through the driver's table
    metadata matches the model's.
    """
    result = results[f"{NODE_PREFIX}{REFRESHED_VIEW}"]
    query = check_adapter_response(client, result, code="SCRIPT", rows=None)["configuration"]["query"]["query"]
    if "call bq.refresh_materialized_view(" not in query:
        raise RuntimeError(f"dbt altered or replaced {REFRESHED_VIEW} instead of refreshing it: {query[-400:]!r}")


def check_warehouse(client: bigquery.Client, dataset: str, *, local: bool) -> None:
    """Check what every phase together left in BigQuery."""

    def table(name: str) -> bigquery.Table:
        return client.get_table(f"{client.project}.{dataset}.{name}")

    def column_type(field: bigquery.SchemaField) -> str:
        parameters = f"({field.precision}, {field.scale})" if field.precision else ""
        return f"{field.field_type}{parameters}"

    for name, types in COLUMN_TYPES.items():
        if name == "exotic_wide_types" and not local:
            # dbt's drivers drop the parameters of a seed's decimal columns.
            types = types | {"precise_amount": "NUMERIC"}
        expect(f"the columns of {name}", {field.name: column_type(field) for field in table(name).schema}, types)

    counts = ", ".join(
        f"(select countif({condition}) from `{client.project}.{dataset}.{name}`)" for name, condition in ROW_COUNTS
    )
    (row,) = client.query(f"select [{counts}]").result()
    expect("the row counts", dict(zip(ROW_COUNTS, row[0], strict=True)), ROW_COUNTS)

    # A column description update sends the whole schema, which must keep the contract's NOT NULL.
    expect("the mode of exotic_nested_contract.id", table("exotic_nested_contract").schema[0].mode, "REQUIRED")
    # dbt alters a view only where its configuration differs from the metadata the driver returns.
    for name, minutes in (("exotic_materialized_view", 60), (REFRESHED_VIEW, 90)):
        expect(f"the refresh interval of {name}", table(name).mview_refresh_interval, timedelta(minutes=minutes))

    # dbt grants access after every build of the view. The driver must neither repeat the grant nor
    # lose the dataset's other ones.
    grants = client.get_dataset(f"{client.project}.{dataset}_authorized_source").access_entries
    views = [grant.entity_id for grant in grants if grant.entity_type == "view"]
    view = {"projectId": client.project, "datasetId": dataset, "tableId": "exotic_authorized_view"}
    expect("the authorized views", views, [view])
    if len(grants) == len(views):
        raise RuntimeError("authorizing the view removed the dataset's other access entries")


def check_catalog(catalog: Path) -> None:
    """Require columns for relations of each type in the catalog that dbt reads from INFORMATION_SCHEMA."""
    nodes = json.loads(catalog.read_text())["nodes"]
    for unique_id in (
        f"{NODE_PREFIX}fct_orders",
        f"{NODE_PREFIX}exotic_materialized_view",
        "seed.bigquery_adbc_integration.exotic_wide_types",
    ):
        if not nodes.get(unique_id, {}).get("columns"):
            raise RuntimeError(f"{catalog} has no columns for {unique_id}")


def driver_problems(log: str) -> list[str]:
    """The driver's warnings and errors, and the read paths it did not report taking."""
    problems = [line for line in log.splitlines() if re.search(r"\[bigquery-adbc\] (?:WARN|ERROR) ", line)]
    for event in ("fetching further REST pages of BigQuery job ", r"reading BigQuery job \S+ through Storage Read"):
        if not re.search(rf"\[bigquery-adbc\] DEBUG {event}", log):
            problems.append(f"no event matches {event!r}")
    return problems
