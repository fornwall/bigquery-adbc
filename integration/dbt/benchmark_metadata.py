"""Compare BASIC/FULL tables.get latency with the driver's configuration projection.

Uses one authenticated HTTP session to isolate the metadata view from transport
differences. Creates scratch resources and removes them when the run finishes.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from typing import Any
from urllib.parse import quote

import google.auth
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery

from common import PROJECT_DIR, new_run_id, owned_datasets, require_project

RESULTS_DIR = PROJECT_DIR / "logs" / "performance"
FIELDS = (
    "clustering,description,encryptionConfiguration,expirationTime,"
    "externalDataConfiguration,labels,materializedView,maxStaleness,"
    "rangePartitioning,requirePartitionFilter,resourceTags,schema,timePartitioning,type,view"
)


def create_relations(client: bigquery.Client, dataset: str, materialized: bool) -> list[str]:
    base = f"{dataset}.partitioned"
    table = bigquery.Table(
        base,
        schema=[
            bigquery.SchemaField("event_date", "DATE", description="Event partition day"),
            bigquery.SchemaField("group_id", "INTEGER", description="Clustering key"),
            bigquery.SchemaField("value", "INTEGER", description="Aggregated value"),
        ],
    )
    table.time_partitioning = bigquery.TimePartitioning(type_="DAY", field="event_date", expiration_ms=604_800_000)
    table.clustering_fields = ["group_id"]
    table.description = "Compare BASIC and FULL metadata with an identical field projection"
    table.labels = {"purpose": "adbc-metadata-benchmark", "environment": "scratch"}
    client.create_table(table)
    view = bigquery.Table(f"{dataset}.logical_view")
    view.view_query = f"SELECT event_date, group_id, value FROM `{base}`"
    view.view_use_legacy_sql = False
    view.description = "Metadata projection logical view"
    view.labels = {"purpose": "adbc-metadata-benchmark"}
    client.create_table(view)
    relations = ["partitioned", "logical_view"]
    if materialized:
        view = bigquery.Table(f"{dataset}.materialized_view")
        view.mview_query = (
            f"SELECT event_date, group_id, SUM(value) AS total_value FROM `{base}` GROUP BY event_date, group_id"
        )
        view.mview_enable_refresh = False
        view.description = "Metadata projection materialized view"
        client.create_table(view)
        relations.append("materialized_view")
    return relations


def fetch(session: AuthorizedSession, prefix: str, table: str, view: str) -> tuple[Any, float, int]:
    start = time.perf_counter()
    response = session.get(
        f"{prefix}/tables/{quote(table, safe='')}",
        params={"view": view, "fields": FIELDS, "prettyPrint": "false"},
        headers={"Accept-Encoding": "identity"},
        timeout=60,
    )
    elapsed = time.perf_counter() - start
    response.raise_for_status()
    return response.json(), elapsed, len(response.content)


def summarize(samples: list[dict[str, Any]]) -> dict[str, Any]:
    basic = [sample["seconds"] for sample in samples if sample["view"] == "BASIC"]
    full = [sample["seconds"] for sample in samples if sample["view"] == "FULL"]
    return {
        "pairs": len(basic),
        "basic_median_seconds": statistics.median(basic),
        "full_median_seconds": statistics.median(full),
        "median_paired_basic_over_full": statistics.median(b / f for b, f in zip(basic, full, strict=True)),
        "median_paired_saved_seconds": statistics.median(f - b for b, f in zip(basic, full, strict=True)),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=int, default=24)
    parser.add_argument("--include-materialized-view", action="store_true")
    args = parser.parse_args()
    if args.pairs < 20:
        parser.error("--pairs must be at least 20")
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/bigquery"])
    location = os.environ.get("DBT_BIGQUERY_LOCATION", "US")
    client = bigquery.Client(project=require_project(), credentials=credentials, location=location)
    run_id = new_run_id()
    dataset = f"bigquery_adbc_metadata_perf_{run_id}"
    prefix = f"https://bigquery.googleapis.com/bigquery/v2/projects/{quote(client.project, safe='')}/datasets/{dataset}"
    samples: list[dict[str, Any]] = []
    with (
        AuthorizedSession(credentials) as session,
        owned_datasets(client, [dataset], run_id=run_id, keep=False),
    ):
        relations = create_relations(client, f"{client.project}.{dataset}", args.include_materialized_view)
        # Warm credentials and the shared connection outside the recorded samples.
        for relation in relations:
            for _ in range(3):
                for view in ("BASIC", "FULL"):
                    fetch(session, prefix, relation, view)
        for pair in range(args.pairs):
            order = ("BASIC", "FULL") if pair % 2 == 0 else ("FULL", "BASIC")
            offset = pair % len(relations)
            for relation in relations[offset:] + relations[:offset]:
                responses = {}
                for view in order:
                    responses[view], elapsed, size = fetch(session, prefix, relation, view)
                    samples.append(
                        {"relation": relation, "pair": pair, "view": view, "seconds": elapsed, "bytes": size}
                    )
                if responses["BASIC"] != responses["FULL"]:
                    raise RuntimeError(f"projected responses differ for {relation}, pair {pair}")
            print(f"Completed {pair + 1}/{args.pairs} pairs per relation", flush=True)
    summary = {
        relation: summarize([sample for sample in samples if sample["relation"] == relation]) for relation in relations
    }
    print(json.dumps(summary, indent=2))
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    output = RESULTS_DIR / f"metadata-{run_id}.json"
    result = {"project": client.project, "location": location, "fields": FIELDS, "summary": summary, "samples": samples}
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(f"Saved {output}")


if __name__ == "__main__":
    main()
