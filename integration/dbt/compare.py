"""Compares what the project leaves in BigQuery, and in dbt's catalog, when built with two drivers."""

from __future__ import annotations

import json
import re
from pathlib import Path

from google.cloud import bigquery

from checks import expect

# Table metadata that must not depend on the driver. Creation times and sizes may.
TABLE_PROPERTIES = (
    "type",
    "description",
    "friendlyName",
    "labels",
    "timePartitioning",
    "rangePartitioning",
    "clustering",
    "requirePartitionFilter",
    "tableConstraints",
    "view",
    "maxStaleness",
)
MATERIALIZED_VIEW_PROPERTIES = ("query", "enableRefresh", "refreshIntervalMs", "allowNonIncrementalDefinition")


def compare_projects(client: bigquery.Client, datasets: dict[str, str], catalogs: dict[str, Path]) -> None:
    """Require the same relations, rows, metadata and catalog from both drivers."""
    first, second = (
        {"relations": relations(client, datasets[driver]), "catalog": catalog(catalogs[driver], datasets[driver])}
        for driver in datasets
    )
    for part in first:
        expect(f"the set of names in the {part}", sorted(second[part]), sorted(first[part]))
        for name, properties in first[part].items():
            for key, value in properties.items():
                expect(f"the {key} of {name} in the {part}", second[part][name].get(key), value)


def relations(client: bigquery.Client, dataset: str) -> dict[str, dict]:
    """The schema, stable metadata and every row of each relation in a run's two datasets."""
    found = {}
    for scope in (dataset, f"{dataset}_authorized_source"):
        for item in client.list_tables(f"{client.project}.{scope}"):
            table = client.get_table(item.reference)
            resource = table.to_api_repr()
            view = resource.get("materializedView", {})
            schema = [field.to_api_repr() for field in table.schema]
            if table.table_id == "exotic_wide_types":
                # dbt's drivers drop the parameters of a seed's decimal columns.
                for field in schema:
                    field.pop("precision", None)
                    field.pop("scale", None)
            description = {
                **{name: resource.get(name) for name in TABLE_PROPERTIES},
                "materializedView": {name: view.get(name) for name in MATERIALIZED_VIEW_PROPERTIES},
                "expires": table.expires is not None,
                "schema": schema,
            }
            # current_timestamp() when the model ran.
            excluded = " except (loaded_at)" if table.table_id == "incremental_order_totals" else ""
            path = f"`{table.project}.{table.dataset_id}.{table.table_id}`"
            rows = client.query(f"select to_json_string(t) from (select *{excluded} from {path}) as t").result()
            name = f"{scope.removeprefix(dataset)}.{table.table_id}"
            found[name] = without_dataset(description, dataset) | {"rows": sorted(row[0] for row in rows)}
    return found


def catalog(path: Path, dataset: str) -> dict[str, dict]:
    """What dbt's catalog says of each relation, except its size."""
    artifact = json.loads(path.read_text())
    found = {}
    for unique_id, entry in (artifact["nodes"] | artifact["sources"]).items():
        for name in ("bytes", "num_bytes", "num_rows"):
            entry["stats"].pop(name, None)
        if unique_id.endswith(".exotic_wide_types"):
            for column in entry["columns"].values():
                column["type"] = re.sub(r"\(.*\)", "", column["type"])
        found[unique_id] = without_dataset(entry, dataset)
    return found


def without_dataset(value: dict, dataset: str) -> dict:
    # Dataset names are plain identifiers, so they need no JSON escaping.
    return json.loads(json.dumps(value).replace(dataset, "<dataset>"))
