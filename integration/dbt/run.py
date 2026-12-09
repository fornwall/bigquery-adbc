"""Build the dbt project with this repository's BigQuery driver, and check what it leaves in BigQuery."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

import google.auth
from google.api_core.exceptions import GoogleAPICallError
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery

import checks
from checks import NODE_PREFIX, REFRESHED_VIEW, expect
from common import (
    DRIVER_NAMES,
    PROJECT_DIR,
    Dbt,
    driver_environment,
    install_dbt,
    loaded_driver,
    new_run_id,
    note,
    owned_datasets,
    require_project,
    run_command,
    section,
)
from compare import compare_projects

# Values that are easy to lose between BigQuery, Arrow and dbt, and a result without rows.
SHOWN_MODELS = ("exotic_bigquery_types", "exotic_result_edges", "exotic_empty_result", "exotic_quoted_identifiers")
# SQL for `dbt run-operation --sql`, in order. The driver must classify the UPDATE behind its comment.
SQL_OPERATIONS = {
    "ddl": """
        create or replace table {{ target.schema }}.run_operation_events (
          id int64 not null, amount numeric, attributes array<struct<source string, score int64>>)
        cluster by id options (description = 'Created by dbt run-operation')""",
    "insert": """
        insert into {{ target.schema }}.run_operation_events
        values (1, 12.50, [struct('insert' as source, 1 as score)]), (2, 20, [])""",
    "update": """
        /* A leading comment. */
        update {{ target.schema }}.run_operation_events
        set amount = 13.75, attributes = array_concat(attributes, [struct('update' as source, 10 as score)])
        where id = 1""",
    "select": "select id, attributes, sum(amount) over () as total from {{ target.schema }}.run_operation_events",
}
SQL_OPERATION_ROWS = [
    '{"id":1,"amount":"13.75","attributes":[{"source":"insert","score":1},{"source":"update","score":10}]}',
    '{"id":2,"amount":20,"attributes":[]}',
]


class Suite:
    """The project built with one driver. Each phase is one dbt invocation, whose log and artifacts it keeps."""

    def __init__(self, client: bigquery.Client, dbt: Dbt, *, driver: str, dataset: str) -> None:
        self.client = client
        self.dbt = dbt
        self.driver = driver
        self.local = driver == "local"
        self.dataset = dataset
        self.output = PROJECT_DIR / "target" / driver
        self.shown: dict[str, list] = {}
        shutil.rmtree(self.output, ignore_errors=True)
        cache = PROJECT_DIR / ".cache" / driver
        if self.local:
            # A release build must download its driver rather than find an earlier run's.
            shutil.rmtree(cache, ignore_errors=True)
        self.env = driver_environment(driver, cache) | {"DBT_BIGQUERY_SCHEMA": dataset}

    def run(
        self, phase: str, *arguments: str, fails: bool = False, env: dict[str, str] | None = None, **options
    ) -> subprocess.CompletedProcess[str]:
        section(f"{phase} ({self.driver} driver)")
        output = self.output / phase
        output.mkdir(parents=True)
        command = self.dbt.command(*arguments, project=PROJECT_DIR, target=output, logs=output)
        result = run_command(command, cwd=PROJECT_DIR, env=self.env | (env or {}), **options)
        if (result.returncode != 0) != fails:
            raise RuntimeError(f"the {phase} phase exited with {result.returncode}; see {output}")
        return result

    def build(self, phase: str, *arguments: str, nodes: dict[str, int]) -> dict[str, dict]:
        """Run a phase, requiring these numbers of successful nodes and the descriptions they persist."""
        self.run(phase, *arguments)
        artifact = "sources.json" if arguments[0] == "source" else "run_results.json"
        results = checks.read_results(self.output / phase / artifact)
        checks.check_nodes(results, nodes)
        checks.check_descriptions(self.client, self.output / phase / "manifest.json", results)
        return results

    def check_driver(self) -> None:
        """Require every invocation so far to have loaded the suite's driver."""
        resolution, library = loaded_driver(self.driver, self.output.rglob("dbt.log"), self.env)
        note(f"dbt loaded {resolution} ({library.stat().st_size:,} bytes)")


def run_suite(suite: Suite) -> None:
    suite.run("debug", "debug", "--connection")
    suite.check_driver()

    suite.build(
        "initial",
        *("build", "--full-refresh", "--exclude", "tag:snapshot", "tag:python_model"),
        nodes={"model": 25, "seed": 7, "test": 32, "unit_test": 4},
    )
    suite.build("freshness", "source", "freshness", nodes={"source": 2})
    suite.build("replace-seeds", "seed", "--full-refresh", nodes={"seed": 7})
    started = datetime.now(UTC)
    results = suite.build(
        "incremental",
        *("build", "--select", "tag:incremental", "--vars", "{incremental_wave: 2}"),
        nodes={"model": 6, "test": 9},
    )
    if suite.local:
        artifact = suite.output / "incremental" / "run_results.json"
        checks.check_incremental_jobs(suite.client, artifact, results, dataset=suite.dataset, started=started)
        note("dbt reported the statements' jobs, which carry its labels and timeouts, as do the partition copies")
    results = suite.build(
        "replace-relations",
        *("build", "--select", "dim_customers", "exotic_range_partitioned", REFRESHED_VIEW),
        nodes={"model": 3, "test": 6, "unit_test": 1},
    )
    if suite.local:
        # dbt's canonical driver reports a zero expiration time, which dbt reads as a change.
        checks.check_materialized_view_refresh(suite.client, results)
        note(f"dbt read {REFRESHED_VIEW}'s configuration back unchanged and refreshed it")
    suite.build("regrant-view", "build", "--select", "exotic_authorized_view", nodes={"model": 1, "test": 2})
    suite.build(
        "alter-materialized-view",
        *("build", "--select", "exotic_materialized_view", "--vars", "{mv_refresh_minutes: 60}"),
        nodes={"model": 1, "test": 2},
    )
    suite.build(
        "snapshot",
        *("build", "--select", "tag:snapshot", "--exclude", "tag:snapshot_final", "--vars", "{snapshot_wave: 1}"),
        nodes={"model": 2, "snapshot": 2, "test": 2},
    )
    suite.build(
        "snapshot-changes",
        *("build", "--select", "tag:snapshot", "--vars", "{snapshot_wave: 2}"),
        nodes={"model": 2, "snapshot": 2, "test": 4},
    )

    run_operations(suite)
    check_failure_reporting(suite)
    for model in SHOWN_MODELS:
        suite.shown[model] = show(suite, model)
    if suite.local:
        check_python_model(suite)
    checks.check_warehouse(suite.client, suite.dataset, local=suite.local)
    note("BigQuery holds the expected types, rows, refresh intervals and grants")
    suite.run("catalog", "compile", "--write-catalog")
    checks.check_catalog(suite.output / "catalog" / "catalog.json")
    suite.check_driver()


def run_operations(suite: Suite) -> None:
    """Run macros and SQL outside any model."""
    surface = suite.run(
        "adapter-surface",
        *("run-operation", "assert_adapter_surface", "--vars", f"{{canonical_driver: {str(not suite.local).lower()}}}"),
        env={"ADBC_DRIVER_BIGQUERY_LOG_LEVEL": "debug"},
        stderr=subprocess.PIPE,
    )
    # dbt can also log the macro's source, at another level.
    if "[info ]: adapter surface checks passed" not in (suite.output / "adapter-surface" / "dbt.log").read_text():
        raise RuntimeError("dbt succeeded without running the macro to its end")
    if suite.local:
        expect("the driver's reported problems", checks.driver_problems(surface.stderr), [])
        note("the driver read results over further REST pages and through Storage Read, without a warning")

    table = suite.client.get_table(f"{suite.client.project}.{suite.dataset}.fct_orders")
    expect("the description of fct_orders before its update", table.description, None)
    description = "Described by adapter.update_table_description."
    suite.run("describe-table", "run-operation", "describe_fct_orders", "--args", f"{{description: {description}}}")
    table = suite.client.get_table(table.reference)
    expect("the description of fct_orders", table.description, description)

    for name, sql in SQL_OPERATIONS.items():
        suite.run(f"sql-{name}", "run-operation", "--sql", sql.strip())
    path = f"`{suite.client.project}.{suite.dataset}.run_operation_events`"
    rows = suite.client.query(f"select to_json_string(t) from {path} as t order by id").result()
    expect("the rows of run_operation_events", [row[0] for row in rows], SQL_OPERATION_ROWS)


def check_failure_reporting(suite: Suite) -> None:
    """Require a failing data test to report its failing row, not an error."""
    suite.run(
        "failure-probe",
        *("test", "--select", "exotic_failure_probe", "--vars", "{validate_failure_reporting: true}"),
        fails=True,
    )
    (result,) = checks.read_results(suite.output / "failure-probe" / "run_results.json").values()
    expect("the failing test's result", (result["status"], result["failures"]), ("fail", 1))


def show(suite: Suite, model: str) -> list:
    """The rows that dbt fetches through the driver and renders."""
    arguments = ("show", "--select", model, "--output", "json", "--quiet")
    output = suite.run(f"show-{model}", *arguments, stdout=subprocess.PIPE).stdout
    (rows,) = (json.loads(line) for line in output.splitlines() if line.startswith("["))
    return rows


def check_python_model(suite: Suite) -> None:
    """Build the Python model and check both of its operations.

    dbt uploads the compiled source and submits it to Dataproc. The bucket is real and the cluster
    is not, so the upload must leave its object and the submission must fail inside Dataproc.
    """
    project = suite.client.project
    bucket = suite.env.get("DBT_BIGQUERY_GCS_BUCKET", f"{project}-adbc-scratch")
    name = f"{suite.dataset}/exotic_python_model.py"
    url = f"https://storage.googleapis.com/storage/v1/b/{quote(bucket, safe='')}/o/{quote(name, safe='')}"
    # Cloud Storage bills the credentials' quota project, not the bucket's, and the ADC file may name
    # an unrelated one.
    credentials, _ = google.auth.default()
    with AuthorizedSession(credentials.with_quota_project(project)) as session:
        try:
            suite.run("python-model", "build", "--select", "exotic_python_model", fails=True)
            uploaded = session.get(url, params={"alt": "media"})
            uploaded.raise_for_status()
        finally:
            deleted = session.delete(url)
    if deleted.status_code != 204:
        raise RuntimeError(f"failed to delete gs://{bucket}/{name}: HTTP {deleted.status_code}")
    results = checks.read_results(suite.output / "python-model" / "run_results.json")
    message = results[f"{NODE_PREFIX}exotic_python_model"]["message"]
    if "failed to submit the BigQuery Dataproc job" not in message:
        raise RuntimeError(f"the Python model did not fail at its Dataproc submission: {message!r}")
    # The model's own text, what dbt generates after it, and the relation it resolved.
    for text in ("def model(dbt, session):", "class dbtObj:", f"{project}.{suite.dataset}.fct_orders"):
        if text not in uploaded.text:
            raise RuntimeError(f"gs://{bucket}/{name} lacks {text!r}")
    note("dbt uploaded the compiled model, and Dataproc refused its submission")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--driver", choices=DRIVER_NAMES, default="local", help="build with dbt's canonical or Foundry driver instead"
    )
    parser.add_argument(
        "--compare",
        choices=("canonical", "foundry"),
        nargs="?",
        const="canonical",
        help="also build with a driver of dbt's, by default the canonical one, and require the same results",
    )
    parser.add_argument(
        "--dbt-archive",
        type=Path,
        help="run this tools/dbt-build archive instead of building one; a release archive downloads its driver",
    )
    parser.add_argument("--keep-datasets", action="store_true", help="leave the run's datasets for inspection")
    args = parser.parse_args()
    if args.compare and args.driver != "local":
        parser.error("--compare compares with this repository's driver, so it takes no --driver")
    return args


def main() -> None:
    args = parse_args()
    client = bigquery.Client(project=require_project(), location=os.environ.get("DBT_BIGQUERY_LOCATION", "US"))
    # Missing credentials must fail before the long build.
    client.query("select 1").result()
    dbt = install_dbt(args.dbt_archive, PROJECT_DIR / ".cache" / "dbt" / "integration")
    note(dbt.version)

    run_id = new_run_id()
    drivers = [args.compare, "local"] if args.compare else [args.driver]
    datasets = {driver: f"bigquery_adbc_integration_{run_id}_{driver}" for driver in drivers}
    names = [f"{name}{suffix}" for name in datasets.values() for suffix in ("", "_authorized_source")]
    with owned_datasets(client, names, run_id=run_id, keep=args.keep_datasets):
        suites = [Suite(client, dbt, driver=driver, dataset=dataset) for driver, dataset in datasets.items()]
        for suite in suites:
            run_suite(suite)
        if args.compare:
            section(f"Compare the results of the {args.compare} and local drivers")
            theirs, ours = suites
            expect("what dbt show printed", ours.shown, theirs.shown)
            compare_projects(client, datasets, {s.driver: s.output / "catalog" / "catalog.json" for s in suites})
            note("dbt show, every row, the stable table metadata and the catalogs are identical")
    section(f"All dbt integration checks passed with the {' and '.join(drivers)} driver")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError, GoogleAPICallError) as error:
        raise SystemExit(f"dbt integration failed: {error}") from error
