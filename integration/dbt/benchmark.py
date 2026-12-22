"""Time dbt builds with this repository's BigQuery driver and with dbt's own, in the same patched dbt."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery

from common import (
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

WORKLOAD = PROJECT_DIR / "target" / "performance" / "workload"
WORKLOAD_FILES = {
    "dbt_project.yml": """
name: bigquery_adbc_performance
version: '1.0.0'
config-version: 2
profile: bigquery_adbc_performance
model-paths: [models]
models:
  +materialized: table
query-comment: "bigquery-adbc performance {{ env_var('DBT_PERF_SAMPLE') }}"
""",
    "profiles.yml": """
bigquery_adbc_performance:
  target: performance
  outputs:
    performance:
      type: bigquery
      method: oauth
      project: "{{ env_var('BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT') }}"
      dataset: "{{ env_var('DBT_BIGQUERY_SCHEMA') }}"
      location: "{{ env_var('DBT_BIGQUERY_LOCATION') }}"
      threads: "{{ env_var('DBT_PERF_THREADS') | int }}"
      job_execution_timeout_seconds: 300
      job_retries: 1
""",
}
BASE_MODEL = """
{{ config(partition_by={'field': 'event_date', 'data_type': 'date'}, cluster_by=['group_id']) }}
select
    event_id,
    mod(event_id, 97) as group_id,
    date_add(date '2020-01-01', interval mod(event_id, 31) day) as event_date
from unnest(generate_array(1, ROWS)) as event_id
"""
METRIC_MODEL = """
select
    format('%03d|%s', group_id, cast(event_date as string)) as metric_key,
    group_id,
    event_date,
    count(*) as row_count,
    sum(event_id * INDEX) as weighted_sum
from {{ ref('base_events') }}
group by group_id, event_date
"""


@dataclass(frozen=True)
class Sample:
    round: int
    driver: str
    wall_seconds: float
    # From the start of the first BigQuery job to the end of the last.
    warehouse_seconds: float


def write_workload(models: int, rows: int) -> None:
    shutil.rmtree(WORKLOAD, ignore_errors=True)
    files = WORKLOAD_FILES | {"models/base_events.sql": BASE_MODEL.replace("ROWS", str(rows))}
    keys = {"base_events": "event_id"}
    for index in range(1, models + 1):
        name = f"metric_{index:03d}"
        files[f"models/{name}.sql"] = METRIC_MODEL.replace("INDEX", str(index))
        keys[name] = "metric_key"
    tested = [
        {"name": model, "columns": [{"name": key, "data_tests": ["not_null", "unique"]}]} for model, key in keys.items()
    ]
    # YAML reads JSON.
    files["models/schema.yml"] = json.dumps({"version": 2, "models": tested})
    (WORKLOAD / "models").mkdir(parents=True)
    for name, content in files.items():
        (WORKLOAD / name).write_text(content)


class Benchmark:
    def __init__(self, client: bigquery.Client, dbt: Dbt, args: argparse.Namespace) -> None:
        self.client = client
        self.dbt = dbt
        self.args = args
        self.run_id = new_run_id()
        self.results = PROJECT_DIR / "logs" / "performance" / self.run_id
        # The driver and library that dbt loaded, by driver name.
        self.loaded: dict[str, tuple[str, Path]] = {}

    def run_dbt(self, name: str, driver: str, *arguments: str, dataset: str = "unused") -> float:
        """Run dbt, require that it loads the same library each time, and return how long it took."""
        output = self.results / name
        output.mkdir(parents=True)
        env = driver_environment(driver, PROJECT_DIR / ".cache" / "performance" / driver) | {
            "DBT_BIGQUERY_LOCATION": self.client.location,
            "DBT_BIGQUERY_SCHEMA": dataset,
            "DBT_PERF_THREADS": str(self.args.threads),
            "DBT_PERF_SAMPLE": f"{self.run_id} {name}",
        }
        command = self.dbt.command(*arguments, project=WORKLOAD, target=output / "target", logs=output)
        started = time.perf_counter()
        run_command(command, cwd=WORKLOAD, env=env, check=True)
        seconds = time.perf_counter() - started
        loaded = loaded_driver(driver, [output / "dbt.log"], env)
        if self.loaded.setdefault(driver, loaded) != loaded:
            raise RuntimeError(f"dbt loaded {loaded} instead of {self.loaded[driver]}")
        return seconds

    def sample(self, round_number: int, driver: str) -> Sample:
        name = f"round-{round_number}-{driver}"
        dataset = f"bigquery_adbc_perf_{self.run_id}_r{round_number}_{driver}"
        section(f"Round {round_number}: {driver} driver ({dataset})")
        with owned_datasets(self.client, [dataset]):
            if self.args.existing:
                note("create the tables (not timed)")
                self.run_dbt(f"{name}-prepare", driver, "run", "--full-refresh", dataset=dataset)
            started = datetime.now(UTC)
            wall_seconds = self.run_dbt(name, driver, "build", "--full-refresh", dataset=dataset)
            sample = Sample(round_number, driver, wall_seconds, self.warehouse_seconds(name, started))
        note(f"{wall_seconds:.2f} s, of which BigQuery ran jobs for {sample.warehouse_seconds:.2f} s")
        return sample

    def warehouse_seconds(self, name: str, started: datetime) -> float:
        """The time between the first job's start and the last one's end, requiring the workload's jobs."""
        models = self.args.models + 1
        expected = {"CREATE_TABLE_AS_SELECT": models, "SELECT": 2 * models}
        sql = f"""
            select statement_type, start_time, end_time, cache_hit
            from `region-{self.client.location}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
            where creation_time > @started and state = 'DONE' and strpos(query, @comment) > 0
        """
        parameters = [
            # The margin absorbs clock skew between this host and BigQuery.
            bigquery.ScalarQueryParameter("started", "TIMESTAMP", started - timedelta(minutes=1)),
            bigquery.ScalarQueryParameter("comment", "STRING", f"/* bigquery-adbc performance {self.run_id} {name} */"),
        ]
        jobs: list[Any] = []
        # The view lags behind the jobs.
        for _ in range(8):
            config = bigquery.QueryJobConfig(query_parameters=parameters)
            jobs = list(self.client.query(sql, job_config=config).result())
            if Counter(job.statement_type for job in jobs) == expected:
                break
            time.sleep(1)
        else:
            found = dict(Counter(job.statement_type for job in jobs))
            raise RuntimeError(f"BigQuery lists the jobs {found}, expected {expected}")
        if any(job.cache_hit for job in jobs):
            raise RuntimeError("BigQuery answered jobs from its cache")
        return (max(job.end_time for job in jobs) - min(job.start_time for job in jobs)).total_seconds()


def summarize(samples: list[Sample]) -> None:
    section("Wall time")
    walls: dict[str, dict[int, float]] = {}
    for sample in samples:
        walls.setdefault(sample.driver, {})[sample.round] = sample.wall_seconds
    for driver, by_round in walls.items():
        warehouse = statistics.median(s.warehouse_seconds for s in samples if s.driver == driver)
        times = by_round.values()
        note(
            f"{driver:<10}median {statistics.median(times):.2f} s ({min(times):.2f}-{max(times):.2f}), "
            f"BigQuery {warehouse:.2f} s"
        )
    if len(walls) == 2:
        reference, local = walls["foundry"], walls["local"]
        ratio = statistics.median(local[number] / reference[number] for number in reference)
        note(f"median of each round's local/foundry ratio: {ratio:.3f}")


def positive(value: str) -> int:
    if (number := int(value)) < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=positive, default=3)
    parser.add_argument("--models", type=positive, default=12)
    parser.add_argument("--rows", type=positive, default=50_000)
    parser.add_argument("--threads", type=positive, default=8)
    parser.add_argument(
        "--mode",
        choices=("both", "canonical", "foundry", "local"),
        default="both",
        help="both compares dbt's Foundry driver with this repository's",
    )
    parser.add_argument("--existing", action="store_true", help="create the tables before each timed build")
    parser.add_argument("--dbt-archive", type=Path, help="use this tools/dbt-build archive instead of building one")
    parser.add_argument("--local-library", type=Path, help="replace the driver library in the dbt build")
    args = parser.parse_args()
    if args.local_library and args.mode not in ("both", "local"):
        parser.error("--local-library requires --mode both or --mode local")
    return args


def main() -> None:
    args = parse_args()
    client = bigquery.Client(project=require_project(), location=os.environ.get("DBT_BIGQUERY_LOCATION", "US"))
    dbt = install_dbt(args.dbt_archive, PROJECT_DIR / ".cache" / "dbt" / "performance")
    if args.local_library:
        # A release build downloads its driver instead.
        if not dbt.bundled_driver.is_file():
            raise RuntimeError("--local-library requires a dbt build that loads its packaged library")
        shutil.copy2(args.local_library, dbt.bundled_driver)
    write_workload(args.models, args.rows)
    benchmark = Benchmark(client, dbt, args)
    drivers = ["foundry", "local"] if args.mode == "both" else [args.mode]
    for driver in drivers:
        section(f"Download and connect with the {driver} driver (not timed)")
        benchmark.run_dbt(f"warm-{driver}", driver, "debug", "--connection")
    samples = [
        benchmark.sample(number, driver)
        for number in range(1, args.rounds + 1)
        # Alternate which driver goes first.
        for driver in (drivers if number % 2 else reversed(drivers))
    ]
    results = {
        "dbt": dbt.version,
        "drivers": benchmark.loaded,
        "options": vars(args),
        "samples": [asdict(sample) for sample in samples],
    }
    output = benchmark.results / "results.json"
    output.write_text(json.dumps(results, indent=2, default=str) + "\n")
    summarize(samples)
    note(f"samples: {output}")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError, GoogleAPICallError) as error:
        raise SystemExit(f"benchmark failed: {error}") from error
