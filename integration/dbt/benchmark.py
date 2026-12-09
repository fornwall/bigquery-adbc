"""Benchmark this repository's BigQuery driver against dbt's own drivers on the patched dbt build.

Every driver runs on the same tools/dbt-build binary at its pinned dbt commit: this repository's
driver loads from the build, and BIGQUERY_ADBC_USE_DBT_DRIVER selects dbt's Foundry or canonical
driver as stock dbt resolves them.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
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
    REPO_DIR,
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

GENERATED_DIR = PROJECT_DIR / "target" / "performance" / "workload"
RESULTS_DIR = PROJECT_DIR / "logs" / "performance"
_JOB_METRIC_POLLS = 8
_JOB_METRIC_POLL_SECONDS = 1.0


@dataclass(frozen=True)
class JobMetrics:
    count: int
    service_seconds: float
    warehouse_span_seconds: float
    total_slot_ms: int
    statement_types: dict[str, int]
    cache_hits: int


@dataclass(frozen=True)
class DriverArtifact:
    # What dbt logs after "BigQuery driver resolved: ", such as `bigquery_foundry <version>`.
    resolution: str
    path: str
    sha256: str


@dataclass(frozen=True)
class Sample:
    round: int
    mode: str
    wall_seconds: float
    jobs: JobMetrics

    @property
    def jobs_per_second(self) -> float:
        return self.jobs.count / self.wall_seconds

    @property
    def client_envelope_seconds(self) -> float:
        """Time outside the span from the first job start to the last job end."""
        return max(0.0, self.wall_seconds - self.jobs.warehouse_span_seconds)


def write_workload(model_count: int, row_count: int) -> None:
    if GENERATED_DIR.exists():
        # Generated under target/; holds no user files.
        shutil.rmtree(GENERATED_DIR)
    models = GENERATED_DIR / "models"
    models.mkdir(parents=True, exist_ok=True)

    (GENERATED_DIR / "dbt_project.yml").write_text(
        """name: bigquery_adbc_performance
version: '1.0.0'
config-version: 2
profile: bigquery_adbc_performance
model-paths: [models]
target-path: target
clean-targets: [target, logs]
query-comment: "bigquery-adbc performance {{ env_var('DBT_PERF_RUN_ID') }}"
"""
    )
    (GENERATED_DIR / "profiles.yml").write_text(
        """bigquery_adbc_performance:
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
"""
    )
    (models / "base_events.sql").write_text(
        f"""{{{{ config(
    materialized='table',
    partition_by={{'field': 'event_date', 'data_type': 'date'}},
    cluster_by=['group_id'],
    tags=['performance']
) }}}}

select
    event_id,
    mod(event_id, 97) as group_id,
    date_add(date '2020-01-01', interval mod(event_id, 31) day) as event_date
from unnest(generate_array(1, {row_count})) as event_id
"""
    )

    # Each model's unique key, which gets not_null and unique data tests.
    keys = {"base_events": "event_id"}
    for index in range(1, model_count + 1):
        name = f"metric_{index:03d}"
        (models / f"{name}.sql").write_text(
            f"""{{{{ config(materialized='table', tags=['performance']) }}}}

select
    format('%03d|%s', group_id, cast(event_date as string)) as metric_key,
    group_id,
    event_date,
    count(*) as row_count,
    sum(event_id * {index}) as weighted_sum
from {{{{ ref('base_events') }}}}
group by group_id, event_date
"""
        )
        keys[name] = "metric_key"

    (models / "schema.yml").write_text(
        "version: 2\n\nmodels:\n"
        + "".join(
            f"  - name: {model}\n    columns:\n      - name: {key}\n        data_tests: [not_null, unique]\n"
            for model, key in keys.items()
        )
    )


def benchmark_environment(driver: str) -> dict[str, str]:
    return driver_environment(driver, PROJECT_DIR / ".cache" / "performance" / driver)


def run_dbt(dbt: Dbt, *arguments: str, output: Path, env: dict[str, str]) -> None:
    output.mkdir(parents=True)
    command = dbt.command(*arguments, project=GENERATED_DIR, target=output / "target", logs=output)
    run_command(command, cwd=GENERATED_DIR, env=env, check=True)


def find_driver(driver: str, output: Path, env: dict[str, str]) -> DriverArtifact:
    """The driver that the dbt invocation in `output` loaded."""
    resolution, path = loaded_driver(driver, [output / "dbt.log"], env)
    with path.open("rb") as library:
        return DriverArtifact(resolution, str(path), hashlib.file_digest(library, "sha256").hexdigest())


def collect_job_metrics(
    client: bigquery.Client,
    *,
    dataset: str,
    sample_id: str,
    expected_statements: dict[str, int],
    started: datetime,
    finished: datetime,
) -> JobMetrics:
    sql = f"""
        select start_time, end_time, total_slot_ms, statement_type, cache_hit
        from `region-{client.location}`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        where project_id = @project
          and creation_time between @started and @finished
          and (
            destination_table.dataset_id = @dataset
            or strpos(coalesce(query, ''), @dataset) > 0
          )
          and job_type = 'QUERY'
          and state = 'DONE'
          and strpos(coalesce(query, ''), @query_comment) > 0
    """
    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("project", "STRING", client.project),
            bigquery.ScalarQueryParameter("dataset", "STRING", dataset),
            bigquery.ScalarQueryParameter("query_comment", "STRING", f"/* bigquery-adbc performance {sample_id} */"),
            bigquery.ScalarQueryParameter("started", "TIMESTAMP", started - timedelta(seconds=2)),
            # Unpadded: the signature query runs right after dbt returns and must not be counted.
            bigquery.ScalarQueryParameter("finished", "TIMESTAMP", finished),
        ]
    )

    # A stable count can still be a partial view of this known workload.
    # Wait for every expected job and the timing data used in the report.
    rows: list[Any] = []
    statement_types: Counter[str] = Counter()
    incomplete = 0
    for attempt in range(_JOB_METRIC_POLLS):
        rows = list(client.query(sql, job_config=config).result())
        statement_types = Counter(row.statement_type or "UNKNOWN" for row in rows)
        incomplete = sum(row.start_time is None or row.end_time is None or row.total_slot_ms is None for row in rows)
        if statement_types == expected_statements and not incomplete:
            break
        if attempt < _JOB_METRIC_POLLS - 1:
            time.sleep(_JOB_METRIC_POLL_SECONDS)
    else:
        raise RuntimeError(
            f"job metadata for {dataset} is incomplete after {_JOB_METRIC_POLLS} reads "
            f"{_JOB_METRIC_POLL_SECONDS}s apart: expected {expected_statements}, "
            f"found {dict(statement_types)}, with {incomplete} jobs missing timing data"
        )

    return JobMetrics(
        count=len(rows),
        service_seconds=sum((row.end_time - row.start_time).total_seconds() for row in rows),
        warehouse_span_seconds=(
            max(row.end_time for row in rows) - min(row.start_time for row in rows)
        ).total_seconds(),
        total_slot_ms=sum(row.total_slot_ms for row in rows),
        statement_types=dict(sorted(statement_types.items())),
        cache_hits=sum(row.cache_hit is True for row in rows),
    )


def warehouse_signature(client: bigquery.Client, *, dataset: str, model_count: int) -> dict[str, int]:
    path = f"{client.project}.{dataset}"
    metric_parts = [
        f"select row_count, weighted_sum from `{path}.metric_{index:03d}`" for index in range(1, model_count + 1)
    ]
    sql = f"""
        with metrics as (
          {" union all ".join(metric_parts)}
        )
        select
          (select count(*) from `{path}.base_events`) as base_rows,
          (select sum(event_id) from `{path}.base_events`) as base_id_sum,
          (select count(*) from metrics) as metric_rows,
          (select sum(row_count) from metrics) as represented_rows,
          (select sum(weighted_sum) from metrics) as weighted_sum
    """
    row = next(iter(client.query(sql).result()))
    # Row.items() provides field names; iterating a BigQuery Row yields values alone.
    return {key: int(value) for key, value in row.items()}


def run_sample(
    *,
    client: bigquery.Client,
    dbt: Dbt,
    mode: str,
    round_number: int,
    dataset: str,
    run_id: str,
    args: argparse.Namespace,
    artifact: DriverArtifact,
) -> Sample:
    sample_id = f"{run_id}-r{round_number}-{mode}"
    env = benchmark_environment(mode) | {
        "DBT_BIGQUERY_LOCATION": client.location,
        "DBT_BIGQUERY_SCHEMA": dataset,
        "DBT_PERF_THREADS": str(args.threads),
        "DBT_PERF_RUN_ID": sample_id,
    }
    output = RESULTS_DIR / run_id / f"round-{round_number}-{mode}"
    section(f"Round {round_number}: {mode} driver ({dataset})")
    with owned_datasets(client, [dataset], run_id=run_id, keep=args.keep_datasets):
        if args.existing:
            note("create existing relations (not timed)")
            prepare = env | {"DBT_PERF_RUN_ID": f"{sample_id}-prepare"}
            run_dbt(dbt, "run", "--full-refresh", output=output / "prepare", env=prepare)

        started = datetime.now(UTC)
        start_clock = time.perf_counter()
        run_dbt(dbt, "build", "--full-refresh", output=output / "build", env=env)
        wall_seconds = time.perf_counter() - start_clock
        finished = datetime.now(UTC)
        if find_driver(mode, output / "build", env) != artifact:
            raise RuntimeError(f"dbt changed the {mode} driver during the benchmark")

        jobs = collect_job_metrics(
            client,
            dataset=dataset,
            sample_id=sample_id,
            expected_statements={"CREATE_TABLE_AS_SELECT": args.models + 1, "SELECT": 2 * (args.models + 1)},
            started=started,
            finished=finished,
        )
        if jobs.cache_hits:
            raise RuntimeError(f"benchmark jobs include {jobs.cache_hits} cache hits; expected none")
        signature = warehouse_signature(client, dataset=dataset, model_count=args.models)
    base_sum = args.rows * (args.rows + 1) // 2
    expected_signature = {
        "base_rows": args.rows,
        "base_id_sum": base_sum,
        "metric_rows": args.models * min(args.rows, 97 * 31),
        "represented_rows": args.models * args.rows,
        "weighted_sum": base_sum * args.models * (args.models + 1) // 2,
    }
    if signature != expected_signature:
        raise RuntimeError(f"unexpected warehouse result for {mode}: {signature!r} != {expected_signature!r}")
    sample = Sample(round=round_number, mode=mode, wall_seconds=wall_seconds, jobs=jobs)
    note(
        f"{wall_seconds:.2f}s wall, {jobs.count} jobs, {jobs.warehouse_span_seconds:.2f}s warehouse span, "
        f"{sample.jobs_per_second:.2f} jobs/s"
    )
    return sample


def summarize(samples: list[Sample]) -> None:
    section("Effective dbt performance")
    print("driver    median wall   range             jobs/s   warehouse span   client envelope")
    by_mode = {
        mode: [sample for sample in samples if sample.mode == mode] for mode in ("foundry", "canonical", "local")
    }
    for mode, mode_samples in by_mode.items():
        if not mode_samples:
            continue
        walls = [sample.wall_seconds for sample in mode_samples]
        rates = [sample.jobs_per_second for sample in mode_samples]
        spans = [sample.jobs.warehouse_span_seconds for sample in mode_samples]
        envelopes = [sample.client_envelope_seconds for sample in mode_samples]
        print(
            f"{mode:<10}{statistics.median(walls):>10.2f}s   "
            f"{min(walls):>6.2f}-{max(walls):<6.2f}s   "
            f"{statistics.median(rates):>6.2f}   "
            f"{statistics.median(spans):>10.2f}s   "
            f"{statistics.median(envelopes):>10.2f}s"
        )

    local = {sample.round: sample for sample in by_mode["local"]}
    for reference in ("foundry", "canonical"):
        reference_samples = {sample.round: sample for sample in by_mode[reference]}
        paired = [
            local[index].wall_seconds / reference_samples[index].wall_seconds
            for index in reference_samples.keys() & local.keys()
        ]
        if paired:
            ratio = statistics.median(paired)
            direction = "lower" if ratio < 1 else "higher"
            percent = abs(1 - ratio) * 100
            note(f"local/{reference} paired median: {ratio:.3f} ({percent:.1f}% {direction} wall time)")
    note("Lower wall time and higher jobs/s are better; no performance threshold is enforced.")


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
    parser.add_argument("--keep-datasets", action="store_true")
    parser.add_argument(
        "--existing", action="store_true", help="create the relations with dbt run before each timed build"
    )
    parser.add_argument(
        "--dbt-archive",
        type=Path,
        help="use an existing tools/dbt-build archive instead of building one",
    )
    parser.add_argument(
        "--local-library",
        type=Path,
        help="replace the dbt build's driver library with a saved release shared library",
    )
    args = parser.parse_args()
    if args.local_library is not None and args.mode not in ("both", "local"):
        parser.error("--local-library requires --mode both or --mode local")
    return args


def main() -> None:
    args = parse_args()
    client = bigquery.Client(project=require_project(), location=os.environ.get("DBT_BIGQUERY_LOCATION", "US"))
    dbt = install_dbt(args.dbt_archive, PROJECT_DIR / ".cache" / "dbt" / "performance")
    if args.local_library is not None:
        # A release build downloads its driver instead.
        if not dbt.bundled_driver.is_file():
            raise RuntimeError("--local-library requires a dbt build that loads its packaged library")
        shutil.copy2(args.local_library, dbt.bundled_driver)

    run_id = new_run_id()
    modes = ["foundry", "local"] if args.mode == "both" else [args.mode]
    section("dbt BigQuery driver benchmark")
    note(dbt.version)
    note(
        f"{args.models + 1} models, {2 * (args.models + 1)} data tests, "
        f"{args.rows:,} generated base rows, {args.threads} threads, {args.rounds} rounds"
    )
    note(f"{'existing relations' if args.existing else 'empty dataset'} before each timed build")
    write_workload(args.models, args.rows)

    artifacts = {}
    for mode in modes:
        section(f"Warm the {mode} driver and verify the connection (not timed)")
        output = RESULTS_DIR / run_id / f"warm-{mode}"
        env = benchmark_environment(mode) | {
            "DBT_BIGQUERY_LOCATION": client.location,
            "DBT_BIGQUERY_SCHEMA": "unused",
            "DBT_PERF_THREADS": str(args.threads),
            "DBT_PERF_RUN_ID": run_id,
        }
        run_dbt(dbt, "debug", "--connection", output=output, env=env)
        artifacts[mode] = find_driver(mode, output, env)
        note(f"{artifacts[mode].resolution} ({artifacts[mode].sha256[:12]})")

    samples = [
        run_sample(
            client=client,
            dbt=dbt,
            mode=mode,
            round_number=index + 1,
            dataset=f"bigquery_adbc_perf_{run_id}_r{index + 1}_{mode}",
            run_id=run_id,
            args=args,
            artifact=artifacts[mode],
        )
        for index in range(args.rounds)
        # Alternate which driver goes first.
        for mode in (reversed(modes) if index % 2 else modes)
    ]

    def git(*arguments: str) -> str:
        return subprocess.run(["git", *arguments], cwd=REPO_DIR, check=True, text=True, capture_output=True).stdout

    results = {
        "dbt_version": dbt.version,
        "drivers": {mode: asdict(artifact) for mode, artifact in artifacts.items()},
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "git_revision": git("rev-parse", "HEAD").strip(),
            "git_status": git("status", "--short").splitlines(),
            "project": client.project,
            "location": client.location,
        },
        "configuration": vars(args),
        "samples": [
            asdict(sample)
            | {
                "jobs_per_second": sample.jobs_per_second,
                "client_envelope_seconds": sample.client_envelope_seconds,
            }
            for sample in samples
        ],
    }
    output = RESULTS_DIR / run_id / "results.json"
    output.write_text(json.dumps(results, indent=2, sort_keys=True, default=str) + "\n")
    summarize(samples)
    note(f"raw results: {output}")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError, GoogleAPICallError) as error:
        raise SystemExit(f"benchmark failed: {error}") from error
