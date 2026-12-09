"""What the integration suite and the benchmarks share: the dbt build, its driver and their datasets."""

from __future__ import annotations

import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
from collections.abc import Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

PROJECT_DIR = Path(__file__).resolve().parent
REPO_DIR = PROJECT_DIR.parent.parent
# What dbt logs on resolving each driver. This repository's is `installed` beside a development
# build of dbt, and a release build downloads it as `bigquery_adbc`.
DRIVER_NAMES = {
    "local": ("installed", "bigquery_adbc"),
    "canonical": ("bigquery",),
    "foundry": ("bigquery_foundry",),
}


def section(message: str) -> None:
    print(f"\n==> {message}", flush=True)


def note(message: str) -> None:
    print(f"  -> {message}", flush=True)


def require_project() -> str:
    project = os.environ.get("BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT")
    if not project:
        raise RuntimeError("BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT must be set to a non-empty project ID")
    if any(c.isspace() or c in "`/?#" for c in project):
        raise RuntimeError("unsafe BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT value")
    return project


def new_run_id() -> str:
    """Names a run in its datasets, whose names and labels allow only these characters."""
    return f"{datetime.now(UTC):%Y%m%d_%H%M%S}_{os.getpid()}"


@dataclass(frozen=True)
class Dbt:
    """An unpacked tools/dbt-build archive."""

    executable: Path
    version: str

    @property
    def bundled_driver(self) -> Path:
        """The library that a development build loads. A release build has none."""
        return self.executable.parent / "lib" / "bigquery-adbc" / "libadbc_driver_bigquery.so"

    def command(self, *arguments: str, project: Path, target: Path, logs: Path) -> list[str]:
        return [
            str(self.executable),
            *arguments,
            *("--project-dir", str(project), "--profiles-dir", str(project)),
            *("--target-path", str(target), "--log-path", str(logs), "--no-version-check"),
        ]


def install_dbt(archive: Path | None, directory: Path) -> Dbt:
    """Unpack a tools/dbt-build archive, by default a new one, so that a run uses what it ships."""
    if archive is None:
        section("Build dbt with this repository's driver")
        build = [str(REPO_DIR / "tools/dbt-build/build.sh"), "--output-dir", str(PROJECT_DIR / ".cache/dbt-build")]
        output = run_command(build, check=True, stdout=subprocess.PIPE).stdout
        archive = Path(output.splitlines()[-1])
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True)
    with tarfile.open(archive) as source:
        source.extractall(directory, filter="data")
    (install,) = directory.resolve().iterdir()
    executable = install / "dbt-bigquery-adbc"
    version = subprocess.run([executable, "--version"], check=True, text=True, capture_output=True).stdout.strip()
    return Dbt(executable, version)


def run_command(command: Sequence[str], *, check: bool = False, **options) -> subprocess.CompletedProcess[str]:
    print(f"  $ {shlex.join(command)}", flush=True)
    return subprocess.run(command, check=check, text=True, **options)


def driver_environment(driver: str, cache: Path) -> dict[str, str]:
    """The environment in which dbt resolves one of DRIVER_NAMES, downloading it into its own cache."""
    env = {name: value for name, value in os.environ.items() if name != "BIGQUERY_ADBC_USE_DBT_DRIVER"}
    if driver != "local":
        env["BIGQUERY_ADBC_USE_DBT_DRIVER"] = "1"
    return env | {
        "DBT_ADBC_BIGQUERY_USE_FOUNDRY": "1" if driver == "foundry" else "0",
        "XDG_CACHE_HOME": str(cache.resolve()),
    }


def loaded_driver(driver: str, logs: Iterable[Path], env: Mapping[str, str]) -> tuple[str, Path]:
    """What dbt logged on resolving its driver, and the library, requiring one expected driver throughout."""
    resolutions = {match for log in logs for match in re.findall(r"BigQuery driver resolved: (.+)", log.read_text())}
    if len(resolutions) != 1:
        raise RuntimeError(f"expected dbt to resolve one {driver} driver, found {sorted(resolutions)}")
    (resolution,) = resolutions
    name, _, detail = resolution.partition(" ")
    if name not in DRIVER_NAMES[driver]:
        raise RuntimeError(f"dbt resolved {resolution!r} instead of the {driver} driver")
    if name == "installed":
        libraries = [Path(detail)]
    else:
        libraries = list(Path(env["XDG_CACHE_HOME"]).rglob(f"libadbc_driver_{name}-{detail}.so"))
    if len(libraries) != 1 or not libraries[0].is_file():
        raise RuntimeError(f"expected one library for {resolution!r}, found {libraries}")
    return resolution, libraries[0]


@contextmanager
def owned_datasets(client: bigquery.Client, names: Sequence[str], *, run_id: str, keep: bool) -> Generator[None]:
    """Create this run's datasets and delete them when it ends: on success, failure, Ctrl-C or SIGTERM."""
    signals = (signal.SIGINT, signal.SIGTERM)

    def finish_uninterrupted() -> None:
        for signum in signals:
            signal.signal(signum, signal.SIG_IGN)

    def stop(signum: int, _frame: object) -> None:
        # A second Ctrl-C must not end the cleanup halfway.
        finish_uninterrupted()
        raise SystemExit(128 + signum)

    previous = {signum: signal.signal(signum, stop) for signum in signals}
    leaked = False
    try:
        for name in names:
            dataset = bigquery.Dataset(f"{client.project}.{name}")
            dataset.location = client.location
            dataset.labels = {"bigquery_adbc": "dbt_integration", "run_id": run_id}
            client.create_dataset(dataset)
        yield
    finally:
        finish_uninterrupted()
        if keep:
            note(f"kept {', '.join(names)} in {client.project}")
        else:
            # Every name, because a creation that failed here can still have reached BigQuery.
            for name in names:
                try:
                    delete_owned_dataset(client, f"{client.project}.{name}", run_id)
                except Exception as error:  # noqa: BLE001 - the other datasets must still be deleted
                    leaked = True
                    print(f"failed to delete the dataset {client.project}.{name}: {error}", file=sys.stderr)
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    # Not reached when the run itself failed, whose error must stay the one reported.
    if leaked:
        raise RuntimeError("the checks passed, but datasets remain in BigQuery")


def delete_owned_dataset(client: bigquery.Client, name: str, run_id: str) -> None:
    """Delete a dataset and its contents if it carries this run's label."""
    try:
        dataset = client.get_dataset(name)
    except NotFound:
        return
    if dataset.labels.get("run_id") != run_id:
        raise RuntimeError(f"it is not labelled as created by run {run_id}")
    client.delete_dataset(dataset, delete_contents=True, not_found_ok=True)
