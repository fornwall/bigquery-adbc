#!/usr/bin/env python3
"""Run a test command on a fresh BigQuery emulator.

Usage: run-emulator-tests.py COMMAND [ARGUMENT...]

ADBC_BIGQUERY_EMULATOR_BIN names an emulator that takes `serve --host --port --grpc-port --project
--log-requests` and prints `REST listening on <URL>` and `Storage gRPC listening on <host:port>`.
The command runs with the endpoints in its environment. The emulator has the datasets that the
tests expect: `sq_scratch`, and `country_code_iso` as in BigQuery's public US and EU datasets.
"""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

FIXTURE = Path(__file__).resolve().parents[1] / "tests/fixtures/country_code_iso.json"
PUBLIC_PROJECT = "bigquery-public-data"


def endpoints(server: subprocess.Popen[bytes], log: Path) -> tuple[str, str]:
    deadline = time.monotonic() + 30
    while server.poll() is None and time.monotonic() < deadline:
        output = log.read_text(encoding="utf-8", errors="replace")
        rest = re.search(r"^REST listening on (\S+)\s*\n", output, re.MULTILINE)
        storage = re.search(r"^Storage gRPC listening on (\S+)\s*\n", output, re.MULTILINE)
        if rest and storage:
            return rest[1], f"http://{storage[1]}"
        time.sleep(0.1)
    raise RuntimeError("the emulator did not start")


def create_datasets(rest: str, project: str) -> None:
    # A proxy from the environment must not see requests to the emulator.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def post(path: str, body: dict[str, object]) -> None:
        url = f"{rest}/bigquery/v2/projects/{path}"
        request = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"})
        with opener.open(request, timeout=10) as response:
            if errors := json.load(response).get("insertErrors"):
                raise RuntimeError(f"the emulator refused the fixture rows: {errors}")

    def create_dataset(project: str, dataset: str, location: str) -> None:
        reference = {"projectId": project, "datasetId": dataset}
        post(f"{project}/datasets", {"datasetReference": reference, "location": location})

    create_dataset(project, "sq_scratch", "US")
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    names = [field["name"] for field in fixture["schema"]["fields"]]
    rows = [{"json": dict(zip(names, row, strict=True))} for row in fixture["rows"]]
    for dataset, location in (("utility_us", "US"), ("utility_eu", "EU")):
        create_dataset(PUBLIC_PROJECT, dataset, location)
        reference = {"projectId": PUBLIC_PROJECT, "datasetId": dataset, "tableId": "country_code_iso"}
        tables = f"{PUBLIC_PROJECT}/datasets/{dataset}/tables"
        post(tables, {"tableReference": reference, "schema": fixture["schema"]})
        post(f"{tables}/country_code_iso/insertAll", {"rows": rows})


def main() -> int:
    command = sys.argv[1:]
    if not command or command[0] in {"-h", "--help"}:
        print(__doc__, file=sys.stderr)
        return 2
    emulator = os.environ["ADBC_BIGQUERY_EMULATOR_BIN"]
    project = os.environ["BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT"]
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))

    with tempfile.TemporaryDirectory() as directory:
        log = Path(directory, "emulator.log")
        arguments = ["serve", "--host", "127.0.0.1", "--port", "0", "--grpc-port", "0", "--log-requests"]
        arguments += ["--project", project, "--project", PUBLIC_PROJECT]
        with log.open("wb") as output:
            server = subprocess.Popen([emulator, *arguments], stdout=output, stderr=subprocess.STDOUT)
        succeeded = False
        try:
            rest, storage = endpoints(server, log)
            create_datasets(rest, project)
            environment = {
                **os.environ,
                "ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT": rest,
                "ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT": storage,
            }
            status = subprocess.run(command, env=environment, check=False).returncode
            succeeded = status == 0
            return status
        finally:
            server.kill()
            server.wait()
            if not succeeded:
                print(">> end of the emulator's log:", file=sys.stderr)
                print(log.read_text(encoding="utf-8", errors="replace")[-65536:], file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
