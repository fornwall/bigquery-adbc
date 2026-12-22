"""Offline tests that a run deletes its datasets however it ends, and knows which driver it tested."""

from __future__ import annotations

import signal
import tempfile
import unittest
from collections.abc import Callable
from contextlib import nullcontext
from pathlib import Path
from unittest import mock

from google.api_core.exceptions import ServiceUnavailable

from common import loaded_driver, owned_datasets

NAMES = ["first", "second"]


class FakeBigQuery:
    project = "project"
    location = "US"

    def __init__(self) -> None:
        self.datasets: set[str] = set()
        self.undeletable = ""

    def create_dataset(self, dataset: mock.Mock) -> None:
        self.datasets.add(dataset.dataset_id)

    def delete_dataset(self, path: str, *, delete_contents: bool, not_found_ok: bool) -> None:
        # A second Ctrl-C that arrives during the cleanup.
        signal.raise_signal(signal.SIGINT)
        name = path.removeprefix("project.")
        if name == self.undeletable:
            raise ServiceUnavailable("try later")
        self.datasets.remove(name)


class OwnedDatasetsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.client = FakeBigQuery()
        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGINT, signal.SIGTERM)}
        self.addCleanup(lambda: self.assertEqual({s: signal.getsignal(s) for s in handlers}, handlers))

    def test_datasets_are_deleted_however_the_run_ends(self) -> None:
        def fail() -> None:
            raise RuntimeError("a check failed")

        ends: list[tuple[Callable[[], None], type[BaseException] | None, str]] = [
            (lambda: None, None, ""),
            (fail, RuntimeError, "a check failed"),
            (lambda: signal.raise_signal(signal.SIGINT), SystemExit, "130"),
            (lambda: signal.raise_signal(signal.SIGTERM), SystemExit, "143"),
        ]
        for end, error, message in ends:
            outcome = self.assertRaisesRegex(error, message) if error else nullcontext()
            with self.subTest(message=message), outcome, owned_datasets(self.client, NAMES):
                self.assertEqual(self.client.datasets, set(NAMES))
                end()
            self.assertEqual(self.client.datasets, set())

    def test_a_leaked_dataset_fails_a_run_that_passed_but_hides_no_error(self) -> None:
        self.client.undeletable = "first"
        with self.assertRaisesRegex(RuntimeError, "first remain in project"), owned_datasets(self.client, NAMES):
            pass
        self.assertEqual(self.client.datasets, {"first"})
        with self.assertRaisesRegex(RuntimeError, "a check failed"), owned_datasets(self.client, NAMES):
            raise RuntimeError("a check failed")


class LoadedDriverTest(unittest.TestCase):
    def test_a_run_accepts_only_its_own_driver(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            libraries = {
                "local": ("bigquery_adbc 1", root / "libadbc_driver_bigquery_adbc-1.so"),
                "canonical": ("bigquery 1", root / "libadbc_driver_bigquery-1.so"),
                "foundry": ("bigquery_foundry 1", root / "libadbc_driver_bigquery_foundry-1.so"),
            }
            log = root / "dbt.log"
            for logged, (resolution, library) in libraries.items():
                library.touch()
                log.write_text(f"00:44:54.436238 [debug]: BigQuery driver resolved: {resolution}\n")
                for tested in libraries:
                    outcome = nullcontext() if tested == logged else self.assertRaisesRegex(RuntimeError, "instead")
                    with self.subTest(logged=logged, tested=tested), outcome:
                        loaded = loaded_driver(tested, [log], {"XDG_CACHE_HOME": directory})
                        self.assertEqual(loaded, (resolution, library))


if __name__ == "__main__":
    unittest.main()
