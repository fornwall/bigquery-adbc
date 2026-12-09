"""Offline tests of how the suite owns its datasets and refuses a run that proves nothing."""

from __future__ import annotations

import json
import os
import signal
import tempfile
import unittest
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from unittest import mock

from google.api_core.exceptions import NotFound, ServiceUnavailable

import checks
from common import DRIVER_NAMES, driver_environment, loaded_driver, owned_datasets


class FakeBigQuery:
    """Datasets by name, as the few client methods `owned_datasets` calls see them."""

    project = "project"
    location = "US"

    def __init__(self) -> None:
        self.datasets: dict[str, mock.Mock] = {}
        self.undeletable: set[str] = set()

    def create_dataset(self, dataset: mock.Mock) -> None:
        self.datasets[f"project.{dataset.dataset_id}"] = dataset

    def get_dataset(self, name: str) -> mock.Mock:
        if name not in self.datasets:
            raise NotFound(name)
        return self.datasets[name]

    def delete_dataset(self, dataset: mock.Mock, **_options: object) -> None:
        # A second Ctrl-C that arrives during the cleanup.
        signal.raise_signal(signal.SIGINT)
        if dataset.dataset_id in self.undeletable:
            raise ServiceUnavailable("try later")
        del self.datasets[f"project.{dataset.dataset_id}"]


class OwnedDatasetsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.client = FakeBigQuery()
        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGINT, signal.SIGTERM)}
        self.addCleanup(lambda: self.assertEqual({s: signal.getsignal(s) for s in handlers}, handlers))

    def owned(self, *, keep: bool = False) -> AbstractContextManager[None]:
        return owned_datasets(self.client, ["first", "second"], run_id="run", keep=keep)

    def test_datasets_are_labelled_and_deleted_however_the_run_ends(self) -> None:
        def fail() -> None:
            raise RuntimeError("a check failed")

        for end, raised, message in (
            (lambda: None, None, ""),
            (fail, RuntimeError, "a check failed"),
            (lambda: signal.raise_signal(signal.SIGINT), SystemExit, "130"),
            (lambda: signal.raise_signal(signal.SIGTERM), SystemExit, "143"),
        ):
            with self.subTest(message=message):
                outcome = self.assertRaisesRegex(raised, message) if raised else nullcontext()
                with outcome, self.owned():
                    labels = [dataset.labels["run_id"] for dataset in self.client.datasets.values()]
                    self.assertEqual(labels, ["run", "run"])
                    end()
                self.assertEqual(self.client.datasets, {})

    def test_keep_leaves_the_datasets(self) -> None:
        with self.owned(keep=True):
            pass
        self.assertEqual(len(self.client.datasets), 2)

    def test_a_leaked_dataset_fails_the_run_after_the_others_are_deleted(self) -> None:
        self.client.undeletable = {"first"}
        with self.assertRaisesRegex(RuntimeError, "datasets remain"), self.owned():
            pass
        self.assertEqual(list(self.client.datasets), ["project.first"])

    def test_another_runs_dataset_is_not_deleted(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "datasets remain"), self.owned():
            self.client.datasets["project.second"].labels = {"run_id": "another"}
        self.assertEqual(list(self.client.datasets), ["project.second"])


class LoadedDriverTest(unittest.TestCase):
    """A run that loaded another driver than the one it tests proves nothing."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.installed = self.root / "lib" / "bigquery-adbc" / "libadbc_driver_bigquery.so"
        self.installed.parent.mkdir(parents=True)
        self.installed.touch()
        for name in ("bigquery_adbc-1", "bigquery-1", "bigquery_foundry-1"):
            (self.root / f"libadbc_driver_{name}.so").touch()

    def load(self, driver: str, *resolutions: str) -> Path:
        log = self.root / "dbt.log"
        log.write_text("".join(f"00:44:54.436238 [debug]: BigQuery driver resolved: {r}\n" for r in resolutions))
        return loaded_driver(driver, [log], {"XDG_CACHE_HOME": str(self.root)})[1]

    def test_each_driver_is_recognized_only_as_itself(self) -> None:
        for resolution, accepted, library in (
            (f"installed {self.installed}", "local", self.installed),
            ("bigquery_adbc 1", "local", self.root / "libadbc_driver_bigquery_adbc-1.so"),
            ("bigquery 1", "canonical", self.root / "libadbc_driver_bigquery-1.so"),
            ("bigquery_foundry 1", "foundry", self.root / "libadbc_driver_bigquery_foundry-1.so"),
        ):
            # Every dbt invocation logs the resolution again.
            self.assertEqual(self.load(accepted, resolution, resolution), library)
            for driver in DRIVER_NAMES.keys() - {accepted}:
                with (
                    self.subTest(resolution=resolution, driver=driver),
                    self.assertRaisesRegex(RuntimeError, "instead"),
                ):
                    self.load(driver, resolution)

    def test_no_driver_several_or_a_missing_library_fail(self) -> None:
        for resolutions in ((), ("bigquery_adbc 1", "bigquery_adbc 2"), ("bigquery_adbc 2",), ("installed driver",)):
            with self.subTest(resolutions=resolutions), self.assertRaisesRegex(RuntimeError, "expected"):
                self.load("local", *resolutions)

    def test_the_selection_overrides_an_inherited_one(self) -> None:
        names = ("BIGQUERY_ADBC_USE_DBT_DRIVER", "DBT_ADBC_BIGQUERY_USE_FOUNDRY")
        for inherited in ("0", "1"):
            with mock.patch.dict(os.environ, dict.fromkeys(names, inherited)):
                selected = {
                    driver: tuple(driver_environment(driver, self.root).get(name) for name in names)
                    for driver in DRIVER_NAMES
                }
            self.assertEqual(selected, {"local": (None, "0"), "canonical": ("1", "0"), "foundry": ("1", "1")})


class ChecksTest(unittest.TestCase):
    """dbt's exit status alone must not hide lost, skipped or failed coverage."""

    def test_nodes_must_all_run_and_succeed(self) -> None:
        def results(**statuses: str) -> dict[str, dict]:
            return {f"{name}.project.node": {"status": status} for name, status in statuses.items()}

        expected = {"model": 1, "test": 1, "source": 1}
        checks.check_nodes(results(model="success", test="pass", source="Pass"), expected)
        checks.check_nodes({checks.EPHEMERAL_MODEL: {"status": "skipped"}}, {"model": 1})
        for wrong in (
            {},
            results(model="success", test="pass"),
            results(model="success", test="pass", source="Pass", seed="success"),
            results(model="skipped", test="pass", source="Pass"),
            results(model="success", test="warn", source="Pass"),
            results(model="success", test="pass", source="Runtime Error"),
        ):
            with self.subTest(wrong=wrong), self.assertRaisesRegex(RuntimeError, "nodes"):
                checks.check_nodes(wrong, expected)

    def test_persisted_descriptions_must_reach_nested_columns(self) -> None:
        def field(name: str, description: str | None, *fields: mock.Mock) -> mock.Mock:
            result = mock.Mock(description=description, fields=fields)
            result.name = name
            return result

        node = {
            "config": {"persist_docs": {"relation": True, "columns": True}},
            "relation_name": "`project`.`dataset`.`table`",
            "description": "A table.",
            "columns": {"outer": {"description": ""}, "outer.inner": {"description": "A field."}},
        }
        client = mock.Mock()
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "manifest.json"
            manifest.write_text(json.dumps({"nodes": {"model": node}}))
            for description, inner, succeeds in (
                ("A table.", field("inner", "A field."), True),
                (None, field("inner", "A field."), False),
                ("A table.", field("inner", None), False),
                ("A table.", field("other", "A field."), False),
            ):
                schema = [field("outer", None, inner)]
                client.get_table.return_value = mock.Mock(table_id="table", description=description, schema=schema)
                outcome = nullcontext() if succeeds else self.assertRaisesRegex(RuntimeError, "description")
                with self.subTest(description=description, inner=inner), outcome:
                    checks.check_descriptions(client, manifest, ["model", "test"])
        client.get_table.assert_called_with("project.dataset.table")

    def test_a_driver_warning_or_an_untaken_read_path_is_a_problem(self) -> None:
        prefix = "2026-11-05T14:23:45.123Z [bigquery-adbc] "
        events = [
            f"{prefix}DEBUG fetching further REST pages of BigQuery job project.US.job-1",
            f"{prefix}DEBUG reading BigQuery job project.US.job-2 through Storage Read",
        ]
        warning = f"{prefix}WARN reading BigQuery results over REST: Storage Read unavailable"
        self.assertEqual(checks.driver_problems("\n".join(events)), [])
        self.assertEqual(checks.driver_problems("\n".join([*events, warning])), [warning])
        self.assertEqual(len(checks.driver_problems(events[0])), 1)


if __name__ == "__main__":
    unittest.main()
