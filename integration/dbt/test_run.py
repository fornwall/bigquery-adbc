"""Regression tests for dbt runs that could otherwise report success without valid coverage."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tarfile
import tempfile
import unittest
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import ClassVar
from unittest import mock

from google.api_core.exceptions import NotFound, ServiceUnavailable

import benchmark
from run import (
    DBT_EXECUTABLE,
    DBT_IDENTIFIER,
    EPHEMERAL_UNIQUE_ID,
    LIBRARY_NAME,
    NESTED_COLUMN_DESCRIPTIONS,
    READ_PATH_EVENTS,
    BuiltDriver,
    assert_adapter_response_contract,
    assert_canonical_incremental_adapter_response,
    assert_dbt_driver_resolution,
    assert_local_driver_resolution,
    assert_nested_persist_docs,
    assert_nodes_ran,
    assert_python_model_submission,
    built_driver,
    checked_phase_command,
    dbt_command,
    driver_warnings,
    failing_dbt_command,
    install_dbt,
    owned_datasets,
)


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


class NestedPersistDocsTest(unittest.TestCase):
    @staticmethod
    def check(descriptions: dict[str, str | None]) -> None:
        client = mock.Mock()
        client.query.return_value.result.return_value = [
            mock.Mock(field_path=path, description=description) for path, description in descriptions.items()
        ]
        assert_nested_persist_docs(client, "project", "dataset")

    def test_complete_descriptions_pass(self) -> None:
        self.check(dict(NESTED_COLUMN_DESCRIPTIONS))

    def test_missing_absent_or_wrong_descriptions_fail(self) -> None:
        for path in NESTED_COLUMN_DESCRIPTIONS:
            missing = {key: value for key, value in NESTED_COLUMN_DESCRIPTIONS.items() if key != path}
            changed = [{**NESTED_COLUMN_DESCRIPTIONS, path: value} for value in (None, "", "wrong description")]
            for descriptions in (missing, *changed):
                with (
                    self.subTest(descriptions=descriptions),
                    self.assertRaisesRegex(RuntimeError, f"{path} description is .*expected"),
                ):
                    self.check(descriptions)


class DriverDiagnosticsTest(unittest.TestCase):
    def test_timestamped_driver_events_are_recognized(self) -> None:
        prefix = "2026-11-05T14:23:45.123Z [bigquery-adbc] "
        paths = [
            prefix + "DEBUG fetching further REST pages of BigQuery job project.US.job-1",
            prefix + "DEBUG reading BigQuery job project.US.job-2 through Storage Read",
        ]
        warnings = [
            prefix + "WARN reading BigQuery results over REST: Storage Read unavailable",
            prefix + "ERROR failed operation",
        ]
        stderr = "\n".join(["dbt output", *paths, *warnings])
        self.assertEqual(driver_warnings(stderr), warnings)
        for event, line in zip(READ_PATH_EVENTS, paths, strict=True):
            with self.subTest(line=line):
                self.assertIsNotNone(event.search(line))


class AdapterResponseRowCountTest(unittest.TestCase):
    @staticmethod
    def check(response: dict[str, object], *, code: str, rows: int | None) -> None:
        assert_adapter_response_contract(
            {
                "_message": response["message"],
                "bytes_billed": 0,
                "bytes_processed": 0,
                "job_id": "job",
                "location": "US",
                "project_id": "project",
                "query_id": "job",
                "slot_ms": 0,
                "code": code,
                **response,
            },
            code=code,
            rows=rows,
            project="project",
            location="US",
        )

    def test_a_script_reports_no_count(self) -> None:
        self.check({"message": "SCRIPT (0 processed)"}, code="SCRIPT", rows=None)

    def test_a_count_where_none_is_expected_fails(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "rows_affected is 0, expected None"):
            self.check({"message": "SCRIPT (0 processed)", "rows_affected": 0}, code="SCRIPT", rows=None)

    def test_dml_without_its_count_fails(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "rows_affected is None, expected 5"):
            self.check({"message": "MERGE (5.0 rows, 0 processed)"}, code="MERGE", rows=5)

    def test_dml_with_its_count_passes(self) -> None:
        self.check({"message": "MERGE (5.0 rows, 0 processed)", "rows_affected": 5}, code="MERGE", rows=5)


class CanonicalIncrementalResponseTest(unittest.TestCase):
    RESPONSE: ClassVar[dict[str, object]] = {
        "_message": "SUCCESS (0.0 rows)",
        "code": "SUCCESS",
        "job_id": "job",
        "location": "US",
        "message": "SUCCESS (0.0 rows)",
        "project_id": "project",
        "query_id": "job",
    }

    @staticmethod
    def check(response: dict[str, object]) -> None:
        assert_canonical_incremental_adapter_response(response, project="project", location="US")

    def test_the_known_incomplete_response_passes(self) -> None:
        self.check(self.RESPONSE)

    def test_a_driver_that_gains_a_count_is_noticed(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "fields changed"):
            self.check({**self.RESPONSE, "rows_affected": 5})


class BuiltDbtTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.cache = self.root / "cache"

    def install(self, *, library: bool) -> Path:
        """Pack a tools/dbt-build archive and install it as run.py does."""
        package = self.root / "package" / "dbt-bigquery-adbc-1.2.3-linux-x86_64"
        (package / "lib" / "bigquery-adbc").mkdir(parents=True)
        (package / DBT_EXECUTABLE).write_text("dbt")
        if library:
            (package / "lib" / "bigquery-adbc" / LIBRARY_NAME).write_text("driver")
        archive = self.root / "dbt.tar.gz"
        with tarfile.open(archive, "w:gz") as output:
            output.add(package, arcname=package.name)
        return install_dbt(archive, self.root / "install")

    def test_identifier_names_the_driver_of_releases_and_commits(self) -> None:
        for driver in ("0.3.0", "0.3.0-2-g5f7f5be", "0.3.0-2-g5f7f5be-dirty"):
            with self.subTest(driver=driver):
                reported = f"dbt (modified with bigquery-adbc {driver}) 327f526973 2026-11-07"
                match = DBT_IDENTIFIER.fullmatch(reported)
                assert match is not None
                self.assertEqual(match["driver"], driver)

    def test_stock_dbt_is_not_a_built_dbt(self) -> None:
        self.assertIsNone(DBT_IDENTIFIER.fullmatch("dbt 2.0.13"))

    def test_archive_with_its_library_loads_that_library(self) -> None:
        install = self.install(library=True)
        driver = built_driver(install, self.cache, "1.2.3-1-gabc")
        self.assertFalse(driver.downloaded)
        library = (install / "lib" / "bigquery-adbc" / LIBRARY_NAME).resolve()
        self.assertEqual(driver.library, library)
        self.assertEqual(driver.resolution, f"BigQuery driver resolved: installed {library}")

    def test_stock_dbts_lib_dbt_is_not_this_builds_library(self) -> None:
        install = self.install(library=False)
        (install / "lib" / "dbt").mkdir()
        (install / "lib" / "dbt" / LIBRARY_NAME).write_text("dbt's driver")
        self.assertTrue(built_driver(install, self.cache, "1.2.3").downloaded)

    def test_release_archive_downloads_into_the_cache(self) -> None:
        driver = built_driver(self.install(library=False), self.cache, "1.2.3")
        self.assertTrue(driver.downloaded)
        self.assertTrue(driver.library.is_relative_to(self.cache))
        self.assertEqual(driver.library.name, "libadbc_driver_bigquery_adbc-1.2.3.so")
        self.assertEqual(driver.resolution, "BigQuery driver resolved: bigquery_adbc 1.2.3")

    def test_dbt_driver_resolution_accepts_only_dbts_own_drivers(self) -> None:
        for line, accepted in (
            ("BigQuery driver resolved: bigquery 0.21.0.dev+dbt0.21.29", True),
            ("BigQuery driver resolved: bigquery_foundry 0.21.0.dev+dbt0.1.16", True),
            ("BigQuery driver resolved: bigquery_adbc 1.2.3", False),
            ("BigQuery driver resolved: installed /x/lib/bigquery-adbc/lib.so", False),
            ("BigQuery driver resolved: installed adbc_driver_bigquery", False),
        ):
            with self.subTest(line=line):
                (self.root / "dbt.log").write_text(f"00:44:54.436238 [debug]: {line}\n")
                if accepted:
                    assert_dbt_driver_resolution(self.root)
                else:
                    with self.assertRaisesRegex(RuntimeError, "its own BigQuery driver"):
                        assert_dbt_driver_resolution(self.root)

    def test_a_run_that_used_another_driver_fails(self) -> None:
        driver = built_driver(self.install(library=True), self.cache, "1.2.3-1-gabc")
        (self.root / "dbt.log").write_text("BigQuery driver resolved: bigquery 0.21.0\n")
        with self.assertRaisesRegex(RuntimeError, "did not report"):
            assert_local_driver_resolution(self.root, driver)

    def test_a_release_run_that_downloaded_nothing_fails(self) -> None:
        driver = built_driver(self.install(library=False), self.cache, "1.2.3")
        (self.root / "dbt.log").write_text(f"{driver.resolution}\n")
        with self.assertRaisesRegex(RuntimeError, "did not leave its driver"):
            assert_local_driver_resolution(self.root, driver)

    def test_a_release_run_with_the_downloaded_library_passes(self) -> None:
        driver = built_driver(self.install(library=False), self.cache, "1.2.3")
        (self.root / "dbt.log").write_text(f"{driver.resolution}\n")
        driver.library.parent.mkdir(parents=True)
        driver.library.write_text("driver")
        assert_local_driver_resolution(self.root, driver)


class BenchmarkDriverSelectionTest(unittest.TestCase):
    def test_modes_override_inherited_selection_and_isolate_caches(self) -> None:
        expected = {
            "local": {"BIGQUERY_ADBC_USE_DBT_DRIVER": None, "DBT_ADBC_BIGQUERY_USE_FOUNDRY": None},
            "foundry": {"BIGQUERY_ADBC_USE_DBT_DRIVER": "1", "DBT_ADBC_BIGQUERY_USE_FOUNDRY": "1"},
            "upstream": {"BIGQUERY_ADBC_USE_DBT_DRIVER": "1", "DBT_ADBC_BIGQUERY_USE_FOUNDRY": "0"},
        }
        caches = set()
        for inherited in ("1", "0"):
            for mode, variables in expected.items():
                with (
                    self.subTest(inherited=inherited, mode=mode),
                    mock.patch.dict(os.environ, dict.fromkeys(variables, inherited)),
                ):
                    env = benchmark.mode_environment(
                        mode, project="project", location="US", dataset="dataset", threads=8, run_id="run"
                    )
                    self.assertEqual({name: env.get(name) for name in variables}, variables)
                    caches.add(env["XDG_CACHE_HOME"])
        self.assertEqual(len(caches), 3)

    def test_the_local_driver_is_the_builds_and_the_others_are_dbts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log_path = root / "dbt.log"
            installed = root / "lib" / "bigquery-adbc" / LIBRARY_NAME
            installed.parent.mkdir(parents=True)
            installed.write_bytes(b"this repository's driver")
            local = BuiltDriver(installed, f"BigQuery driver resolved: installed {installed}", downloaded=False)
            foundry = root / "cache" / "libadbc_driver_bigquery_foundry-0.1.so"
            foundry.parent.mkdir()
            foundry.write_bytes(b"dbt's Foundry driver")

            log_path.write_text(f"[debug]: {local.resolution}\n[debug]: {local.resolution}\n")
            artifact = benchmark.resolved_driver("local", log_path, root / "cache", local)
            self.assertEqual(artifact.path, str(installed))
            for mode in ("foundry", "upstream"):
                with self.subTest(mode=mode), self.assertRaisesRegex(RuntimeError, f"unexpected {mode} driver"):
                    benchmark.resolved_driver(mode, log_path, root / "cache", local)
            benchmark.assert_driver_unchanged("local", log_path, artifact)
            installed.write_bytes(b"replacement driver")
            with self.assertRaisesRegex(RuntimeError, "changed the local driver"):
                benchmark.assert_driver_unchanged("local", log_path, artifact)

            log_path.write_text("[debug]: BigQuery driver resolved: bigquery_foundry 0.1\n")
            artifact = benchmark.resolved_driver("foundry", log_path, root / "cache", local)
            self.assertEqual(artifact.path, str(foundry.resolve()))
            for mode in ("local", "upstream"):
                with self.subTest(mode=mode), self.assertRaisesRegex(RuntimeError, f"unexpected {mode} driver"):
                    benchmark.resolved_driver(mode, log_path, root / "cache", local)
            log_path.write_text("[debug]: BigQuery driver resolved: bigquery_foundry 0.2\n")
            with self.assertRaisesRegex(RuntimeError, "changed the foundry driver"):
                benchmark.assert_driver_unchanged("foundry", log_path, artifact)
            with self.assertRaisesRegex(RuntimeError, "expected one cached foundry driver"):
                benchmark.resolved_driver("foundry", log_path, root / "cache", local)

    def test_missing_or_mixed_resolution_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory)
            log_path = cache / "dbt.log"
            local = BuiltDriver(cache / LIBRARY_NAME, "BigQuery driver resolved: installed x", downloaded=False)
            for content in (
                "no driver was loaded",
                "BigQuery driver resolved: bigquery_foundry 1\nBigQuery driver resolved: bigquery_foundry 2\n",
            ):
                with self.subTest(content=content):
                    log_path.write_text(content)
                    with self.assertRaisesRegex(RuntimeError, "expected one foundry driver resolution"):
                        benchmark.resolved_driver("foundry", log_path, cache, local)

    def test_a_sample_that_fails_before_its_run_creates_no_dataset(self) -> None:
        client = mock.Mock()
        with tempfile.TemporaryDirectory() as directory:
            results = Path(directory) / "results"
            results.write_text("a file where the log directory goes")
            with mock.patch("benchmark.RESULTS_DIR", results), self.assertRaises(OSError):
                benchmark.run_sample(
                    client=client,
                    dbt=Path("dbt"),
                    mode="local",
                    round_index=0,
                    project="project",
                    location="US",
                    dataset="dataset",
                    threads=1,
                    model_count=1,
                    row_count=1,
                    run_id="run",
                    keep_datasets=False,
                    artifact=mock.Mock(),
                    existing=False,
                )
        client.create_dataset.assert_not_called()


class MacroCompletionTest(unittest.TestCase):
    COMPLETION = "adapter surface checks passed for "
    SUCCESS = "12:00:00.123456 [info ]: adapter surface checks passed for `p`.`d`.`fct_orders`\n"

    def test_requires_a_current_info_log_with_or_without_driver_diagnostics(self) -> None:
        cases = (
            (None, None, False),
            (self.SUCCESS, "12:00:01 [info ]: finished parsing\n", False),
            (None, self.SUCCESS.replace("[info ]", "[debug]"), False),
            (None, self.SUCCESS, True),
            ("previous invocation: café\n" + self.SUCCESS, self.SUCCESS, True),
        )
        for diagnostics in (None, ()):
            for before, appended, succeeds in cases:
                with (
                    self.subTest(diagnostics=diagnostics, before=before, appended=appended),
                    tempfile.TemporaryDirectory() as directory,
                ):
                    log_path = Path(directory) / "dbt.log"
                    if before is not None:
                        log_path.write_text(before, encoding="utf-8")
                    script = "from pathlib import Path\n"
                    if appended is not None:
                        script += (
                            f"with Path({str(log_path)!r}).open('a', encoding='utf-8') as log:\n"
                            f"    log.write({appended!r})\n"
                        )
                    with mock.patch("run.make_dbt_command", return_value=[sys.executable, "-c", script]):
                        arguments = {
                            "target_dir": Path(directory),
                            "log_dir": Path(directory),
                            "required_events": diagnostics,
                            "completion": self.COMPLETION,
                        }
                        if succeeds:
                            dbt_command("run-operation", "assert_adapter_surface", **arguments)
                        else:
                            with self.assertRaisesRegex(RuntimeError, "assertions may not have executed"):
                                dbt_command("run-operation", "assert_adapter_surface", **arguments)


class NodesRanTest(unittest.TestCase):
    """Successful exit alone must not hide lost, skipped or failed coverage."""

    NODES: ClassVar[list[str]] = [
        "model.project.orders",
        "seed.project.customers",
        "snapshot.project.customers",
        "test.project.unique_orders.hash",
        "unit_test.project.orders.filters_cancelled",
        "source.project.raw.orders",
    ]
    RESULTS: ClassVar[list[dict]] = [
        {"unique_id": node, "status": status}
        for node, status in zip(NODES, ("success", "success", "success", "pass", "pass", "Pass"), strict=True)
    ]

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "run_results.json"

    def check(self, artifact: object, expected_nodes: list[str] = NODES) -> int:
        self.path.write_text(json.dumps(artifact))
        return assert_nodes_ran(self.path, after="build", expected_nodes=expected_nodes)

    def test_counts_the_nodes_a_phase_built(self) -> None:
        self.assertEqual(self.check({"results": list(reversed(self.RESULTS))}), len(self.NODES))

    def test_rejects_missing_unexpected_and_duplicate_nodes(self) -> None:
        for results in (
            self.RESULTS[:-1],
            [*self.RESULTS, {"unique_id": "model.project.unexpected", "status": "success"}],
            [*self.RESULTS, self.RESULTS[0]],
        ):
            with (
                self.subTest(results=results),
                self.assertRaisesRegex(RuntimeError, "coverage changed|duplicate results"),
            ):
                self.check({"results": results})

    def test_only_the_known_ephemeral_model_can_be_skipped(self) -> None:
        artifact = {"results": [{"unique_id": EPHEMERAL_UNIQUE_ID, "status": "skipped"}]}
        self.assertEqual(self.check(artifact, [EPHEMERAL_UNIQUE_ID]), 1)

    def test_rejects_skipped_or_failed_nodes(self) -> None:
        for index, result in enumerate(self.RESULTS):
            for status in ("skipped", "warn", "error", "fail"):
                results = list(self.RESULTS)
                results[index] = result | {"status": status}
                with (
                    self.subTest(node=result["unique_id"], status=status),
                    self.assertRaisesRegex(RuntimeError, "status is"),
                ):
                    self.check({"results": results})

    def test_rejects_a_phase_that_selected_nothing(self) -> None:
        for artifact in ({"results": []}, {}, {"results": None}):
            with self.subTest(artifact=artifact), self.assertRaisesRegex(RuntimeError, "selected no dbt nodes"):
                self.check(artifact)


class PhaseArtifactTest(unittest.TestCase):
    def test_expected_failure_cannot_reuse_a_previous_submission_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            artifact = target / "run_results.json"
            artifact.write_text(
                json.dumps(
                    {
                        "results": [
                            {
                                "unique_id": "model.project.python_model",
                                "status": "error",
                                "message": "failed to submit the BigQuery Dataproc job",
                            }
                        ]
                    }
                )
            )
            with mock.patch("run.subprocess.run", return_value=subprocess.CompletedProcess(["dbt"], 1)):
                failing_dbt_command("build", target_dir=target, log_dir=target)
            with self.assertRaisesRegex(RuntimeError, "failed to read"):
                assert_python_model_submission(artifact, unique_id="model.project.python_model")

    def test_requires_new_artifacts_and_preserves_phase_results(self) -> None:
        for arguments, filename, node, status in (
            (("build",), "run_results.json", "model.project.orders", "success"),
            (("seed",), "run_results.json", "seed.project.orders", "success"),
            (("source", "freshness"), "sources.json", "source.project.raw.orders", "Pass"),
        ):
            for outcome in ("success", "no artifact", "wrong selection", "command failure"):
                self._case(arguments, filename, node, status, outcome)

    def _case(self, arguments: tuple[str, ...], filename: str, node: str, status: str, outcome: str) -> None:
        with tempfile.TemporaryDirectory() as directory, self.subTest(command=arguments, outcome=outcome):
            target = Path(directory)
            artifact = target / filename
            saved = target / "phases" / "phase" / filename
            valid = {"results": [{"unique_id": node, "status": status}]}
            artifact.write_text(json.dumps(valid))
            saved.parent.mkdir(parents=True)
            saved.write_text(json.dumps(valid))

            def command(*args: object, **kwargs: object) -> None:
                self.assertFalse(artifact.exists())
                self.assertFalse(saved.exists())
                if outcome == "no artifact":
                    return
                content = valid if outcome == "success" else {"results": []}
                artifact.write_text(json.dumps(content))
                if outcome == "command failure":
                    raise subprocess.CalledProcessError(1, ["dbt"])

            def check() -> int:
                return checked_phase_command(
                    *arguments, target_dir=target, log_dir=target, coverage="phase", expected_nodes=[node]
                )

            with mock.patch("run.dbt_command", side_effect=command):
                if outcome == "success":
                    self.assertEqual(check(), 1)
                else:
                    with self.assertRaises((RuntimeError, subprocess.CalledProcessError)):
                        check()
            if outcome == "no artifact":
                self.assertFalse(saved.exists())
            else:
                self.assertEqual(saved.read_text(), artifact.read_text())


if __name__ == "__main__":
    unittest.main()
