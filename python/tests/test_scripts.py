from __future__ import annotations

import hashlib
import http.server
import json
import os
import shutil
import subprocess
import sys
import tarfile
import threading
from collections.abc import Iterator
from functools import partial
from pathlib import Path
from typing import Any

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = REPOSITORY_ROOT / "scripts"
DBT_INSTALLER = REPOSITORY_ROOT / "tools/dbt-build/install.sh"
posix = pytest.mark.skipif(sys.platform == "win32" or shutil.which("bash") is None, reason="requires POSIX Bash")


def run(
    command: list[str], environment: dict[str, str] | None = None, **kwargs: Any
) -> subprocess.CompletedProcess[str]:
    """Run `command` to completion with a timeout, capturing its text output."""
    return subprocess.run(command, env=environment, capture_output=True, text=True, timeout=15, check=False, **kwargs)


def fake_path(tmp_path: Path, **tools: str) -> str:
    """Write executable stand-ins for `tools` and return a PATH that finds them first."""
    directory = tmp_path / "bin"
    directory.mkdir()
    for name, script in tools.items():
        (directory / name).write_text(script, encoding="utf-8")
        (directory / name).chmod(0o755)
    return f"{directory}{os.pathsep}{os.environ['PATH']}"


@posix
def test_one_live_test_needs_exactly_one_match(tmp_path: Path) -> None:
    tests = ["query::scan", "ingest::scan", "query::rescan"]
    listing = "".join(f"{name}: test\n" for name in tests)
    path = fake_path(
        tmp_path,
        cargo=f"""#!/usr/bin/env bash
if [[ " $* " == *" --list "* ]]; then printf '%s' '{listing}'; else echo "ran $*"; fi
""",
    )

    def run_one(name: str) -> subprocess.CompletedProcess[str]:
        return run([str(SCRIPTS / "run-one-live-test.sh"), name, "--nocapture"], {**os.environ, "PATH": path})

    for name, qualified in (("query::scan", "query::scan"), ("rescan", "query::rescan")):
        assert f"{qualified} -- --ignored --exact --nocapture" in run_one(name).stdout
    for name in ("scan", "can", "missing"):
        result = run_one(name)
        assert result.returncode != 0
        assert "ran" not in result.stdout


FAKE_EMULATOR = """
import http.server, json, os, pathlib, sys

root = pathlib.Path(__file__).parent
(root / "pid").write_text(str(os.getpid()))
if (root / "broken").exists():
    sys.exit("no such port")


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        with (root / "requests").open("a") as requests:
            print(self.path.removeprefix("/bigquery/v2/projects/"), file=requests)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"{}")


server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
print(f"REST listening on http://127.0.0.1:{server.server_port}", flush=True)
print("Storage gRPC listening on 127.0.0.1:9060", flush=True)
server.serve_forever()
"""


@posix
def test_emulator_runs_a_command_and_stops(tmp_path: Path) -> None:
    emulator = tmp_path / "emulator"
    emulator.write_text(f"#!{sys.executable}\n{FAKE_EMULATOR}", encoding="utf-8")
    emulator.chmod(0o755)
    environment = {
        **os.environ,
        "ADBC_BIGQUERY_EMULATOR_BIN": str(emulator),
        "BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT": "project",
    }
    runner = [sys.executable, str(SCRIPTS / "run-emulator-tests.py")]
    endpoints = "$ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT $ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT"
    command = ["bash", "-c", f"echo {endpoints}; exit 7"]

    result = run([*runner, *command], environment)
    assert result.returncode == 7
    rest, storage = result.stdout.split()
    assert rest.startswith("http://127.0.0.1:")
    assert storage == "http://127.0.0.1:9060"
    datasets = [f"bigquery-public-data/datasets/utility_{location}/tables" for location in ("us", "eu")]
    assert (tmp_path / "requests").read_text().splitlines() == [
        "project/datasets",
        *(
            path
            for tables in datasets
            for path in ("bigquery-public-data/datasets", tables, f"{tables}/country_code_iso/insertAll")
        ),
    ]
    with pytest.raises(ProcessLookupError):
        os.kill(int((tmp_path / "pid").read_text()), 0)

    (tmp_path / "broken").touch()
    result = run([*runner, *command], environment)
    assert result.returncode == 1
    assert "no such port" in result.stderr
    assert not result.stdout


@pytest.mark.skipif(
    sys.platform != "linux" or not all(shutil.which(tool) for tool in ("bash", "size", "strip", "nm")),
    reason="requires Bash and binutils on Linux",
)
@pytest.mark.parametrize(("profile", "directory"), [("release", "release"), ("dev", "debug")])
@pytest.mark.parametrize("build", [True, False])
def test_binary_size_report_distinguishes_artifact_from_reporting_context(
    tmp_path: Path, profile: str, directory: str, build: bool
) -> None:
    # Any ELF file will do for the size tools; the path is outside the repository's target/.
    library = tmp_path / "configured target" / directory / "libadbc_driver_bigquery.so"
    library.parent.mkdir(parents=True)
    shutil.copyfile(Path(sys.executable).resolve(), library)
    artifact = {
        "reason": "compiler-artifact",
        "target": {"kind": ["cdylib"], "crate_types": ["cdylib"], "name": "adbc_driver_bigquery"},
        "filenames": [str(library)],
    }
    path = fake_path(
        tmp_path,
        cargo="#!/usr/bin/env bash\n"
        'if [[ $1 == -V ]]; then echo "cargo 1.0.0"; exit; fi\n'
        "[[ $EXPECT_BUILD == 1 ]] || exit 3\n"
        '[[ $1 == rustc && " $* " == *" --crate-type cdylib "* ]] || exit 3\n'
        f'[[ " $* " == *" --lib "* && " $* " == *" --profile {profile} "* ]] || exit 3\n'
        'printf "%s\\n" "$CARGO_MESSAGE"\n',
        rustc="#!/usr/bin/env bash\n"
        "printf 'release: 1.0.0\\nhost: x86_64-unknown-linux-gnu\\ncommit-hash: unknown\\n'\n",
    )

    command = [str(SCRIPTS / "report-binary-size.sh"), "--profile", profile, "--top", "1"]
    if not build:
        command.extend(["--artifact", str(library)])
    result = run(
        command,
        {
            **os.environ,
            "PATH": path,
            "EXPECT_BUILD": "1" if build else "0",
            "CARGO_BUILD_TARGET": "",
            # Cargo emits compact JSON, one message per line.
            "CARGO_MESSAGE": json.dumps(artifact, separators=(",", ":")),
        },
    )

    assert result.returncode == 0, result.stderr
    version, *rows = result.stdout.splitlines()
    assert version == "binary_size_report_version\t2"
    report = {(kind, key): value for kind, key, value in (row.split("\t", 2) for row in rows)}
    assert report["identity", "artifact"] == str(library)
    assert report["identity", "build_mode"] == ("built" if build else "provided")
    assert int(report["metric", "artifact_bytes"]) == library.stat().st_size
    assert report["metric", "artifact_sha256"] == hashlib.sha256(library.read_bytes()).hexdigest()
    assert report["context", "rustc_version"] == "1.0.0"
    assert report["context", "requested_profile"] == profile
    assert report["context", "cargo_build_target"] == "unset"
    assert {key for kind, key in report if kind == "identity"} == {"artifact", "build_mode", "binary_format"}
    assert (
        report["context", "git_commit"]
        == subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPOSITORY_ROOT, text=True).strip()
    )


@pytest.fixture
def dbt_release(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """Serve release archives and GitHub's latest-tag redirect through real curl requests."""
    release = tmp_path / "releases/download/v1.2.3"
    release.mkdir(parents=True)
    tag = tmp_path / "releases/tag/v1.2.3"
    tag.parent.mkdir()
    tag.touch()
    checksums = []
    for target in ("linux-x86_64", "linux-aarch64", "macos-aarch64"):
        name = f"dbt-bigquery-adbc-1.2.3-{target}"
        package = tmp_path / name
        package.mkdir()
        binary = package / "dbt-bigquery-adbc"
        binary.write_text("#!/bin/sh\necho 'dbt (modified with bigquery-adbc 1.2.3) test-commit'\n")
        binary.chmod(0o755)
        sidecar = package / "lib/bigquery-adbc/driver.so"
        sidecar.parent.mkdir(parents=True)
        sidecar.write_bytes(b"test driver")
        archive = release / f"{name}.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(package, arcname=name)
        checksums.append(f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n")
    (release / "dbt-SHA256SUMS").write_text("".join(checksums))

    class Handler(http.server.SimpleHTTPRequestHandler):
        def do_HEAD(self):
            if self.path == "/releases/latest":
                self.send_response(302)
                self.send_header("Location", "/releases/tag/v1.2.3")
                self.end_headers()
            else:
                super().do_HEAD()

        def log_message(self, *_args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=str(tmp_path))) as server:
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/releases", release
        finally:
            server.shutdown()
            worker.join()


def run_dbt_installer(
    tmp_path: Path, releases_url: str, *args: str, environment: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    # Isolate shell startup changes and the default prefix from the developer's installation.
    return run(
        ["sh", "-s", "--", *args],
        {
            **os.environ,
            **(environment or {}),
            "HOME": str(tmp_path),
            "SHELL": "/bin/bash",
            "BIGQUERY_ADBC_RELEASES_URL": releases_url,
        },
        input=DBT_INSTALLER.read_text(),
    )


@posix
@pytest.mark.parametrize(
    "target",
    ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "aarch64-apple-darwin"],
)
def test_dbt_installer_updates_beside_stock_dbt(tmp_path: Path, dbt_release: tuple[str, Path], target: str) -> None:
    prefix = tmp_path / ".local"
    binary = prefix / "bin/dbt-bigquery-adbc"
    binary.parent.mkdir(parents=True)
    binary.write_text("#!/bin/sh\necho 'dbt (modified with bigquery-adbc 1.2.2) old-commit'\n")
    binary.chmod(0o755)
    stock = prefix / "bin/dbt"
    stock.write_bytes(b"stock dbt")
    stock_driver = prefix / "lib/dbt/driver.so"
    stock_driver.parent.mkdir(parents=True)
    stock_driver.write_bytes(b"stock driver")
    shell_config = tmp_path / ".bashrc"
    shell_config.write_text(f'export PATH="$PATH:{prefix}/bin"\nalias dbtf={stock}\n')
    original_config = shell_config.read_bytes()

    refused = run_dbt_installer(tmp_path, dbt_release[0], "--target", target)
    assert refused.returncode != 0
    assert "use the --update flag" in refused.stdout
    assert "1.2.2" in binary.read_text()
    installed = run_dbt_installer(tmp_path, dbt_release[0], "--update", "--target", target)
    assert installed.returncode == 0, installed.stdout + installed.stderr
    assert "1.2.3" in binary.read_text()
    assert os.access(binary, os.X_OK)
    assert (prefix / "lib/bigquery-adbc/driver.so").read_bytes() == b"test driver"
    assert stock.read_bytes() == b"stock dbt"
    assert stock_driver.read_bytes() == b"stock driver"
    assert shell_config.read_bytes() == original_config
    repeated = run_dbt_installer(tmp_path, dbt_release[0], "--update", "--target", target)
    assert repeated.returncode == 0, repeated.stdout + repeated.stderr
    assert "already installed" in repeated.stdout
    assert shell_config.read_bytes() == original_config


@posix
@pytest.mark.parametrize("translated", [False, True])
def test_dbt_installer_refuses_intel_macs_but_not_rosetta(
    tmp_path: Path, dbt_release: tuple[str, Path], translated: bool
) -> None:
    # A shell under Rosetta reports x86_64 on Apple Silicon, which runs the native build.
    tools = tmp_path / "tools"
    tools.mkdir()
    sysctl = tools / "sysctl"
    sysctl.write_text("#!/bin/sh\necho 1\n" if translated else "#!/bin/sh\nexit 1\n")
    sysctl.chmod(0o755)
    environment = {"PATH": f"{tools}{os.pathsep}{os.environ['PATH']}"}
    result = run_dbt_installer(tmp_path, dbt_release[0], "--target", "x86_64-apple-darwin", environment=environment)
    if translated:
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Target: macos-aarch64" in result.stdout
    else:
        assert result.returncode != 0
        assert "Intel Macs are not supported" in result.stdout


@posix
@pytest.mark.parametrize("location", ["--prefix", "--to"])
@pytest.mark.parametrize("valid_checksum", [True, False])
def test_dbt_installer_verifies_download_before_installing(
    tmp_path: Path, dbt_release: tuple[str, Path], location: str, valid_checksum: bool
) -> None:
    if not valid_checksum:
        (dbt_release[1] / "dbt-SHA256SUMS").write_text("corrupt checksums\n")
    destination = tmp_path / "custom install"
    binary = destination / ("bin/dbt-bigquery-adbc" if location == "--prefix" else "dbt-bigquery-adbc")
    result = run_dbt_installer(
        tmp_path,
        dbt_release[0],
        "--update",
        "--version",
        "v1.2.3",
        "--target",
        "linux-x86_64",
        location,
        str(destination),
    )
    if valid_checksum:
        assert result.returncode == 0, result.stdout + result.stderr
        assert binary.is_file()
        assert (destination / "lib/bigquery-adbc/driver.so").exists() == (location == "--prefix")
    else:
        assert result.returncode != 0
        assert "does not match dbt-SHA256SUMS" in result.stdout
        assert not binary.exists()
        assert not (tmp_path / ".bashrc").exists()


@posix
@pytest.mark.parametrize(
    "args",
    [
        ["--udpate"],
        ["--prefix"],
        ["--prefix", ""],
        ["--prefix", "--update"],
        ["--version"],
        ["--target"],
        ["--to"],
    ],
)
def test_dbt_installer_rejects_invalid_arguments_before_network_access(tmp_path: Path, args: list[str]) -> None:
    result = run_dbt_installer(tmp_path, "http://127.0.0.1:1/must-not-fetch", *args)
    assert result.returncode != 0
    assert "Unknown option" in result.stdout or "requires a value" in result.stdout
    assert not (tmp_path / ".local").exists()


@posix
def test_dbt_installer_ignores_variables_from_the_environment(tmp_path: Path, dbt_release: tuple[str, Path]) -> None:
    # sh imports every environment variable, and the exit trap removes the temporary paths these
    # name, even when an installation that is already current exits before choosing its own.
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    (unrelated / "kept").touch()
    environment = {
        "td": str(unrelated),
        "tmp_file": str(unrelated / "kept"),
        "prefix": str(tmp_path / "inherited-prefix"),
        "version": "9.9.9",
        "target": "unsupported-target",
    }
    binary = tmp_path / ".local/bin/dbt-bigquery-adbc"
    for expected in ("Successfully installed", "already installed"):
        result = run_dbt_installer(tmp_path, dbt_release[0], "--update", environment=environment)
        assert result.returncode == 0, result.stdout + result.stderr
        assert expected in result.stdout
        assert "1.2.3" in binary.read_text()
        assert (unrelated / "kept").exists()
    assert not (tmp_path / "inherited-prefix").exists()

    # An inherited --to destination would conflict with --prefix.
    chosen = tmp_path / "chosen"
    environment["dest"] = str(tmp_path / "inherited-destination")
    result = run_dbt_installer(tmp_path, dbt_release[0], "--update", "--prefix", str(chosen), environment=environment)
    assert result.returncode == 0, result.stdout + result.stderr
    assert (chosen / "bin/dbt-bigquery-adbc").is_file()
    assert not (tmp_path / "inherited-destination").exists()
