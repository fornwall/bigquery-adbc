"""Tests of tools/dbt-build/install.sh, which users pipe into sh, against a local release server."""

from __future__ import annotations

import hashlib
import http.server
import os
import shutil
import subprocess
import sys
import tarfile
import threading
from collections.abc import Iterator
from functools import partial
from pathlib import Path

import pytest

INSTALLER = Path(__file__).resolve().parents[2] / "tools/dbt-build/install.sh"
pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("curl") is None, reason="needs a POSIX shell and curl"
)


@pytest.fixture
def release(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """Serve release 1.2.3 and GitHub's redirect to it. Yields the address and the release's directory."""
    files = tmp_path / "server/releases/download/v1.2.3"
    files.mkdir(parents=True)
    checksums = []
    for target in ("linux-x86_64", "linux-aarch64", "macos-aarch64"):
        name = f"dbt-bigquery-adbc-1.2.3-{target}"
        binary = tmp_path / target
        binary.write_text("#!/bin/sh\necho 'dbt (modified with bigquery-adbc 1.2.3) test-commit'\n")
        with tarfile.open(files / f"{name}.tar.gz", "w:gz") as archive:
            archive.add(binary, arcname=f"{name}/dbt-bigquery-adbc")
        checksums.append(f"{hashlib.sha256((files / f'{name}.tar.gz').read_bytes()).hexdigest()}  {name}.tar.gz\n")
    (files / "dbt-SHA256SUMS").write_text("".join(checksums))

    class Handler(http.server.SimpleHTTPRequestHandler):
        def do_HEAD(self) -> None:
            latest = self.path == "/releases/latest"
            self.send_response(302 if latest else 200)
            self.send_header("Location", "/releases/tag/v1.2.3")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    handler = partial(Handler, directory=str(tmp_path / "server"))
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield f"http://127.0.0.1:{server.server_port}/releases", files
        server.shutdown()


def install(home: Path, releases: str, *arguments: str, **environment: str) -> subprocess.CompletedProcess[str]:
    # sh imports every environment variable. The installer must not take these for its own, and it
    # removes the paths in two of them when it ends.
    unrelated = home / "unrelated"
    unrelated.mkdir(parents=True, exist_ok=True)
    inherited = dict.fromkeys(("tmp_dir", "staged", "prefix", "dest", "version", "target"), str(unrelated))
    result = subprocess.run(
        ["sh", "-s", "--", *arguments],
        input=INSTALLER.read_text(),
        env={
            **os.environ,
            **inherited,
            "HOME": str(home),
            "SHELL": "/bin/bash",
            "BIGQUERY_ADBC_RELEASES_URL": releases,
            **environment,
        },
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert unrelated.is_dir()
    assert not list(unrelated.iterdir())
    return result


def test_updates_beside_stock_dbt(tmp_path: Path, release: tuple[str, Path]) -> None:
    home = tmp_path / "home"
    binaries = home / ".local/bin"
    binaries.mkdir(parents=True)
    binary, stock = binaries / "dbt-bigquery-adbc", binaries / "dbt"
    binary.write_text("#!/bin/sh\necho 'dbt (modified with bigquery-adbc 1.2.2) old-commit'\n")
    binary.chmod(0o755)
    stock.write_text("stock dbt")

    refused = install(home, release[0])
    assert refused.returncode != 0
    assert "use the --update flag" in refused.stderr
    assert "1.2.2" in binary.read_text()

    for message in ("Successfully installed", "already installed"):
        result = install(home, release[0], "--update")
        assert result.returncode == 0, result.stderr
        assert message in result.stdout
        assert "1.2.3" in binary.read_text()
        assert os.access(binary, os.X_OK)
        assert (home / ".bashrc").read_text().count(f"{binaries}") == 1
    assert sorted(binaries.iterdir()) == [stock, binary]
    assert stock.read_text() == "stock dbt"


@pytest.mark.parametrize(("option", "directory"), [("--prefix", "bin"), ("--to", ".")])
def test_installs_only_an_archive_that_matches_its_checksum(
    tmp_path: Path, release: tuple[str, Path], option: str, directory: str
) -> None:
    destination = tmp_path / "custom install"
    arguments = ("--version", "v1.2.3", "--target", "aarch64-unknown-linux-gnu", option, str(destination))
    checksums = release[1] / "dbt-SHA256SUMS"
    correct = checksums.read_text()

    checksums.write_text(correct.replace("linux-aarch64", "other"))
    result = install(tmp_path / "home", release[0], *arguments)
    assert result.returncode != 0
    assert "does not match dbt-SHA256SUMS" in result.stderr
    assert not destination.exists()

    checksums.write_text(correct)
    result = install(tmp_path / "home", release[0], *arguments)
    assert result.returncode == 0, result.stderr
    assert os.access(destination / directory / "dbt-bigquery-adbc", os.X_OK)


@pytest.mark.parametrize("translated", [False, True])
def test_refuses_intel_macs_but_not_rosetta(tmp_path: Path, release: tuple[str, Path], translated: bool) -> None:
    # A shell under Rosetta reports x86_64 on Apple Silicon, which runs the native build.
    sysctl = tmp_path / "sysctl"
    sysctl.write_text(f"#!/bin/sh\necho {int(translated)}\n")
    sysctl.chmod(0o755)
    path = f"{tmp_path}{os.pathsep}{os.environ['PATH']}"
    result = install(tmp_path / "home", release[0], "--target", "x86_64-apple-darwin", PATH=path)
    if translated:
        assert "dbt-bigquery-adbc-1.2.3-macos-aarch64" in result.stdout
        assert result.returncode == 0, result.stderr
    else:
        assert "Intel Macs are not supported" in result.stderr
        assert result.returncode != 0


@pytest.mark.parametrize("arguments", [["--udpate"], ["--prefix"], ["--version", ""], ["--to", "--update"]])
def test_refuses_invalid_arguments(tmp_path: Path, arguments: list[str]) -> None:
    result = install(tmp_path, "http://127.0.0.1:1/must-not-fetch", *arguments)
    assert result.returncode != 0
    assert "Unknown option" in result.stderr or "requires a value" in result.stderr
