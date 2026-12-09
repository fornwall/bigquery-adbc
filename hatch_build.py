"""Hatchling build hook that compiles the Rust driver and puts it in the wheel.

It also refuses to build a source distribution without current license notices. Wheels do without, so that
installing from a checkout needs no notices; the tests of an installed wheel require them.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

# Names a library, built from the same checkout, to package instead of building one.
LIBRARY_ENV = "BIGQUERY_ADBC_BUILD_LIBRARY"


class DriverBuildHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        if self.target_name == "sdist":
            check_notices(Path(self.root))
            return
        if version == "editable":
            # An editable install has no bundled driver: BIGQUERY_ADBC_LIBRARY names the one to load.
            return
        override = os.environ.get(LIBRARY_ENV)
        library = Path(override).expanduser().resolve() if override else build_driver(Path(self.root))
        if not library.is_file():
            raise FileNotFoundError(f"{LIBRARY_ENV} is not a file: {library}")
        # The driver does not use the Python ABI, so only the platform of the tag applies.
        platform = self.build_config.builder.get_best_matching_tag().rsplit("-", 1)[1]
        build_data["tag"] = f"py3-none-{platform}"
        build_data["pure_python"] = False
        build_data["force_include"][str(library)] = f"bigquery_adbc/{library.name}"


def check_notices(root: Path) -> None:
    """Fail unless tools/generate_licenses.py ran after the last change of the dependencies."""

    changed = max((root / name).stat().st_mtime for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"))
    for name in ("THIRD_PARTY_LICENSES.txt", "RUST-STD.html"):
        notice = root / "licenses" / name
        if not notice.is_file() or notice.stat().st_mtime < changed:
            raise RuntimeError(f"licenses/{name} is missing or out of date; run: python3 tools/generate_licenses.py")


def build_driver(root: Path) -> Path:
    """Build the release library and return the path Cargo reports for it."""

    if shutil.which("cargo") is None:
        raise RuntimeError("building bigquery-adbc from source needs Rust; install it from https://rustup.rs")
    # Cargo applies the profile's LTO only when the cdylib is the sole crate type.
    command = ["cargo", "rustc", "--release", "--locked", "--lib", "--crate-type", "cdylib"]
    # Configuration and environment variables can move Cargo's output, so read its path.
    command.append("--message-format=json-render-diagnostics")
    # aws-lc-sys otherwise links an AWS-LC it finds installed, which users of the wheel may lack.
    environment = {"AWS_LC_SYS_USE_SYSTEM": "0", **os.environ}
    output = subprocess.run(command, cwd=root, env=environment, check=True, stdout=subprocess.PIPE, text=True).stdout
    for line in output.splitlines():
        message = json.loads(line) if line.startswith("{") else {}
        if message.get("reason") == "compiler-artifact" and message["target"]["name"] == "adbc_driver_bigquery":
            for path in map(Path, message["filenames"]):
                if path.suffix in {".dll", ".dylib", ".so"}:
                    return path
    raise RuntimeError("cargo reported no driver library")
