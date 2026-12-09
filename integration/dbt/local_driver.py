"""Locate drivers in dbt's driver cache, and fingerprint them."""

from __future__ import annotations

import hashlib
import platform
import sys
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parents[2]


def cache_directory(cache_home: Path) -> Path:
    machine = platform.machine().lower()
    if sys.platform != "linux" or machine not in ("x86_64", "aarch64"):
        raise RuntimeError(f"unsupported local-driver platform: {sys.platform} {machine}")
    return cache_home / "com.getdbt" / "adbc" / f"{machine}-manylinux_2_17-linux-gnu"


def release_cache_path(cache_home: Path, release: str) -> Path:
    """Where a release build of tools/dbt-build caches the driver it downloads."""
    return cache_directory(cache_home) / f"libadbc_driver_bigquery_adbc-{release}.so"


def sha256(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()
