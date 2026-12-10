"""Offline tests of hatch_build.py and the release tools. CI and the release also test real wheels."""

from __future__ import annotations

import os
import runpy
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from pathlib import Path, PureWindowsPath

import pytest
from hatchling.build import build_wheel

ROOT = Path(__file__).resolve().parents[2]
VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"]


def test_wheel_packages_a_prebuilt_library(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    library = tmp_path / "libadbc_driver_bigquery.so"
    library.write_bytes(b"library")
    monkeypatch.chdir(ROOT)
    monkeypatch.setenv("BIGQUERY_ADBC_BUILD_LIBRARY", str(library))
    wheel = build_wheel(str(tmp_path))
    assert wheel.startswith(f"bigquery_adbc-{VERSION}-py3-none-")
    assert not wheel.endswith("-any.whl")
    with zipfile.ZipFile(tmp_path / wheel) as archive:
        assert archive.read("bigquery_adbc/libadbc_driver_bigquery.so") == b"library"
        assert {"bigquery_adbc/__init__.py", "bigquery_adbc/py.typed"} <= set(archive.namelist())

    library.unlink()
    with pytest.raises(FileNotFoundError, match="BIGQUERY_ADBC_BUILD_LIBRARY"):
        build_wheel(str(tmp_path))


def test_sdist_needs_current_notices(tmp_path: Path) -> None:
    check_notices = runpy.run_path(str(ROOT / "hatch_build.py"))["check_notices"]
    (tmp_path / "licenses").mkdir()
    notices = [tmp_path / "licenses" / name for name in ("THIRD_PARTY_LICENSES.txt", "RUST-STD.html")]
    for path in [tmp_path / "Cargo.toml", tmp_path / "Cargo.lock", tmp_path / "rust-toolchain.toml", *notices]:
        path.touch()
        os.utime(path, (1, 1))
    check_notices(tmp_path)

    os.utime(tmp_path / "Cargo.lock", (2, 2))
    with pytest.raises(RuntimeError, match="generate_licenses"):
        check_notices(tmp_path)

    os.utime(tmp_path / "Cargo.lock", (1, 1))
    notices[1].unlink()
    with pytest.raises(RuntimeError, match="generate_licenses"):
        check_notices(tmp_path)


@pytest.mark.skipif(sys.version_info < (3, 14), reason="package_native.py needs compression.zstd")
@pytest.mark.parametrize(
    ("tag", "platform", "manifest_key", "filename"),
    [
        ("manylinux_2_28_x86_64", "linux-x86_64", "linux_amd64", "libadbc_driver_bigquery.so"),
        ("manylinux_2_28_aarch64", "linux-aarch64", "linux_arm64", "libadbc_driver_bigquery.so"),
        ("macosx_12_0_arm64", "macos-aarch64", "macos_arm64", "libadbc_driver_bigquery.dylib"),
        ("win_amd64", "windows-x86_64", "windows_amd64", "adbc_driver_bigquery.dll"),
        ("win_arm64", "windows-aarch64", "windows_arm64", "adbc_driver_bigquery.dll"),
    ],
)
def test_native_assets_of_a_wheel(tmp_path: Path, tag: str, platform: str, manifest_key: str, filename: str) -> None:
    from compression import zstd

    licenses = {"LICENSE", "NOTICE", "licenses/THIRD_PARTY_LICENSES.txt", "licenses/RUST-STD.html"}
    wheel = tmp_path / f"bigquery_adbc-1.2.3-py3-none-{tag}.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr(f"bigquery_adbc/{filename}", b"library")
        archive.writestr("bigquery_adbc/__init__.py", b"")
        for name in licenses:
            archive.writestr(f"bigquery_adbc-1.2.3.dist-info/licenses/{name}", name)
    command = [sys.executable, ROOT / "tools/package_native.py", wheel, "--output-dir", tmp_path / "out"]
    subprocess.run(command, check=True)

    directory = f"bigquery-adbc-1.2.3-{platform}"
    library = PureWindowsPath(filename)
    compressed = tmp_path / f"out/{library.stem}-1.2.3-{platform}{library.suffix}.zst"
    assert zstd.decompress(compressed.read_bytes()) == b"library"
    if platform.startswith("windows"):
        with zipfile.ZipFile(tmp_path / f"out/{directory}.zip") as archive:
            files = {name: archive.read(name) for name in archive.namelist()}
    else:
        with tarfile.open(tmp_path / f"out/{directory}.tar.gz") as archive:
            members = archive.getmembers()
            files = {member.name: archive.extractfile(member).read() for member in members}
        # Extracting as root keeps the owners, so none may be the build user.
        assert {(member.uid, member.gid, member.uname, member.gname) for member in members} == {(0, 0, "", "")}
        assert {member.name: member.mode for member in members} == {
            name: 0o755 if name == f"{directory}/{filename}" else 0o644 for name in files
        }
    assert files.pop(f"{directory}/{filename}") == b"library"
    manifest = tomllib.loads(files.pop(f"{directory}/bigquery-adbc.toml").decode())
    assert manifest["version"] == "1.2.3"
    assert PureWindowsPath(manifest["Driver"]["shared"][manifest_key]).name == filename
    assert files == {f"{directory}/{name}": name.encode() for name in licenses}


def test_dependency_notices(tmp_path: Path) -> None:
    generator = runpy.run_path(str(ROOT / "tools/generate_licenses.py"))
    source = "/* Copyright Example Authors */\n\n// SPDX-License-Identifier: MIT\n// More terms\nint x; // Copyright\n"
    (tmp_path / "native.c").write_text(source)
    documents = generator["package_documents"](tmp_path)
    assert documents == {
        "native.c (source notice 1)": "/* Copyright Example Authors */",
        "native.c (source notice 2)": "// SPDX-License-Identifier: MIT\n// More terms",
    }
    assert not generator["has_license_text"](documents)

    (tmp_path / "third_party").mkdir()
    (tmp_path / "third_party/COPYING").write_text("License terms\n")
    documents = generator["package_documents"](tmp_path)
    assert documents["third_party/COPYING"] == "License terms\n"
    assert generator["has_license_text"](documents)
