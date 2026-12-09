from __future__ import annotations

import json
import os
import shutil
import struct
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from collections.abc import Callable
from email import policy
from email.parser import BytesParser
from pathlib import Path, PureWindowsPath

import pytest
from packaging.markers import Marker
from packaging.requirements import Requirement

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))

import package_native

import _build_support
import _licenses
import build_backend
from _build_support import cargo_version
from _licenses import LICENSE_FILES
from _native_wheel import NativeBinaryInfo

PYTHON_ROOT = Path(__file__).resolve().parent.parent
REPOSITORY_ROOT = PYTHON_ROOT.parent
PYPROJECT = tomllib.loads((PYTHON_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
TOOLCHAIN = tomllib.loads((REPOSITORY_ROOT / "rust-toolchain.toml").read_text(encoding="utf-8"))["toolchain"]
VERSION = cargo_version(REPOSITORY_ROOT / "Cargo.toml")
# Stands in for the generated notices, so these tests need no Cargo metadata or toolchain.
FAKE_NOTICES = {
    "THIRD_PARTY_LICENSES.txt": "Fixture dependency notices\n",
    "RUST-STD.html": "<p>Fixture standard library notices</p>\n",
}
DEVELOPMENT_FILES = (".venv", "build", "dist", "licenses", "__pycache__", ".*_cache", "*.egg-info", "*.pyc")


class FakeNotices:
    """Records the roots whose notices were collected."""

    def __init__(self) -> None:
        self.roots: list[Path] = []

    def __call__(self, root: Path) -> dict[str, str]:
        self.roots.append(root)
        return dict(FAKE_NOTICES)


@pytest.fixture(scope="module")
def checkout(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A copy of the sources an sdist needs, with fake notices, so builds never touch python/licenses."""

    root = tmp_path_factory.mktemp("checkout")
    for filename in ("Cargo.toml", "Cargo.lock", "README.md", "rust-toolchain.toml"):
        shutil.copy2(REPOSITORY_ROOT / filename, root / filename)
    for directory in ("src", "benches", "tools"):
        shutil.copytree(REPOSITORY_ROOT / directory, root / directory, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(PYTHON_ROOT, root / "python", ignore=shutil.ignore_patterns(*DEVELOPMENT_FILES))
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(_licenses, "collect_notices", FakeNotices())
        _licenses.ensure_bundle(root)
    return root


def _isolate_backend(monkeypatch: pytest.MonkeyPatch, checkout: Path) -> FakeNotices:
    monkeypatch.setattr(build_backend, "HERE", checkout / "python")
    monkeypatch.setattr(build_backend, "REPOSITORY_ROOT", checkout)
    notices = FakeNotices()
    monkeypatch.setattr(_licenses, "collect_notices", notices)
    return notices


@pytest.fixture
def isolated_backend(monkeypatch: pytest.MonkeyPatch, checkout: Path) -> FakeNotices:
    """Build from the copied checkout. The returned fake records each regeneration."""

    return _isolate_backend(monkeypatch, checkout)


@pytest.fixture(scope="module")
def sdist_archive(tmp_path_factory: pytest.TempPathFactory, checkout: Path) -> Path:
    directory = tmp_path_factory.mktemp("sdist")
    with pytest.MonkeyPatch.context() as monkeypatch:
        notices = _isolate_backend(monkeypatch, checkout)
        archive = directory / build_backend.build_sdist(directory)
    assert notices.roots == [], "the checkout's notices are current"
    return archive


@pytest.mark.parametrize("reported", [True, False])
def test_wheel_uses_only_the_driver_artifact_cargo_reports(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reported: bool
) -> None:
    monkeypatch.delenv(_build_support.LIBRARY_ENV, raising=False)
    monkeypatch.delenv("AWS_LC_SYS_USE_SYSTEM", raising=False)
    filename = _build_support.native_library_name()
    stale = tmp_path / "target" / "release" / filename
    stale.parent.mkdir(parents=True)
    stale.touch()
    library = tmp_path / "configured-output" / "target-triple" / "release" / filename
    library.parent.mkdir(parents=True)
    library.touch()
    messages = [
        {"reason": "build-script-executed"},
        {
            "reason": "compiler-artifact",
            "target": {"name": "dependency", "crate_types": ["cdylib"]},
            "filenames": [str(stale)],
        },
        # What `cargo rustc --crate-type cdylib` reports for the driver.
        {
            "reason": "compiler-artifact",
            "target": {"name": "adbc_driver_bigquery", "kind": ["cdylib"], "crate_types": ["cdylib"]},
            "filenames": [str(library)] if reported else [],
        },
        {"reason": "build-finished", "success": True},
    ]

    def build(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        assert command[:2] == ["cargo", "rustc"]
        assert "--lib" in command
        assert command[command.index("--crate-type") + 1] == "cdylib", "only a cdylib-only build gets LTO"
        assert "--message-format=json-render-diagnostics" in command
        assert kwargs["cwd"] == tmp_path
        assert kwargs["env"]["AWS_LC_SYS_USE_SYSTEM"] == "0", "a package must not need an installed AWS-LC"
        assert kwargs["env"]["PATH"] == os.environ["PATH"]
        return subprocess.CompletedProcess(command, 0, "macro output\n" + "\n".join(map(json.dumps, messages)))

    validated = []
    monkeypatch.setattr(_build_support.subprocess, "run", build)
    monkeypatch.setattr(_build_support, "validate_native_library", validated.append)

    if reported:
        assert _build_support.build_or_find_library(tmp_path) == library
        assert validated == [library]
    else:
        with pytest.raises(RuntimeError, match="exactly one BigQuery driver library"):
            _build_support.build_or_find_library(tmp_path)


def test_build_context_preserves_relative_library_override_on_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, isolated_backend: FakeNotices
) -> None:
    monkeypatch.chdir(tmp_path)
    library = tmp_path / _build_support.native_library_name()
    library.touch()
    monkeypatch.setenv(_build_support.LIBRARY_ENV, library.name)
    monkeypatch.setenv(_build_support.BUILD_BASE_ENV, "previous-build-base")
    monkeypatch.setenv(_licenses.EDITABLE_ENV, "previous-editable")
    validated = []
    monkeypatch.setattr(_build_support, "validate_native_library", validated.append)
    failure = RuntimeError("build failed")

    def failing_build() -> None:
        with build_backend._setuptools_context():
            assert _build_support.build_or_find_library(REPOSITORY_ROOT) == library
            raise failure

    with pytest.raises(RuntimeError, match="build failed") as caught:
        failing_build()

    assert caught.value is failure
    assert validated == [library]
    assert Path.cwd() == tmp_path
    assert _build_support.os.environ[_build_support.LIBRARY_ENV] == library.name
    assert _build_support.os.environ[_build_support.BUILD_BASE_ENV] == "previous-build-base"
    assert _build_support.os.environ[_licenses.EDITABLE_ENV] == "previous-editable"


def _archive_file(archive: tarfile.TarFile, relative_path: str) -> bytes:
    root = next(member.name for member in archive.getmembers() if member.isdir())
    member = archive.getmember(f"{root}/{relative_path}")
    source = archive.extractfile(member)
    assert source is not None
    return source.read()


def _extra_requirement(requirement: str, extra: str) -> str:
    parsed = Requirement(requirement)
    extra_marker = f'extra == "{extra}"'
    marker = f"({parsed.marker}) and {extra_marker}" if parsed.marker else extra_marker
    parsed.marker = Marker(marker)
    return str(parsed)


def test_sdist_uses_canonical_pyproject_metadata(sdist_archive: Path) -> None:
    with tarfile.open(sdist_archive) as archive:
        pkg_info = _archive_file(archive, "PKG-INFO")
        staged_pyproject = tomllib.loads(_archive_file(archive, "pyproject.toml").decode("utf-8"))
        copied_pyproject = _archive_file(archive, "python/pyproject.toml")

    assert copied_pyproject == (PYTHON_ROOT / "pyproject.toml").read_bytes()
    assert staged_pyproject == {"build-system": {**PYPROJECT["build-system"], "backend-path": ["python"]}}

    metadata = BytesParser(policy=policy.default).parsebytes(pkg_info)
    project = PYPROJECT["project"]
    assert not metadata.defects
    assert metadata["Name"] == project["name"]
    assert metadata["Version"] == VERSION
    assert metadata["Summary"] == project["description"]
    assert metadata["License-Expression"] == project["license"]
    assert metadata["Requires-Python"] == project["requires-python"]
    assert metadata["Description-Content-Type"] == "text/markdown"
    assert pkg_info.split(b"\n\n", 1)[1].rstrip(b"\n") == (PYTHON_ROOT / project["readme"]).read_bytes().rstrip(b"\n")
    assert metadata.get_all("Author", []) == [author["name"] for author in project["authors"]]
    assert metadata.get_all("Classifier", []) == project["classifiers"]

    urls = dict(value.split(", ", 1) for value in metadata.get_all("Project-URL", []))
    assert urls == project["urls"]
    assert set(metadata.get_all("Provides-Extra", [])) == set(project["optional-dependencies"])

    expected_requirements = {str(Requirement(requirement)) for requirement in project["dependencies"]}
    expected_requirements.update(
        _extra_requirement(requirement, extra)
        for extra, requirements in project["optional-dependencies"].items()
        for requirement in requirements
    )
    assert {
        str(Requirement(requirement)) for requirement in metadata.get_all("Requires-Dist", [])
    } == expected_requirements

    requirements = [Requirement(value) for value in metadata.get_all("Requires-Dist", [])]
    for extra, expected in (
        ("", {"adbc-driver-manager"}),
        ("dbapi", {"adbc-driver-manager", "pyarrow"}),
        ("pandas", {"adbc-driver-manager", "pyarrow", "pandas"}),
    ):
        assert {
            requirement.name
            for requirement in requirements
            if requirement.marker is None or requirement.marker.evaluate({"extra": extra})
        } == expected


def test_license_copies_match_the_repository_files() -> None:
    # setup.py lists the license files, which differ for editable installs.
    assert "license-files" not in PYPROJECT["project"]
    # Copies keep license files inside the Python project and work on Windows.
    for document in ("LICENSE", "NOTICE"):
        assert (PYTHON_ROOT / document).read_bytes() == (REPOSITORY_ROOT / document).read_bytes()


def test_aarch64_wheels_drop_only_the_flag_gnu_ld_refuses() -> None:
    config = PYPROJECT["tool"]["cibuildwheel"]
    (override,) = config["overrides"]
    assert override["select"] == "*-manylinux_aarch64"
    # Without this, the override replaces the Linux environment instead of extending it.
    assert override["inherit"]["environment"] == "append"
    assert list(override["environment"]) == ["RUSTFLAGS"]
    icf = " -Clink-arg=-Wl,--icf=all"
    linux = config["linux"]["environment"]["RUSTFLAGS"]
    assert linux.endswith(icf)
    assert override["environment"]["RUSTFLAGS"] == linux.removesuffix(icf)


def test_sdist_carries_the_license_files_setuptools_will_look_for(
    sdist_archive: Path, checkout: Path, tmp_path: Path
) -> None:
    with tarfile.open(sdist_archive) as archive:
        for document in LICENSE_FILES:
            expected = (checkout / "python" / document).read_bytes()
            # PyPI resolves License-File against PKG-INFO at the archive root.
            assert _archive_file(archive, document) == expected
            # Wheel builds resolve setup.py's license_files against the staged python/ directory.
            assert _archive_file(archive, f"python/{document}") == expected
        pkg_info = _archive_file(archive, "PKG-INFO")
        archive.extractall(tmp_path, filter="data")

    metadata = BytesParser(policy=policy.default).parsebytes(pkg_info)
    assert metadata.get_all("License-File", []) == list(LICENSE_FILES)
    # A wheel built from the sdist reuses its notices instead of running Cargo.
    (root,) = tmp_path.iterdir()
    assert _licenses.bundle_is_current(root)


def test_sdist_rust_toolchain_is_trimmed_to_a_build(sdist_archive: Path) -> None:
    with tarfile.open(sdist_archive) as archive:
        staged = tomllib.loads(_archive_file(archive, "rust-toolchain.toml").decode("utf-8"))

    # Use the repository compiler without downloading development-only components.
    assert staged == {"toolchain": {"channel": TOOLCHAIN["channel"], "profile": "minimal"}}


def test_cibuildwheel_pins_the_repository_toolchain() -> None:
    # Each cibuildwheel pin overrides rust-toolchain.toml rather than reading it, so a
    # toolchain bump that misses one would build release wheels with the old compiler.
    channel = TOOLCHAIN["channel"]
    cibuildwheel = PYPROJECT["tool"]["cibuildwheel"]

    assert cibuildwheel["environment"]["RUSTUP_TOOLCHAIN"] == channel
    assert cibuildwheel["linux"]["environment"]["RUSTUP_TOOLCHAIN"] == channel
    assert cibuildwheel["linux"]["before-all"].endswith(f"--default-toolchain {channel}")


def test_sdist_excludes_development_environment_and_tool_caches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    shutil.copy2(PYTHON_ROOT / "pyproject.toml", source / "pyproject.toml")
    (source / "licenses").mkdir()
    for document in LICENSE_FILES:
        (source / document).touch()
    for cache in (".venv", ".ruff_cache", "tests/.pytest_cache"):
        directory = source / cache / "0.1"
        directory.mkdir(parents=True)
        (directory / "cached.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(build_backend, "HERE", source)
    staged = tmp_path / "staged"
    staged.mkdir()

    build_backend._stage_sdist(staged)

    assert (staged / "python" / "pyproject.toml").is_file()
    assert not [path for path in (staged / "python").rglob("*") if path.name == ".venv" or path.name.endswith("_cache")]


@pytest.mark.parametrize("relative_paths", [False, True])
def test_editable_install_exposes_sources_without_building_rust(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, relative_paths: bool
) -> None:
    def unexpected_build(repository_root: Path) -> Path:
        pytest.fail("editable installs must not build the Rust driver")

    def unexpected_notices(root: Path) -> Path:
        pytest.fail("editable installs carry no native library, so they need no dependency notices")

    monkeypatch.setattr(_build_support, "build_or_find_library", unexpected_build)
    monkeypatch.setattr(build_backend, "ensure_bundle", unexpected_notices)
    monkeypatch.chdir(tmp_path)
    output = Path() if relative_paths else tmp_path
    metadata_directory = output / "metadata"
    metadata_directory.mkdir()
    dist_info = build_backend.prepare_metadata_for_build_editable(str(metadata_directory))
    wheel = build_backend.build_editable(str(output), metadata_directory=str(metadata_directory / dist_info))
    assert Path.cwd() == tmp_path

    with zipfile.ZipFile(tmp_path / wheel) as archive:
        licenses = sorted(name for name in archive.namelist() if name.startswith(f"{dist_info}/licenses/"))
        assert licenses == [f"{dist_info}/licenses/{document}" for document in ("LICENSE", "NOTICE")]
        for document in ("LICENSE", "NOTICE"):
            assert archive.read(f"{dist_info}/licenses/{document}") == (PYTHON_ROOT / document).read_bytes()
        paths = [name for name in archive.namelist() if name.endswith(".pth")]
        assert len(paths) == 1
        assert str(PYTHON_ROOT / "src") in archive.read(paths[0]).decode("utf-8")
        metadata = BytesParser(policy=policy.default).parsebytes(archive.read(f"{dist_info}/WHEEL"))
        assert metadata["Root-Is-Purelib"] == "true"
        assert metadata.get_all("Tag") == ["py3-none-any"]


def test_sdist_carries_every_rust_target_the_manifest_declares(sdist_archive: Path) -> None:
    # Cargo resolves every declared target's source path while parsing Cargo.toml,
    # so any target missing from the sdist fails `pip install` with a manifest error.
    with tarfile.open(sdist_archive) as archive:
        root = next(member.name for member in archive.getmembers() if member.isdir())
        names = set(archive.getnames())
        manifest = tomllib.loads(_archive_file(archive, "Cargo.toml").decode("utf-8"))

    conventional_directory = {"bin": "src/bin", "bench": "benches", "example": "examples", "test": "tests"}
    targets = [(kind, target) for kind in conventional_directory for target in manifest.get(kind, [])]
    # No targets would mean the manifest was misread, not that every target was staged.
    assert targets
    for kind, target in targets:
        name, directory = target["name"], conventional_directory[kind]
        candidates = [target["path"]] if "path" in target else [f"{directory}/{name}.rs", f"{directory}/{name}/main.rs"]
        assert any(f"{root}/{candidate}" in names for candidate in candidates), (
            f"[[{kind}]] {name} wants one of {candidates}, none staged"
        )


@pytest.fixture
def license_checkout(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Path, FakeNotices]:
    root = tmp_path / "checkout"
    for relative in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "python/_licenses.py"):
        destination = root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPOSITORY_ROOT / relative, destination)
    shutil.copytree(REPOSITORY_ROOT / "tools/license-sources", root / "tools/license-sources")
    notices = FakeNotices()
    monkeypatch.setattr(_licenses, "collect_notices", notices)
    assert _licenses.ensure_bundle(root) == root / "python/licenses"
    assert notices.roots == [root]
    for name, text in FAKE_NOTICES.items():
        assert (root / "python/licenses" / name).read_text(encoding="utf-8") == text
    return root, notices


def test_license_bundle_is_reused_while_current(license_checkout: tuple[Path, FakeNotices]) -> None:
    root, notices = license_checkout
    assert _licenses.bundle_is_current(root)
    _licenses.ensure_bundle(root)
    assert notices.roots == [root]


@pytest.mark.parametrize(
    ("document", "change"),
    [
        pytest.param("Cargo.lock", lambda text: text + "\n# Changed\n", id="lock"),
        pytest.param("Cargo.toml", lambda text: text + "\n# Changed\n", id="manifest"),
        pytest.param(
            "Cargo.lock",
            lambda text: text.replace('name = "adbc_core"\nversion = "', 'name = "adbc_core"\nversion = "9', 1),
            id="dependency-version",
        ),
        pytest.param("rust-toolchain.toml", lambda text: '[toolchain]\nchannel = "other"\n', id="toolchain"),
        pytest.param("python/_licenses.py", lambda text: text + "\n# Changed\n", id="generator"),
        pytest.param("tools/license-sources/sources.json", lambda text: text + "\n", id="supplements"),
    ],
)
def test_license_bundle_regenerates_after_its_inputs_change(
    license_checkout: tuple[Path, FakeNotices], document: str, change: Callable[[str], str]
) -> None:
    root, notices = license_checkout
    path = root / document
    text = path.read_text(encoding="utf-8")
    assert change(text) != text
    path.write_text(change(text), encoding="utf-8")
    assert not _licenses.bundle_is_current(root)
    _licenses.ensure_bundle(root)
    assert notices.roots == [root, root]
    assert _licenses.bundle_is_current(root)


def test_license_bundle_ignores_the_crate_version(license_checkout: tuple[Path, FakeNotices]) -> None:
    root, _notices = license_checkout
    for document in ("Cargo.lock", "Cargo.toml"):
        path = root / document
        text = path.read_text(encoding="utf-8")
        crate = 'name = "bigquery-adbc"\nversion = '
        bumped = text.replace(f'{crate}"{VERSION}"', f'{crate}"99.0.0"')
        assert bumped != text
        path.write_text(bumped, encoding="utf-8")
    assert _licenses.bundle_is_current(root)


@pytest.mark.parametrize("document", [*_licenses.BUNDLE_FILES, _licenses.STAMP])
def test_license_bundle_regenerates_missing_or_changed_files(
    license_checkout: tuple[Path, FakeNotices], document: str
) -> None:
    root, notices = license_checkout
    path = root / "python/licenses" / document
    path.write_text("incomplete notices")
    assert not _licenses.bundle_is_current(root)
    path.unlink()
    assert not _licenses.bundle_is_current(root)
    _licenses.ensure_bundle(root)
    assert notices.roots == [root, root]
    assert _licenses.bundle_is_current(root)


def test_interrupted_license_generation_leaves_no_current_bundle(
    monkeypatch: pytest.MonkeyPatch, license_checkout: tuple[Path, FakeNotices]
) -> None:
    root, _notices = license_checkout
    (root / "Cargo.lock").write_text("# Changed\n", encoding="utf-8")
    replace = _licenses._replace

    def interrupted(path: Path, text: str) -> None:
        if path.name == "RUST-STD.html":
            raise KeyboardInterrupt
        replace(path, text)

    monkeypatch.setattr(_licenses, "_replace", interrupted)
    with pytest.raises(KeyboardInterrupt):
        _licenses.ensure_bundle(root)
    assert not (root / "python/licenses" / _licenses.STAMP).exists()
    assert not _licenses.bundle_is_current(root)


def test_license_hashes_accept_windows_line_endings(license_checkout: tuple[Path, FakeNotices]) -> None:
    root, _notices = license_checkout
    for path in root.rglob("*"):
        if path.is_file():
            path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
    assert _licenses.bundle_is_current(root)


def test_editable_installs_list_only_the_project_license(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(_licenses.EDITABLE_ENV, "1")
    assert _licenses.license_files() == ["LICENSE", "NOTICE"]
    monkeypatch.setenv(_licenses.EDITABLE_ENV, "0")
    assert _licenses.license_files() == list(LICENSE_FILES)


def test_license_graph_includes_build_dependencies_but_not_development_only() -> None:
    def dependency(package: str, *kinds: str | None) -> dict:
        return {"pkg": package, "dep_kinds": [{"kind": kind} for kind in kinds]}

    metadata = {
        "resolve": {
            "root": "root",
            "nodes": [
                {
                    "id": "root",
                    "deps": [
                        dependency("runtime", None, "dev"),
                        dependency("build", "build"),
                        dependency("dev", "dev"),
                    ],
                },
                {"id": "runtime", "deps": [dependency("transitive", None)]},
                {"id": "build", "deps": []},
                {"id": "transitive", "deps": []},
                {"id": "dev", "deps": []},
            ],
        }
    }
    assert _licenses.reachable_packages(metadata) == {"root", "runtime", "build", "transitive"}


def _fixture_package(directory: Path, source: str = "registry+fixture") -> dict:
    return {
        "name": "fixture",
        "version": "1",
        "manifest_path": str(directory / "Cargo.toml"),
        "source": source,
        "license_file": None,
    }


def test_collects_nested_licenses_notices_and_source_copyrights(tmp_path: Path) -> None:
    (tmp_path / "LICENSE").write_text("Top-level license terms\n")
    (tmp_path / "third_party").mkdir()
    (tmp_path / "third_party/NOTICE").write_text("Third-party attribution\n")
    (tmp_path / "third_party/COPYING").write_text("Additional license terms\n")
    (tmp_path / "UNLICENSE").write_text("Public domain dedication\n")
    (tmp_path / "native.c").write_text(
        "/* Copyright Example Authors\n * Permission is hereby granted...\n */\nint x;\n"
    )
    documents = _licenses.package_documents(_fixture_package(tmp_path), {})
    assert documents["third_party/NOTICE"] == "Third-party attribution\n"
    assert documents["third_party/COPYING"] == "Additional license terms\n"
    assert documents["UNLICENSE"] == "Public domain dedication\n"
    assert "Copyright Example Authors" in documents["native.c (source notice 1)"]
    assert "int x" not in documents["native.c (source notice 1)"]


def test_missing_dependency_license_requires_review(tmp_path: Path) -> None:
    (tmp_path / "lib.rs").write_text("// Copyright Example Authors\nfn main() {}\n")
    with pytest.raises(RuntimeError, match="No complete license text found"):
        _licenses.package_documents(_fixture_package(tmp_path), {})


@pytest.mark.parametrize(
    ("system", "binary_format", "architecture", "platform_key", "filename"),
    [
        ("Linux", "elf", "x86_64", "linux_amd64", "libadbc_driver_bigquery.so"),
        ("Darwin", "macho", "aarch64", "macos_arm64", "libadbc_driver_bigquery.dylib"),
        ("Windows", "pe", "x86_64", "windows_amd64", "adbc_driver_bigquery.dll"),
    ],
)
def test_native_archives_carry_manifest_library_and_complete_licenses(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    system: str,
    binary_format: str,
    architecture: str,
    platform_key: str,
    filename: str,
) -> None:
    library = tmp_path / "custom-driver-build"
    library.write_bytes(b"native fixture")
    library.chmod(0o600)
    licenses = {}
    for document in LICENSE_FILES:
        licenses[document] = tmp_path / "notices" / document
        licenses[document].parent.mkdir(parents=True, exist_ok=True)
        licenses[document].write_text(f"{document} fixture\n", encoding="utf-8")
        licenses[document].chmod(0o600)
    monkeypatch.setattr(_build_support.platform, "system", lambda: system)
    monkeypatch.setattr(
        package_native, "validate_native_library", lambda path: NativeBinaryInfo(binary_format, architecture)
    )
    with pytest.raises(RuntimeError, match="exactly the license files"):
        package_native.package_library(REPOSITORY_ROOT, library, {"LICENSE": licenses["LICENSE"]}, tmp_path / "output")
    result = package_native.package_library(REPOSITORY_ROOT, library, licenses, tmp_path / "output")
    if binary_format == "pe":
        with zipfile.ZipFile(result) as archive:
            contents = {name.split("/", 1)[1]: archive.read(name) for name in archive.namelist()}
    else:
        with tarfile.open(result) as archive:
            contents = {}
            for member in archive.getmembers():
                source = archive.extractfile(member)
                assert source is not None
                relative = member.name.split("/", 1)[1]
                contents[relative] = source.read()
                # Root extracts with these owners, and the library and checkout modes may be 0600.
                assert (member.uid, member.gid, member.uname, member.gname) == (0, 0, "", "")
                assert member.mode == (0o755 if relative == filename else 0o644)
    assert contents[filename] == b"native fixture"
    assert library.name not in contents
    assert set(contents) == {filename, package_native.MANIFEST_NAME, *LICENSE_FILES}
    for document in LICENSE_FILES:
        assert contents[document] == licenses[document].read_bytes()
    manifest = tomllib.loads(contents[package_native.MANIFEST_NAME].decode())
    assert manifest["version"] == VERSION
    assert manifest["Driver"]["entrypoint"] in _build_support._REQUIRED_SYMBOLS
    shared = manifest["Driver"]["shared"]
    assert set(shared) == {"linux_amd64", "linux_arm64", "macos_arm64", "windows_amd64"}
    assert PureWindowsPath(shared[platform_key]).name == filename


def test_native_archives_refuse_intel_macos() -> None:
    with pytest.raises(RuntimeError, match="No reviewed license bundle for macos/x86_64"):
        package_native.release_suffix(REPOSITORY_ROOT, NativeBinaryInfo("macho", "x86_64"))


def test_compressed_library_uses_the_name_dbt_builds_download(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    zstd = pytest.importorskip("compression.zstd")
    library = tmp_path / "custom-driver-build"
    library.write_bytes(b"native fixture")
    monkeypatch.setattr(_build_support.platform, "system", lambda: "Linux")
    monkeypatch.setattr(package_native, "validate_native_library", lambda path: NativeBinaryInfo("elf", "x86_64"))
    result = package_native.compress_library(REPOSITORY_ROOT, library, tmp_path / "output")
    assert result.name == f"libadbc_driver_bigquery-{VERSION}-linux-x86_64.so.zst"
    assert zstd.decompress(result.read_bytes()) == b"native fixture"


def test_native_archives_can_take_the_library_from_a_wheel(tmp_path: Path) -> None:
    filename = _build_support.native_library_name()
    wheel = tmp_path / "driver.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("other/file", b"")
    with pytest.raises(RuntimeError, match="does not contain"):
        package_native.library_from_wheel(wheel, tmp_path)

    with zipfile.ZipFile(wheel, "a") as archive:
        archive.writestr(f"{_build_support.PACKAGE}/{filename}", b"native fixture")
    library = package_native.library_from_wheel(wheel, tmp_path)
    assert library.name == filename
    assert library.read_bytes() == b"native fixture"


def test_native_archives_take_the_notices_a_wheel_ships(tmp_path: Path) -> None:
    wheel = tmp_path / "driver.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        for document in LICENSE_FILES[:-1]:
            archive.writestr(f"bigquery_adbc-0.1.0.dist-info/licenses/{document}", f"{document} from the wheel")
    with pytest.raises(RuntimeError, match=r"does not carry licenses/RUST-STD\.html"):
        package_native.licenses_from_wheel(wheel, tmp_path / "extracted")

    with zipfile.ZipFile(wheel, "a") as archive:
        archive.writestr(f"bigquery_adbc-0.1.0.dist-info/licenses/{LICENSE_FILES[-1]}", "notices from the wheel")
    licenses = package_native.licenses_from_wheel(wheel, tmp_path / "extracted")
    assert set(licenses) == set(LICENSE_FILES)
    assert licenses["LICENSE"].read_text() == "LICENSE from the wheel"
    assert licenses[LICENSE_FILES[-1]].read_text() == "notices from the wheel"


def test_native_archives_of_checkout_builds_generate_their_notices(
    monkeypatch: pytest.MonkeyPatch, checkout: Path
) -> None:
    (checkout / "python/licenses" / _licenses.STAMP).unlink()
    notices = FakeNotices()
    monkeypatch.setattr(_licenses, "collect_notices", notices)
    licenses = package_native.checkout_licenses(checkout)
    assert notices.roots == [checkout]
    assert licenses == {document: checkout / "python" / document for document in LICENSE_FILES}


def test_built_wheel_preserves_dependency_licenses(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, checkout: Path, isolated_backend: FakeNotices
) -> None:
    # A stale bundle is regenerated before the wheel is built.
    (checkout / "python/licenses" / _licenses.STAMP).unlink()
    library = tmp_path / _build_support.native_library_name()
    header = bytearray(20)
    header[:4] = b"\x7fELF"
    header[5] = 1
    struct.pack_into("<H", header, 18, 62)
    library.write_bytes(header)
    monkeypatch.setattr(_build_support, "build_or_find_library", lambda root: library)
    # This fixture is ELF regardless of the test host.
    monkeypatch.setattr(_build_support, "native_library_name", lambda: library.name)
    monkeypatch.setattr(_build_support.bdist_wheel, "get_tag", lambda self: ("py3", "none", "linux_x86_64"))
    wheel = tmp_path / build_backend.build_wheel(str(tmp_path))
    assert isolated_backend.roots == [checkout]
    with zipfile.ZipFile(wheel) as archive:
        for document in LICENSE_FILES:
            name = next(name for name in archive.namelist() if name.endswith(f".dist-info/licenses/{document}"))
            assert archive.read(name) == (checkout / "python" / document).read_bytes()
        for name, text in FAKE_NOTICES.items():
            assert archive.read(f"bigquery_adbc-{VERSION}.dist-info/licenses/licenses/{name}").decode() == text


@pytest.mark.parametrize("corruption", ["missing", "modified"])
def test_wheel_verification_rejects_lost_dependency_notices(
    tmp_path: Path, checkout: Path, isolated_backend: FakeNotices, corruption: str
) -> None:
    wheel = tmp_path / "bigquery_adbc-0.1.0-py3-none-linux_x86_64.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("bigquery_adbc/driver.so", b"fixture")
        archive.writestr("bigquery_adbc/py.typed", b"")
        for document in LICENSE_FILES:
            if document == "licenses/THIRD_PARTY_LICENSES.txt" and corruption == "missing":
                continue
            contents = (checkout / "python" / document).read_bytes()
            if document == "licenses/THIRD_PARTY_LICENSES.txt" and corruption == "modified":
                contents = b"incomplete notices"
            archive.writestr(f"bigquery_adbc-0.1.0.dist-info/licenses/{document}", contents)
    with pytest.raises(RuntimeError, match=r"license contents|carries no PEP 639"):
        build_backend._verify_wheel(wheel)


def test_git_dependency_keeps_each_ancestor_license(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    (tmp_path / "LICENSE").write_text("Repository license\n")
    (tmp_path / "NOTICE").write_text("Repository notice\n")
    crate = tmp_path / "crates/fixture"
    crate.mkdir(parents=True)
    (crate / "LICENSE").write_text("Crate license\n")
    (crate.parent / "LICENSE").write_text("Intermediate license\n")
    documents = _licenses.package_documents(_fixture_package(crate, "git+fixture"), {})
    assert {"Repository license\n", "Repository notice\n", "Crate license\n", "Intermediate license\n"} <= set(
        documents.values()
    )
