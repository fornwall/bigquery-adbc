"""Generate the native library's dependency notices that wheels, sdists and native archives ship.

The notices are build outputs. A build writes them to ``python/licenses/``, which Git ignores,
and reuses them while the locked dependencies, the pinned toolchain and this generator stay the
same. An sdist carries the bundle it was built with, so building its wheel needs no Cargo metadata.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import tomllib
from pathlib import Path

LICENSE_FILES = ("LICENSE", "NOTICE", "licenses/THIRD_PARTY_LICENSES.txt", "licenses/RUST-STD.html")
BUNDLE_DIRECTORY = "python/licenses"
BUNDLE_FILES = ("THIRD_PARTY_LICENSES.txt", "RUST-STD.html")
# Records the inputs and contents of a complete bundle. It is written last and never shipped.
STAMP = "manifest.json"
# The build backend sets this to "1" for editable installs, which carry no native library.
EDITABLE_ENV = "BIGQUERY_ADBC_BUILD_EDITABLE"

# Keep this union aligned with the release wheel platforms. Build dependencies
# are included conservatively; development-only dependencies are not traversed.
TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
)
DOCUMENT_PREFIXES = ("LICENSE", "LICENCE", "UNLICENSE", "COPYING", "NOTICE", "COPYRIGHT")
SOURCE_SUFFIXES = {".rs", ".c", ".h", ".cc", ".cpp", ".inc", ".s", ".asm", ".pl"}
# Both Cargo.toml and Cargo.lock spell the crate's version this way. Releases change only this,
# and it cannot affect which notices the bundle needs.
CRATE_VERSION = re.compile(r'^(name = "bigquery-adbc"\nversion = )"[^"]*"$', re.MULTILINE)


def license_files() -> list[str]:
    """Return the PEP 639 license files of the distribution being built.

    An editable install exposes the Python sources without the native library, so it ships only
    the project's own license and needs no Rust toolchain to generate the dependency notices.
    """

    if os.environ.get(EDITABLE_ENV) == "1":
        return [document for document in LICENSE_FILES if not document.startswith("licenses/")]
    return list(LICENSE_FILES)


def text_hash(path: Path) -> str:
    # Git may check text files out with CRLF on Windows.
    return hashlib.sha256(path.read_text(encoding="utf-8").encode()).hexdigest()


def input_hash(path: Path) -> str:
    text = CRATE_VERSION.sub(r"\1", path.read_text(encoding="utf-8"))
    return hashlib.sha256(text.encode()).hexdigest()


def bundle_inputs(root: Path) -> dict[str, str]:
    sources = sorted((root / "tools/license-sources").iterdir())
    paths = [root / "Cargo.toml", root / "Cargo.lock", root / "python/_licenses.py", *sources]
    inputs = {path.relative_to(root).as_posix(): input_hash(path) for path in paths}
    with (root / "rust-toolchain.toml").open("rb") as source:
        # The sdist omits development components from this file.
        inputs["rust-toolchain"] = tomllib.load(source)["toolchain"]["channel"]
    return inputs


def bundle_is_current(root: Path) -> bool:
    """Return whether ``root``'s bundle is complete, unmodified and generated from its inputs."""

    directory = root / BUNDLE_DIRECTORY
    inputs = bundle_inputs(root)
    try:
        stamp = json.loads((directory / STAMP).read_text(encoding="utf-8"))
        files = {name: text_hash(directory / name) for name in BUNDLE_FILES}
        return stamp == {"inputs": inputs, "files": files}
    except (OSError, ValueError):
        return False


def ensure_bundle(root: Path) -> Path:
    """Generate ``root``'s dependency notices unless they are current, and return their directory."""

    directory = root / BUNDLE_DIRECTORY
    if bundle_is_current(root):
        return directory
    notices = collect_notices(root)
    directory.mkdir(parents=True, exist_ok=True)
    stamp = directory / STAMP
    # An interrupted write must not leave a bundle that looks current.
    stamp.unlink(missing_ok=True)
    for name, text in notices.items():
        _replace(directory / name, text)
    files = {name: text_hash(directory / name) for name in BUNDLE_FILES}
    _replace(stamp, json.dumps({"inputs": bundle_inputs(root), "files": files}, indent=2, sort_keys=True) + "\n")
    return directory


def _replace(path: Path, text: str) -> None:
    # A concurrent build reading the bundle sees the old or the new file, never a partial one.
    partial = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    partial.write_text(text, encoding="utf-8", newline="\n")
    partial.replace(path)


def _run(root: Path, *arguments: str) -> str:
    try:
        return subprocess.check_output(arguments, cwd=root, text=True)
    except FileNotFoundError as error:
        raise RuntimeError(
            f"{arguments[0]} was not found: generating the dependency license notices requires "
            "the pinned Rust toolchain (install one from https://rustup.rs)."
        ) from error


def normalized_text(text: str) -> str:
    # Preserve notice wording while avoiding trailing whitespace in generated files.
    return "\n".join(line.rstrip() for line in text.splitlines()) + "\n"


def reachable_packages(metadata: dict) -> set[str]:
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    pending = [metadata["resolve"]["root"]]
    visited = set()
    while pending:
        package = pending.pop()
        if package in visited:
            continue
        visited.add(package)
        pending.extend(
            dependency["pkg"]
            for dependency in nodes[package]["deps"]
            if any(kind["kind"] != "dev" for kind in dependency["dep_kinds"])
        )
    return visited


def leading_notices(source: str, suffix: str) -> list[str]:
    """Retain copyright/license comment blocks before the first code token."""
    line_marker = r"\#" if suffix == ".pl" else ";" if suffix == ".asm" else "//"
    comment = re.compile(rf"\s*(/\*.*?\*/|(?:{line_marker}[^\n]*(?:\n|$))+)", re.DOTALL)
    notices = []
    position = 0
    while match := comment.match(source, position):
        text = match[1].strip()
        if re.search(r"copyright|SPDX-License-Identifier|permission is hereby granted", text, re.IGNORECASE):
            notices.append(text + "\n")
        position = match.end()
    return notices


def load_supplements(root: Path) -> dict[str, dict]:
    """Read the reviewed license texts for crates that do not package their own."""

    sources = root / "tools/license-sources"
    entries = json.loads((sources / "sources.json").read_text(encoding="utf-8"))
    return {
        key: {
            "revision": entry["revision"],
            "documents": {
                url: (sources / filename).read_text(encoding="utf-8") for filename, url in entry["files"].items()
            },
        }
        for key, entry in entries.items()
    }


def package_documents(package: dict, supplements: dict[str, dict]) -> dict[str, str]:
    directory = Path(package["manifest_path"]).parent
    documents = {}
    for path in sorted(directory.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(directory)
        if any(part.upper().startswith(DOCUMENT_PREFIXES) for part in relative.parts):
            documents[relative.as_posix()] = path.read_text(encoding="utf-8")
        elif path.suffix.lower() in SOURCE_SUFFIXES:
            for index, notice in enumerate(leading_notices(path.read_text(encoding="utf-8"), path.suffix.lower())):
                documents[f"{relative.as_posix()} (source notice {index + 1})"] = notice
    if package["license_file"]:
        documents[package["license_file"]] = (directory / package["license_file"]).read_text(encoding="utf-8")
    if package["source"].startswith("git+"):
        # Each directory up to the checkout root may carry the upstream repository's notices.
        for depth, parent in enumerate((directory, *directory.parents)):
            for path in sorted(parent.iterdir()):
                if path.name.upper().startswith(DOCUMENT_PREFIXES):
                    for document in sorted(path.rglob("*")) if path.is_dir() else [path]:
                        if document.is_file():
                            label = "../" * depth + document.relative_to(parent).as_posix()
                            documents[f"upstream {label}"] = document.read_text(encoding="utf-8")
            if (parent / ".git").exists():
                break
        else:
            raise RuntimeError(f"Cannot locate Git checkout for {package['name']}")
    key = f"{package['name']} {package['version']}"
    if supplement := supplements.get(key):
        vcs = json.loads((directory / ".cargo_vcs_info.json").read_text(encoding="utf-8"))
        if vcs["git"]["sha1"] != supplement["revision"]:
            raise RuntimeError(f"License supplement revision mismatch: {key}")
        documents.update(supplement["documents"])
    # A source header may carry attribution without the complete license terms.
    # The one source-only license below is tonic-prost's full MIT header.
    has_license = any(
        any(word in label.upper() for word in ("LICENSE", "LICENCE", "COPYING"))
        or "Permission is hereby granted" in text
        for label, text in documents.items()
    )
    if not has_license:
        raise RuntimeError(f"No complete license text found for {key}; add a reviewed license supplement")
    return documents


def collect_notices(root: Path) -> dict[str, str]:
    """Collect the locked native dependencies' license texts and the standard library's notices."""

    toolchain = bundle_inputs(root)["rust-toolchain"]
    version = _run(root, "rustc", "--version").split()[1]
    if version != toolchain:
        raise RuntimeError(f"Use the pinned Rust {toolchain}, found {version}")
    packages = {}
    selected = set()
    for target in TARGETS:
        metadata = json.loads(
            _run(root, "cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", target)
        )
        packages.update((package["id"], package) for package in metadata["packages"])
        selected.update(reachable_packages(metadata))
    supplements = load_supplements(root)
    documents: dict[str, str] = {}
    labels = set()
    entries = []
    for package in sorted(
        (packages[key] for key in selected), key=lambda package: (package["name"], package["version"])
    ):
        if package["source"] is None:
            local = Path(package["manifest_path"]).resolve().relative_to(root.resolve()).as_posix()
            if local != "Cargo.toml":
                raise RuntimeError(f"Review licensing of new local dependency: {local}")
            continue
        if not package["license"]:
            raise RuntimeError(f"Missing license declaration: {package['name']}")
        label = f"{package['name']} {package['version']}"
        labels.add(label)
        entries.extend(["", label, f"License declaration: {package['license']}", f"Source: {package['source']}"])
        for path, content in sorted(package_documents(package, supplements).items()):
            content = normalized_text(content)
            digest = hashlib.sha256(content.encode()).hexdigest()
            documents[digest] = content
            entries.append(f"  [{digest}] {path}")
    if obsolete := supplements.keys() - labels:
        raise RuntimeError(f"Remove obsolete license supplements: {obsolete}")
    preamble = [
        "Third-party licenses and notices for bigquery-adbc",
        "Generated from the locked dependencies by the bigquery-adbc build; do not edit.",
        "",
        "This inventory covers the union of normal and build dependencies for the",
        "release targets below. Some components are build-only or platform-specific.",
        "License alternatives and additional notices are reproduced as supplied by",
        "upstream; their inclusion does not change the project's Apache-2.0 license.",
        "The Rust standard library's notices are provided separately in RUST-STD.html.",
        "",
        *TARGETS,
        "",
        "DEPENDENCIES AND DOCUMENT REFERENCES",
    ]
    for digest, content in sorted(documents.items()):
        entries.extend(["", "=" * 78, f"DOCUMENT {digest}", "=" * 78, content])
    sysroot = Path(_run(root, "rustc", "--print", "sysroot").strip())
    notices = {
        "THIRD_PARTY_LICENSES.txt": "\n".join(preamble + entries),
        "RUST-STD.html": (sysroot / "share/doc/rust/COPYRIGHT-library.html").read_text(encoding="utf-8"),
    }
    return {name: normalized_text(text) for name, text in notices.items()}
