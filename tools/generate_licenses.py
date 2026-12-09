# /// script
# requires-python = ">=3.11"
# ///
"""Write the license notices of the driver's dependencies to licenses/, which wheels and sdists ship.

Run this with the pinned Rust toolchain before building a package to redistribute. A dependency
without complete license text fails: add the text and its upstream URL to tools/license-sources.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# The platforms of the release wheels.
TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
)
DOCUMENT_PREFIXES = ("LICENSE", "LICENCE", "UNLICENSE", "COPYING", "NOTICE", "COPYRIGHT")
SOURCE_SUFFIXES = {".rs", ".c", ".h", ".cc", ".cpp", ".inc", ".s", ".asm", ".pl"}
PREAMBLE = """\
Third-party licenses and notices for bigquery-adbc
Generated from the locked dependencies by tools/generate_licenses.py; do not edit.

This inventory covers the union of normal and build dependencies for the
release targets below. Some components are build-only or platform-specific.
License alternatives and additional notices are reproduced as supplied by
upstream; their inclusion does not change the project's Apache-2.0 license.
The Rust standard library's notices are provided separately in RUST-STD.html.

{targets}

DEPENDENCIES AND DOCUMENT REFERENCES"""


def run(*command: str) -> str:
    return subprocess.run(command, cwd=ROOT, check=True, stdout=subprocess.PIPE, encoding="utf-8").stdout


def normalized(text: str) -> str:
    return "\n".join(line.rstrip() for line in text.splitlines()) + "\n"


def dependencies() -> list[dict]:
    """Return the locked normal and build dependencies of the driver on every release platform."""

    packages = {}
    for target in TARGETS:
        arguments = ("--locked", "--format-version", "1", "--filter-platform", target)
        metadata = json.loads(run("cargo", "metadata", *arguments))
        by_id = {package["id"]: package for package in metadata["packages"]}
        nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
        pending, visited = [metadata["resolve"]["root"]], set()
        while pending:
            visited.add(package := pending.pop())
            for dependency in nodes[package]["deps"]:
                if dependency["pkg"] not in visited and any(kind["kind"] != "dev" for kind in dependency["dep_kinds"]):
                    packages[dependency["pkg"]] = by_id[dependency["pkg"]]
                    pending.append(dependency["pkg"])
    return sorted(packages.values(), key=lambda package: (package["name"], package["version"]))


def source_notices(path: Path) -> list[str]:
    """Return the copyright and license comments above the first line of code."""

    marker = {".pl": r"\#", ".asm": ";"}.get(path.suffix.lower(), "//")
    comment = re.compile(rf"\s*(/\*.*?\*/|(?:{marker}[^\n]*(?:\n|$))+)", re.DOTALL)
    source = path.read_text(encoding="utf-8")
    notices = []
    position = 0
    while match := comment.match(source, position):
        if re.search(r"copyright|SPDX-License-Identifier|permission is hereby granted", match[1], re.IGNORECASE):
            notices.append(match[1].strip())
        position = match.end()
    return notices


def package_documents(directory: Path) -> dict[str, str]:
    """Return the license texts and notices in a package, by path."""

    documents = {}
    for path in sorted(path for path in directory.rglob("*") if path.is_file()):
        relative = path.relative_to(directory)
        if any(part.upper().startswith(DOCUMENT_PREFIXES) for part in relative.parts):
            documents[relative.as_posix()] = path.read_text(encoding="utf-8")
        elif path.suffix.lower() in SOURCE_SUFFIXES:
            for index, notice in enumerate(source_notices(path), 1):
                documents[f"{relative.as_posix()} (source notice {index})"] = notice
    return documents


def supplemental_documents(supplement: dict, directory: Path) -> dict[str, str]:
    """Return the reviewed license texts of a package that does not carry its own, by upstream URL."""

    vcs = json.loads((directory / ".cargo_vcs_info.json").read_text(encoding="utf-8"))
    if vcs["git"]["sha1"] != supplement["revision"]:
        raise SystemExit(f"tools/license-sources names another revision of {directory.name}")
    sources = ROOT / "tools/license-sources"
    return {url: (sources / name).read_text(encoding="utf-8") for name, url in supplement["files"].items()}


def has_license_text(documents: dict[str, str]) -> bool:
    # A source header may carry attribution without the complete license terms.
    return any(
        any(word in path.upper() for word in ("LICENSE", "LICENCE", "COPYING"))
        or "Permission is hereby granted" in text
        for path, text in documents.items()
    )


def third_party_licenses() -> str:
    supplements = json.loads((ROOT / "tools/license-sources/sources.json").read_text(encoding="utf-8"))
    lines = [PREAMBLE.format(targets="\n".join(TARGETS))]
    texts = {}
    for package in dependencies():
        label = f"{package['name']} {package['version']}"
        directory = Path(package["manifest_path"]).parent
        documents = package_documents(directory)
        if supplement := supplements.pop(label, None):
            documents |= supplemental_documents(supplement, directory)
        if not package["license"] or not has_license_text(documents):
            raise SystemExit(f"{label} has no complete license text; add it to tools/license-sources")
        lines += ["", label, f"License declaration: {package['license']}", f"Source: {package['source']}"]
        for path, text in sorted(documents.items()):
            text = normalized(text)
            digest = hashlib.sha256(text.encode()).hexdigest()
            texts[digest] = text
            lines.append(f"  [{digest}] {path}")
    if supplements:
        raise SystemExit(f"remove obsolete entries from tools/license-sources: {', '.join(supplements)}")
    for digest, text in sorted(texts.items()):
        lines += ["", "=" * 78, f"DOCUMENT {digest}", "=" * 78, text]
    return normalized("\n".join(lines))


def standard_library_licenses() -> str:
    toolchain = tomllib.loads((ROOT / "rust-toolchain.toml").read_text(encoding="utf-8"))["toolchain"]["channel"]
    if (version := run("rustc", "--version").split()[1]) != toolchain:
        raise SystemExit(f"use the pinned Rust {toolchain}, not {version}")
    sysroot = Path(run("rustc", "--print", "sysroot").strip())
    return normalized((sysroot / "share/doc/rust/COPYRIGHT-library.html").read_text(encoding="utf-8"))


if __name__ == "__main__":
    notices = {"THIRD_PARTY_LICENSES.txt": third_party_licenses(), "RUST-STD.html": standard_library_licenses()}
    (ROOT / "licenses").mkdir(exist_ok=True)
    for name, text in notices.items():
        (ROOT / "licenses" / name).write_text(text, encoding="utf-8", newline="\n")
