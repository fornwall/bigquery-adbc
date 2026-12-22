# /// script
# requires-python = ">=3.14"
# ///
"""Repackage a wheel as the native release assets, and print their paths.

Writes an archive with the driver library, a driver manifest and the license notices, and the
library alone in the compressed form that release builds of tools/dbt-build download.
"""

from __future__ import annotations

import argparse
import io
import re
import tarfile
import time
import zipfile
from pathlib import Path

from compression import zstd

# A driver's name is its manifest's file name, so this one can be installed beside another BigQuery
# driver's `bigquery.toml`.
MANIFEST_NAME = "bigquery-adbc.toml"
MANIFEST = r"""# ADBC driver manifest for the BigQuery driver. Install this file in a directory the driver
# manager searches to load the driver by name, as `bigquery-adbc`:
# https://arrow.apache.org/adbc/current/format/driver_manifests.html
#
# Edit `Driver.shared` if the library is elsewhere. A path must be absolute or on the dynamic
# loader's search path; it is not resolved relative to this file.

manifest_version = 1

name = 'BigQuery ADBC driver'
version = '{version}'
license = 'Apache-2.0'
url = 'https://github.com/fornwall/bigquery-adbc'

[ADBC]
version = '1.1.0'

[Driver]
entrypoint = 'AdbcDriverBigqueryInit'

[Driver.shared]
linux_amd64 = '/usr/local/lib/libadbc_driver_bigquery.so'
linux_arm64 = '/usr/local/lib/libadbc_driver_bigquery.so'
macos_arm64 = '/usr/local/lib/libadbc_driver_bigquery.dylib'
windows_amd64 = 'C:\Program Files\ADBC\Drivers\adbc_driver_bigquery.dll'
windows_arm64 = 'C:\Program Files\ADBC\Drivers\adbc_driver_bigquery.dll'
"""
# The platforms of the release assets, by the form of the wheel's platform tag.
PLATFORMS = {
    r"(many)?linux.*_x86_64": "linux-x86_64",
    r"(many)?linux.*_aarch64": "linux-aarch64",
    r"macosx_.*_arm64": "macos-aarch64",
    r"win_amd64": "windows-x86_64",
    r"win_arm64": "windows-aarch64",
}


def wheel_contents(wheel: Path) -> tuple[Path, bytes, dict[str, bytes]]:
    """Return the library's name and bytes, and the license files by path."""

    with zipfile.ZipFile(wheel) as archive:
        # Without directories, which would get the permissions of a file and could not be opened.
        names = [name for name in archive.namelist() if not name.endswith("/")]
        [library] = [name for name in names if re.fullmatch(r"bigquery_adbc/[^/]+\.(so|dylib|dll)", name)]
        licenses = {
            name.partition(".dist-info/licenses/")[2]: archive.read(name)
            for name in names
            if ".dist-info/licenses/" in name
        }
        return Path(Path(library).name), archive.read(library), licenses


def write_archive(path: Path, library: Path, files: dict[str, bytes]) -> None:
    """Write `files` below a directory named like the archive, with the library executable."""

    if path.suffix == ".zip":
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, contents in files.items():
                archive.writestr(f"{path.stem}/{name}", contents)
        return
    with tarfile.open(path, "w:gz") as archive:
        for name, contents in files.items():
            # Owned by root, whoever builds it: extracting as root keeps an archive's owners.
            member = tarfile.TarInfo(f"{path.name.removesuffix('.tar.gz')}/{name}")
            member.mode = 0o755 if name == library.name else 0o644
            member.size = len(contents)
            member.mtime = int(time.time())
            archive.addfile(member, io.BytesIO(contents))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--output-dir", type=Path, default=Path("dist"))
    arguments = parser.parse_args()

    _name, version, *_tags, platform_tag = arguments.wheel.stem.split("-")
    platform = next((name for tag, name in PLATFORMS.items() if re.fullmatch(tag, platform_tag)), None)
    if platform is None:
        parser.error(f"{platform_tag} is not a release platform")
    library, contents, licenses = wheel_contents(arguments.wheel)
    if "licenses/THIRD_PARTY_LICENSES.txt" not in licenses:
        parser.error("the wheel has no dependency notices; run tools/generate_licenses.py before building it")

    arguments.output_dir.mkdir(parents=True, exist_ok=True)
    compressed = arguments.output_dir / f"{library.stem}-{version}-{platform}{library.suffix}.zst"
    compressed.write_bytes(zstd.compress(contents, level=19))
    print(compressed)

    extension = ".zip" if platform.startswith("windows") else ".tar.gz"
    archive = arguments.output_dir / f"bigquery-adbc-{version}-{platform}{extension}"
    manifest = MANIFEST.format(version=version).encode()
    write_archive(archive, library, {library.name: contents, MANIFEST_NAME: manifest, **licenses})
    print(archive)


if __name__ == "__main__":
    main()
