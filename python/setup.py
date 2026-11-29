from __future__ import annotations

from pathlib import Path

from setuptools import find_packages, setup

from _build_support import BinaryDistribution, bdist_wheel, build_py, cargo_version, setup_options
from _licenses import license_files

setup(
    version=cargo_version(Path(__file__).resolve().parent.parent / "Cargo.toml"),
    package_dir={"": "src"},
    packages=find_packages(where="src"),
    package_data={"bigquery_adbc": ["py.typed"]},
    # Not project.license-files: an editable install has no dependency notices to list.
    license_files=license_files(),
    distclass=BinaryDistribution,
    cmdclass={"bdist_wheel": bdist_wheel, "build_py": build_py},
    options=setup_options(),
)
