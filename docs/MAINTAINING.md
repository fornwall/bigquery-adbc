# Packaging and releasing

## Packaging

The source distribution and the wheel are built from the root of the repository. Every package ships
the licenses of the libraries it contains, so generate those first, and again after the dependencies
or the Rust version change. `uv build` refuses to make a source distribution without them.

```sh
python3 tools/generate_licenses.py
uv build
uv run tools/package_native.py dist/*.whl
```

1. `generate_licenses.py` writes the notices to `licenses/`, from the locked dependencies and the
   installed Rust toolchain. If a dependency has no license text, add the text you reviewed and its
   source to [tools/license-sources](../tools/license-sources).
2. `uv build` compiles the driver and writes the source distribution and the wheel to `dist/`. To
   package a library that you already built from the same checkout, set
   `BIGQUERY_ADBC_BUILD_LIBRARY` to its absolute path.
3. `package_native.py` repackages the wheel for use [without Python](NATIVE.md). It writes an
   archive with the library, a driver manifest and the notices, and a compressed copy of the library
   for the [patched dbt](../tools/dbt-build/README.md). `--output-dir` selects another directory.

A wheel built this way on Linux needs the C library version of your machine or a newer one. The
[release workflow](../.github/workflows/release.yml) builds portable wheels with cibuildwheel.

## Releasing

1. Update `version` in [Cargo.toml](../Cargo.toml). The Python package takes its version from there.
2. In the [changelog](../CHANGELOG.md), move the unreleased entries under a `## [X.Y.Z]` heading.
   The text up to the next version becomes the release notes on GitHub, where relative links do not
   work, so use complete URLs.
3. Push to `main` and wait until CI and the wheel jobs of the release workflow have passed on every
   platform. CI sets `RUSTFLAGS`, which turns off the compiler flags that make the x86-64 Linux
   library [smaller](BINARY-SIZE.md#build-options), so only the wheel jobs test a library built with
   them.
4. Tag the commit:

   ```sh
   git tag vX.Y.Z
   git push origin vX.Y.Z
   ```

The workflow tests the tagged commit and builds every platform. It then creates the GitHub release,
with the native archives, their checksums and the dbt installer. After that, independently of each
other:

- The wheels and the source distribution go to PyPI, and the crate to crates.io.
- The patched dbt is built with the checksums of the published libraries. The archives of all
  platforms that succeeded are then attached to the GitHub release.

If an upload is interrupted, run the failed jobs again, which continue where they stopped. A version
on PyPI or crates.io cannot be replaced, so a mistake there needs a new version.

## Publishing credentials

No tokens are stored. PyPI and crates.io accept uploads from `.github/workflows/release.yml` in the
GitHub environments `pypi` and `crates-io`, which allow only tags that start with `v`. If you rename
the workflow or an environment, change the trusted publisher on PyPI and crates.io too, or
publishing fails.
