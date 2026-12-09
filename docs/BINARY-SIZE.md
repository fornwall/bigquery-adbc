# Release library size

bigquery-adbc ships a stripped shared library. Measure the entire file on the target platform,
including unwind tables, relocations and read-only data.

## Measure a build

From the repository root, build the default-feature release and record its size and SHA-256.

```sh
mkdir -p target
scripts/report-binary-size.sh > target/release-size.tsv
```

For crate and symbol sizes, supply an unstripped build of the same revision and profile. On Linux:

```sh
CARGO_PROFILE_RELEASE_STRIP=none CARGO_TARGET_DIR=target/size-symbols \
  cargo rustc --locked --release --lib --crate-type cdylib
scripts/report-binary-size.sh \
  --artifact target/release/libadbc_driver_bigquery.so \
  --symbols-from target/size-symbols/release/libadbc_driver_bigquery.so
```

The report uses Python 3, `size`, `strip` and `nm`. Record the source revision, toolchain,
target and linker flags with each artifact. Use the same build path for comparisons.

## Release optimization level

The [release profile](../Cargo.toml) uses `opt-level = "z"`, fat LTO and one codegen unit. Build
the `cdylib` alone to enable fat LTO. Measured at the two revisions below on x86-64 Linux with
Rust 1.100.0, the size profile saved 21.5% and slowed local wide-row JSON decoding.

| Revision | Optimization | Stripped bytes | Wide REST decode |
| --- | --- | ---: | ---: |
| `7e244d9` | Per-package settings | 8,716,168 | 0.93 s |
| `a493404` | Size optimization throughout | 6,845,576 | 1.58 s |

The decode benchmark processed 1,000 pages of 1,024 rows with 16 columns. Times include fixture
setup and are medians of three alternating runs on CPU 8 of an AMD Ryzen 9 7950X3D. For each
revision, run:

```sh
cargo rustc --release --locked --lib --crate-type cdylib
stat -c '%s' target/release/libadbc_driver_bigquery.so
cargo bench --locked --features benchmark --bench rest_rows --no-run
# Substitute the executable path printed by Cargo.
BENCH_COUNT=wide/decode/1024 /usr/bin/time -f '%e' taskset -c 8 /path/to/rest_rows
```

## What affects the shipped size

- The driver uses its own REST wire types and a BigQuery-specific Arrow IPC codec.
  In paired Linux release builds, using the full `arrow-ipc` crate added 1,323,880 bytes.
- Nested REST documents use one JSON decoder per type. Decoding raw fields from slices saved
  113,176 bytes. Result rows use a separate string decoder to avoid repeated UTF-8 checks.
- Type-erased Arrow gathers avoid pulling per-type kernels into the library. Sharing FFI
  dispatch and metadata column builders through trait objects saved 86,120 bytes in a paired build.
- TLS uses aws-lc-rs for its post-quantum key exchange. In paired x86-64 Linux release builds it
  added 770,112 bytes over *ring*, or 87,803 bytes compressed with `zstd -19`.
- Release builds compile dependency tracing and logging out. The driver's own stderr
  [diagnostics](REFERENCE.md#diagnostics) remain available. Cargo feature unification also affects
  [Rust applications](REFERENCE.md#rust-api) that link the crate.
- Linux wheels remap build paths. The x86-64 wheel also enables identical code folding for text
  sections. In an x86-64 wheel build, folding saved 54,144 bytes and path remapping saved
  37,376 bytes. The AArch64 wheel uses GNU ld and applies only the path remapping.
- Keep compiler unwind support for the C boundary and overflow checks for Arrow indexing. Package
  settings and wheel linker flags are in [Cargo.toml](../Cargo.toml) and
  [pyproject.toml](../python/pyproject.toml).

To inspect the linked dependency features for a release target:

```sh
cargo tree --locked --target x86_64-unknown-linux-gnu -e normal,build,features
```
