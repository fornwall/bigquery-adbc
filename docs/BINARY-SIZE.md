# Binary size

This page is for maintainers. It records what keeps the shared library small, what that costs, and
how to measure it. The figures are for x86-64 Linux and Rust 1.100.1. Unless noted, sizes are those
of commit `b116c5eb`.

## Measuring

```sh
cargo rustc --release --locked --lib --crate-type cdylib
stat -c %s target/release/libadbc_driver_bigquery.so
```

Build only the `cdylib`, as above: Cargo skips link-time optimization if it builds other crate types
too. To see what a library contains, build it with `CARGO_PROFILE_RELEASE_STRIP=none` and run
`nm -CS --size-sort` on it.

To compare speed, count the cycles of one benchmark case, alternating between the builds:

```sh
cargo bench --locked --all-features --bench rest_rows --bench ipc --no-run
# Cargo prints the paths. Subtract the second count, which is for preparing the inputs.
BENCH_COUNT=deep/decode/1024 perf stat -e cycles:u taskset -c 8 path/to/ipc
BENCH_COUNT=none perf stat -e cycles:u taskset -c 8 path/to/ipc
```

The speeds below are medians and ranges of at least 15 runs on top of commit `4b1516bc`, for batches
of 1,024 rows. Decoding IPC is so fast that `COUNTED_ITERATIONS` was raised to 5,000 for `deep` and
50,000 for `scalar`.

## Build options

The options are in [.cargo/config.toml](../.cargo/config.toml). Cargo ignores its `rustflags` if the
`RUSTFLAGS` environment variable is set, but still applies the flags for AWS-LC. CI sets it, so only
the wheel jobs of the [release workflow](../.github/workflows/release.yml) test merging and frame
pointers. The [dbt build](../tools/dbt-build/build.sh) turns all the options off, and the source
distribution leaves the file out, because other linkers refuse the flags.

| Library | Bytes | Difference |
| --- | ---: | ---: |
| With all options | 5,499,904 | |
| Merging identical functions, but not constants | 5,552,160 | +52,256 |
| Merging neither | 5,599,648 | +99,744 |
| Without frame pointers | 5,639,648 | +139,744 |
| With AWS-LC's code for CPUs with ADX | 5,742,368 | +242,464 |
| With that code and unwind tables for AWS-LC's C code | 5,813,216 | +313,312 |
| Without any of the options | 6,159,968 | +660,064 |

On AArch64 Linux, only AWS-LC's C code is built without unwind tables. GNU ld, the default linker
there, cannot merge, and frame pointers would make the library larger. Cross-built on top of commit
`a4a57ea6`, the library is 5,510,400 bytes instead of 5,575,936. The unwind data shrinks by 79,760
bytes, but the file only in steps of 64 KiB, the alignment of its segments.

**Merging** gives functions, or constants, with the same content the same address. That matters only
to code that tells them apart by address. No code compares the merged constants this way. `bytes` and
`Waker::will_wake` compare tables of functions, which are merged only if their functions are the
same. The driver recognizes its own streams by the address of their release function, as
[stream.rs](../src/ffi/stream.rs) explains. To list what is merged, append
`-- -Clink-arg=-Wl,--print-icf-sections` to the build command.

**Frame pointers** shorten the unwind tables, which are needed to turn panics into ADBC errors.
Reading REST results takes 9% to 14% fewer CPU cycles with them, depending on the columns. Decoding
Arrow IPC takes up to 2% more, which is less than the variation between runs.

**AWS-LC** has a second implementation of X25519 and RSA for CPUs with ADX. Leaving it out does not
affect AES-GCM, which encrypts the data. On a Ryzen 9 7950X3D, the client's part of a TLS 1.3
handshake takes 231 µs instead of 131 µs with an RSA-2048 certificate and 482 µs instead of 441 µs
with a P-256 one. The RSA-2048 signature for each service account token takes 590 µs instead of
424 µs.

**Timing jitter:** by default, AWS-LC seeds its random numbers from the jitter of the CPU's timing,
which takes about 24 ms once per process. The option turns that off on all platforms. The seeds then
come from the operating system, mixed with the CPU's own generator if AWS-LC uses it: on Intel, on AMD
since Zen 3, and on AArch64 Linux with `RNDR`. Elsewhere the operating system is the only source. A
process's first `AdbcDatabaseInit` takes 0.6 ms instead of 24 ms on a Ryzen 9 7950X3D, and the library
is 15,952 bytes smaller.

## Release optimization level

The release profile in [Cargo.toml](../Cargo.toml) uses `opt-level = "z"`. It keeps unwinding, which
the C interface needs to contain panics, and overflow checks where Arrow's arithmetic leads to
unsafe indexing.

The busiest functions for [REST rows](../src/rows) and the one that decodes
[LZ4 blocks](../src/arrow_ipc_bigquery/compression.rs) have the attribute `#[optimize(speed)]`. It
applies to a function and to what is inlined into it. A function that is itself inlined into a
caller without the attribute loses it, so most of these are also `#[inline(never)]`.

| Level | Bytes | Instructions for REST, 16 columns | Instructions for Arrow IPC, nested with LZ4 |
| --- | ---: | ---: | ---: |
| `"z"` | 5,350,736 | 100% | 100% |
| `"z"`, without the attributes | 5,346,352 | 199% | 121% |
| `"s"` | 5,780,416 | 108% | 99% |
| `3` | 7,829,704 | 95% | 67% |

These figures are from builds with Rust 1.101.0 on top of commit `7dbc3dfb`. The cases are
`wide/decode` with `wide/convert`, and `deep/decode-lz4`. With `"z"`, they take about 0.3 ms and
0.1 ms of CPU time for a batch. To build another level, set `CARGO_PROFILE_RELEASE_OPT_LEVEL`.

Compare the cases with LZ4 by instructions, not by cycles. Their data is nearly constant, so most of
the time goes to one short loop of `lz4_flex`. If the linker places it across a 64-byte line, they
take 25% to 50% more cycles.

No crate has a level of its own. `arrow-data` at `"s"` would add 45,888 bytes, and only validate the
data of an ingest faster: 1,024 rows of a number and a string take 66,000 instructions instead of
115,000. A level for `lz4_flex` has no effect, as its decoder is inlined into the driver's code. The
other hot crates did not gain when tried on commit `b239b019`. `serde_json` is no faster at `"s"`
and slower at `3`, as much of it is generic code that is compiled with the driver.

## Choices in the code

These figures are from paired builds at the time of each choice.

- The driver has its own codec for the Arrow IPC that BigQuery uses. The `arrow-ipc` crate would add
  1,323,880 bytes.
- The REST client and its message types are the driver's own. Google's generated clients link every
  method and message of a service.
- So is the gRPC [client](../src/storage_api.rs) for the Storage APIs, which uses the HTTP stack of
  the REST client. The `google-cloud-bigquery` crate would add 982,416 bytes.
- So are the [requests](../src/config/token.rs) for access tokens. The `google-cloud-auth` crate would
  add 615,024 bytes.
- REST messages are read from JSON through a [trait object](../src/rest/json.rs), and not by code
  that `serde` derives for each type. That saved 123,264 bytes, and a page of `tables.list` takes a
  quarter of the instructions. Result rows have a [reader](../src/rows/rest.rs) of their own, which
  takes a quarter of the CPU cycles that `serde_json` does.
- To unpack the dictionaries and lists of an ingest, the driver
  [copies rows](../src/ingest/normalize/gather.rs) itself. `MutableArrayData` from `arrow-data` would
  add 59,936 bytes and need more instructions. `arrow-select` has a copy of its code for each type.
- Trait objects keep generic code from being compiled for every caller: `DriverRuntime::block_on`
  (101,792 bytes), the entry points of the C interface (16,640) and spawned tasks (34,240).
- aws-lc-rs provides TLS because it has a post-quantum key exchange. Before the options above, it
  was 770,112 bytes larger than *ring*, or 87,803 after compression with `zstd -19`.
- With the `ffi` feature, release builds leave out the logging of dependencies. The driver's
  [own logging](ERRORS.md#logging) remains.
