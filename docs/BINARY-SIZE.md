# Binary size

This page is for maintainers. It records what keeps the shared library small, what that costs, and
how to measure it. The figures are for x86-64 Linux and Rust 1.100.1. Unless noted, sizes are those
of commit `35a20cd2`.

## Measuring

```sh
cargo rustc --release --locked --lib --crate-type cdylib
stat -c %s target/release/libadbc_driver_bigquery.so
```

Build only the `cdylib`, as above: Cargo skips link-time optimization if it builds other crate types
too. Compare builds from the same machine, because panic messages contain the paths of dependencies.
To see what a library contains, build it with `CARGO_PROFILE_RELEASE_STRIP=none` and run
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
pointers. The [dbt build](../tools/dbt-build/build.sh) turns all the options off. The source
distribution leaves the file out, because other linkers refuse the flags.

| Library | Bytes | Difference |
| --- | ---: | ---: |
| With all options | 5,849,528 | |
| Merging identical functions, but not constants | 5,901,432 | +51,904 |
| Merging neither | 5,948,120 | +98,592 |
| Without frame pointers | 6,005,848 | +156,320 |
| With AWS-LC's code for CPUs with ADX | 6,091,960 | +242,432 |
| With that code and unwind tables for AWS-LC's C code | 6,162,808 | +313,280 |
| Without any of the options | 6,524,984 | +675,456 |

On AArch64 Linux, only AWS-LC's C code is built without unwind tables. GNU ld, the default linker
there, cannot merge, and frame pointers would make the library larger. Cross-built on top of commit
`a4a57ea6`, the library is 5,510,400 bytes instead of 5,575,936. The unwind data shrinks by 79,760
bytes, but the file only in steps of 64 KiB, the alignment of its segments.

**Merging** gives functions, or constants, with the same content the same address. That matters only
to code that tells them apart by address. The named constants that are merged are zeros, numbers and
assertion texts in AWS-LC, which nothing compares this way. In the other dependencies and the
standard library, only `bytes` and `Waker::will_wake` could be affected. Both compare tables of
functions, which are merged only if their functions are the same, so the code also behaves the same.
The driver itself recognizes its streams by the address of their release function, as
[stream.rs](../src/ffi/stream.rs) explains. To list what is merged, append
`-- -Clink-arg=-Wl,--print-icf-sections` to the build command.

**Frame pointers** shorten the unwind tables, which are needed to turn panics into ADBC errors.
Reading REST results takes 9% to 14% fewer CPU cycles with them, depending on the columns. Decoding
Arrow IPC takes up to 2% more, which is less than the variation between runs.

**AWS-LC** has a second implementation of X25519 and RSA for CPUs with ADX. Leaving it out does not
affect AES-GCM, which encrypts the data. The times are medians of nine runs of 1,001 operations with
rustls on a Ryzen 9 7950X3D:

| Operation | With ADX | Without |
| --- | ---: | ---: |
| TLS 1.3 handshake, the client's part, RSA-2048 certificate | 131 µs | 231 µs |
| TLS 1.3 handshake, the client's part, P-256 certificate | 441 µs | 482 µs |
| RSA-2048 signature, once for each service account token | 424 µs | 590 µs |
| Receiving with AES-256-GCM | 2,333 MB/s | 2,303 MB/s |

## Release optimization level

The release profile in [Cargo.toml](../Cargo.toml) uses `opt-level = "z"`. It keeps unwinding, which
the C interface needs to contain panics, and overflow checks where Arrow's arithmetic leads to
unsafe indexing.

| Level | Bytes | Cycles for REST, 16 columns | Cycles for Arrow IPC, nested with LZ4 |
| --- | ---: | ---: | ---: |
| `"z"` | 5,849,528 | 100% | 100% |
| `"s"` | 6,292,480 | 81% (68% to 94%) | 89% (65% to 132%) |
| `3` | 8,603,888 | 70% (57% to 91%) | 79% (49% to 122%) |

The cases are `wide/convert` and `deep/decode-lz4`. With `"z"`, they take 1.6 ms and 0.06 ms of CPU
time for a batch. To build another level, set `CARGO_PROFILE_RELEASE_OPT_LEVEL`.

Only `arrow-data`, which validates decoded Arrow IPC, always uses `"s"`. That adds 46,592 bytes:

| Arrow IPC | Cycles with `arrow-data` at `"s"` instead of `"z"` |
| --- | ---: |
| Scalar columns | 45% (35% to 51%) |
| Nested columns | 32% (22% to 53%) |
| Nested columns with LZ4 | 64% (63% to 74%) |

Levels 1, 2 and 3 make `arrow-data` larger still. The other hot crates did not gain from a level of
their own, when tried on commit `b239b019`. `lz4_flex` compiles to the same inner loop. `serde_json`
is no faster at `"s"` and slower at `3`, as much of it is generic code that is compiled with the
driver.

## Choices in the code

These figures are from paired builds at the time of each choice.

- The driver has its own codec for the Arrow IPC that BigQuery uses. The `arrow-ipc` crate would add
  1,323,880 bytes.
- The REST client and its message types are the driver's own. Google's generated clients link every
  method and message of a service.
- So is the gRPC [client](../src/storage_api.rs) for the Storage APIs, which uses the HTTP stack of
  the REST client. The `google-cloud-bigquery` crate would add 982,416 bytes.
- Each REST message type has one JSON decoder, which reads nested documents from slices of the
  response. That saved 113,176 bytes. Result rows are the exception: they are decoded from a string,
  which checks their UTF-8 only once.
- Arrow arrays are gathered with `arrow-data`, which does not have a copy of the code for each type,
  as `arrow-select` does.
- Trait objects keep generic code from being compiled for every caller: `DriverRuntime::block_on`
  (101,792 bytes), the entry points of the C interface (16,640) and spawned tasks (34,240).
- aws-lc-rs provides TLS because it has a post-quantum key exchange. Before the options above, it
  was 770,112 bytes larger than *ring*, or 87,803 after compression with `zstd -19`.
- With the `ffi` feature, release builds leave out the logging of dependencies. The driver's
  [own logging](ERRORS.md#logging) remains.
