# Using the C library

The driver is a shared library that any ADBC driver manager can load, from C, C++, Go, R, Ruby or
another language. The Python package already contains it.

## Getting the library

[Release archives](https://github.com/fornwall/bigquery-adbc/releases) hold the library, a driver
manifest and the licenses, and each release lists their checksums. To build it yourself:

```sh
cargo rustc --release --locked --lib --crate-type cdylib
```

The result is in `target/release/`:

| System | File |
| --- | --- |
| Linux | `libadbc_driver_bigquery.so` |
| macOS | `libadbc_driver_bigquery.dylib` |
| Windows | `adbc_driver_bigquery.dll` |

## Loading it by path

Set the `driver` option to the library's absolute path before initializing the database.

```c
struct AdbcError error = ADBC_ERROR_INIT;
struct AdbcDatabase database = {0};

AdbcDatabaseNew(&database, &error);
AdbcDatabaseSetOption(&database, "driver", "/opt/lib/libadbc_driver_bigquery.so", &error);
AdbcDatabaseSetOption(&database, "uri", "bigquery:///my-project", &error);
AdbcDatabaseInit(&database, &error);
```

Include `<arrow-adbc/adbc.h>` and link with `-ladbc_driver_manager`. The
[C example](../examples/query.c) is a complete program with error handling.

## Loading it by name

A [driver manifest](https://arrow.apache.org/adbc/current/format/driver_manifests.html) lets
programs load the driver as `bigquery-adbc` without knowing where the library is. Copy
`bigquery-adbc.toml` from the release archive to the manifest directory, and the library to its
default directory. If you put the library elsewhere, set `Driver.shared` in the manifest to its
absolute path.

| System | Manifest directory | Default library directory |
| --- | --- | --- |
| Linux | `~/.config/adbc/drivers` | `/usr/local/lib` |
| macOS | `~/Library/Application Support/ADBC/Drivers` | `/usr/local/lib` |
| Windows | `%LOCALAPPDATA%\ADBC\Drivers` | `C:\Program Files\ADBC\Drivers` |

The C driver manager looks for manifests only if you ask it to:

```c
#include <arrow-adbc/adbc_driver_manager.h>

AdbcDriverManagerDatabaseSetLoadFlags(&database, ADBC_LOAD_FLAG_DEFAULT, &error);
AdbcDatabaseSetOption(&database, "driver", "bigquery-adbc", &error);
```

The `driver` option can also be the path of a manifest.

## Threads

Calls on the same handle run one at a time, so reading an option can wait for a running query.
Cancellation and the two [progress options](OPTIONS.md#progress) do not wait.

Keep the library loaded until the process exits.

## Fork

A child process created with `fork` cannot use the parent's databases, connections or statements.
Open a new database in the child. Calls on inherited handles return `INVALID_STATE`. Releasing one
in the child is safe, but does not free its memory.

## Signals

The driver does not end the program with `SIGPIPE` when a server closes a connection. It installs no
signal handlers and does not change what your program does about a signal. On Linux it blocks
`SIGPIPE` on the calling thread during a call, so the callbacks of a stream that you bind, and threads
that they start, can run with the signal blocked.

## Passing Arrow data to the driver

Data that you bind must follow the Arrow C data interface, with valid memory behind every pointer
and length. The driver checks the structure, but it cannot know how large an allocation really is,
so a wrong length leads to undefined behavior. Buffers do not have to be aligned, but the driver
copies those that are not. If the producer of a bound stream releases the stream, or clears its
`get_next`, while the driver is reading it, the next read fails.
