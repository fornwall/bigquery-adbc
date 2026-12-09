# Using the C library

The driver is a shared library with the standard ADBC C interface. Any ADBC driver manager can load
it, from C, C++, Go, R, Ruby or another language. The Python package contains the library already.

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

Include `<arrow-adbc/adbc.h>` and link with `-ladbc_driver_manager`. The [C
example](../examples/query.c) is a complete program with error handling.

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

Calls on the same handle run one at a time. Reading an option can therefore wait for a running
query. The exceptions are cancellation and the two [progress options](OPTIONS.md#progress), which
are meant to be used from another thread.

Keep the library loaded until the process exits.

## Fork

A child process created with `fork` cannot use the parent's databases, connections or statements.
Open a new database in the child. Calls on inherited handles return `INVALID_STATE`. Releasing one
in the child is safe, but does not free its memory. In Rust, a blocking call on an inherited object
panics.

## Passing Arrow data to the driver

Data that you bind must follow the Arrow C data interface, with valid memory behind every pointer
and length. The driver checks the structure, but it cannot know how large an allocation really is,
so a wrong length leads to undefined behavior. If the producer of a bound stream releases the
stream, or clears its `get_next`, while the driver is reading it, the next read fails.
