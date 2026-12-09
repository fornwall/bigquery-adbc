# Building dbt-bigquery-adbc

`build.sh` downloads the source of dbt at a fixed commit, applies the [patches](patches) that make
it use this repository's driver for BigQuery, and builds an archive with the program
`dbt-bigquery-adbc`. To install a released build, see the [dbt guide](../../docs/DBT.md#installing).

## Building

You need rustup, uv, curl, `protoc` and a C toolchain. From the repository root:

```sh
tools/dbt-build/build.sh
```

The last line of the output is the path of the archive, which is in `dist/`. Before packing it, the
script runs `dbt debug` with a [profile that cannot connect](smoke/profiles.yml) and checks that the
error comes from this driver.

Where the built program finds the driver depends on the commit you build:

- **An unmodified release tag**, such as `v0.8.0`: the script downloads the driver that this release
  published and records its SHA-256 in the program. The program downloads the same file on its first
  connection to BigQuery and verifies it. The driver must therefore be published before dbt is
  built.
- **Any other commit**: the script builds the driver and puts it in the archive, under
  `lib/bigquery-adbc/`. Keep that directory beside the program.

| Option | Meaning | Default |
| --- | --- | --- |
| `--driver-archive PATH` | Take the driver and its license notices from this [native archive](../../docs/MAINTAINING.md#packaging). A release build takes only the notices. | Builds the driver |
| `--driver-url URL` | Build as for a release, with the driver at this address | The release's address, for a release tag |
| `--output-dir DIR` | Where to put the archive | `dist/` |
| `--work-dir DIR` | Where to build. Keep it to make the next build faster. | `target/dbt-build/` |

On Windows, run the script in Git Bash with Visual Studio's C++ tools installed. A build of a commit
that is not a release needs `--driver-archive` there.

## Testing a build

The [dbt test suite](../../integration/dbt/README.md) runs a project against BigQuery. Give it the
archive to test exactly what you built:

```sh
uv run --directory integration/dbt --locked run.py --dbt-archive /absolute/path/to/archive
```

## Moving to a newer dbt

1. Set `DBT_COMMIT` in [build.sh](build.sh) and run the script. It stops if a patch no longer
   applies or `Cargo.lock` is out of date. Update the [patches](patches) until they apply.
2. dbt commits a `Cargo.lock` only for its releases, so this directory has its own. Refresh it from
   the checkout that the script made:

   ```sh
   (cd target/dbt-build/dbt && cargo update)
   cp target/dbt-build/dbt/Cargo.lock tools/dbt-build/Cargo.lock
   ```

3. Build again, and run the test suite to check the options that the new dbt sends to the driver.
