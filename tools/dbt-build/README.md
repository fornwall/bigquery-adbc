# dbt-bigquery-adbc build tools

`build.sh` builds dbt at a pinned revision with bigquery-adbc as its BigQuery driver. The
executable is named `dbt-bigquery-adbc` and can share an installation prefix with stock dbt.
For release installation and profile setup, see the [dbt guide](../../docs/DBT.md#installing).

## Building

Install rustup, uv, `protoc` and a C toolchain. Windows builds need Git Bash and Visual Studio's
C++ tools. From the repository root:

```sh
tools/dbt-build/build.sh
```

The script works in `target/dbt-build/` and writes a platform archive to `dist/`. It runs
`dbt debug` with the [smoke profile](smoke/profiles.yml) to verify driver selection.

| Build | Driver resolution |
| --- | --- |
| Clean release tag | Embeds the published driver asset's SHA-256. The first BigQuery connection downloads the library from that release and verifies it. Publish the driver asset before building dbt. |
| Other commits | Packages the library under `lib/bigquery-adbc/`. Keep that directory with the installed executable. |

Use `--driver-archive PATH` to supply a native archive for a non-release build (required on
Windows). `--driver-url URL` exercises the release download using another location. Set
`--work-dir DIR` and `--output-dir DIR` to change the build and archive directories.

## Switching to dbt's driver

Set `BIGQUERY_ADBC_USE_DBT_DRIVER=1` for one process to use stock dbt's driver selection,
including `DBT_ADBC_BIGQUERY_USE_FOUNDRY`. The two libraries have separate cache entries.
Look for `BigQuery driver resolved:` in `dbt.log` to confirm which loaded.

```sh
dbt-bigquery-adbc build
BIGQUERY_ADBC_USE_DBT_DRIVER=1 dbt-bigquery-adbc build
```

## Testing and updating dbt

Pass the built archive to the [live integration suite](../../integration/dbt/README.md):

```sh
uv run --directory integration/dbt --locked run.py --dbt-archive /absolute/path/to/archive
```

To update the dbt pin, change `DBT_COMMIT` in [build.sh](build.sh), rebase the [patches](patches)
and refresh [Cargo.lock](Cargo.lock) from the fetched dbt checkout. Rerun the integration suite
to check the options the new revision sends.

```sh
cd target/dbt-build/dbt
cargo update
cp Cargo.lock ../../../tools/dbt-build/Cargo.lock
```
