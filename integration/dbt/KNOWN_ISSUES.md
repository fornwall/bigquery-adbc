# Current dbt BigQuery integration issues

Issues the integration suite pins against the dbt commit that
[`tools/dbt-build`](../../tools/dbt-build/README.md) builds.

## Bundled-driver RANGE limitation

The canonical driver returns a native RANGE value through `dbt show --inline`, but building a model
with a RANGE column fails because it reports the GoogleSQL type `RANGE` as unsupported. The shared
[RANGE fixture](models/known_issues/known_issues_current_range.sql) therefore casts to STRING so
the build passes under both drivers.

## The canonical driver exits on forced REST results

With `use_storage_api_disabled_client`, the canonical driver's REST conversion has no case for
strings and reports that with `log.Fatalf`, ending the dbt process on any non-null `STRING`.
`--upstream-adbc` therefore passes `canonical_driver` to `assert_adapter_surface`, which skips its
REST pagination statement for that driver.
