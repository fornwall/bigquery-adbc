{{ config(materialized='table') }}

{#
  Every type, with values that are easy to lose between BigQuery, Arrow and dbt show's JSON. JSON has
  no spelling for a float that is not finite.
#}
select
    1 as row_id,
    cast('-9223372036854775808' as int64) as int64_min,
    cast('9223372036854775807' as int64) as int64_max,
    numeric '-99999999999999999999999999999.999999999' as numeric_min,
    numeric '99999999999999999999999999999.999999999' as numeric_max,
    cast('12345678901234567890.12345678901234567890123456789012345678' as bignumeric) as precise_amount,
    cast('-0' as float64) as negative_zero,
    '' as empty_text,
    'Grüße 東京 👩🏽‍💻' as unicode_text,
    b'' as empty_bytes,
    from_hex('000100ff') as bytes_with_nul,
    date '0001-01-01' as date_min,
    date '9999-12-31' as date_max,
    timestamp '0001-01-01 00:00:00+00' as timestamp_min,
    timestamp '9999-12-31 23:59:59.999999+00' as timestamp_max,
    datetime '2026-08-28 14:30:45.123456' as local_datetime,
    time '14:30:45.123456' as local_time,
    cast('1-2 3 10:20:30.456' as interval) as duration,
    json '{"state":"ready","scores":[1,2,3],"nested":{"active":true}}' as document,
    st_geogfromtext('POINT(-122.4194 37.7749)') as location,
    array<int64>[] as empty_array,
    cast(null as array<int64>) as null_array,
    struct(7 as child_id, cast(null as string) as optional_label) as nested_value,
    cast(null as struct<child_id int64, optional_label string>) as null_struct,
    [
      struct(1 as item_id, 'first' as label),
      struct(2 as item_id, cast(null as string) as label)
    ]
        as repeated_struct,
    cast(null as string) as null_text
